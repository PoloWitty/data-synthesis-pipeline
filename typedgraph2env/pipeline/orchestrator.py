"""Full 4-step typedgraph2env orchestrator with Part C ablation modes and production stability guards."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import shutil
import tempfile
from enum import Enum
from pathlib import Path
from typing import Any, Awaitable, Callable

from typedgraph2env.compiler import (
    DEFAULT_TASK_BASE_IMAGE,
    BlueprintCut,
    CompiledTaskBlueprint,
    DirectedLockKeyHypergraph,
    HypergraphCutSampler,
    SamplingConfig,
    StructuralCoverageTracker,
    ValidationReport,
    adjust_cut_difficulty,
    compute_compiler_fingerprint,
    emit_blueprint,
    validate_blueprint,
    validate_graph,
    verify_compiler,
)
from typedgraph2env.hackcheck import HackCheckReport, check_harbor_structure, run_hackcheck, run_tier2_static_audit
from typedgraph2env.observability import PipelineRunTracker, archive_execution_trace
from typedgraph2env.runtime import (
    SEED_PLAN_FILENAME,
    AgentRunnerProtocol,
    CheckpointStore,
    FileLock,
    InfrastructureFailure,
    RunObserver,
    SandboxExecutorProtocol,
    TokenCostLedger,
    TypedGraphSettings,
    atomic_write_json,
    canonical_seed_nfs_rel_path,
    check_disk_space,
    classify_exception,
    compute_stage_contracts,
    render_task_base_dockerfile,
    render_task_starter_dockerfile,
    stage_role_skill,
    two_phase_publish,
    utc_now_iso,
)

from .seed_loader import (
    LoadedSeed,
    attach_bundle_to_seed,
    load_seed,
    materialize_provenance_shadow_tree,
    stage_seed_for_agent,
)


class AblationMode(str, Enum):
    """Part C ablation modes controlling pipeline steps."""

    FULL = "full"
    NO_GRAPH = "no-graph"
    NO_3D_DIFF = "no-3d-diff"
    NO_HACKCHECK = "no-hackcheck"

    @classmethod
    def _missing_(cls, value: object) -> AblationMode | None:
        if isinstance(value, str) and value.strip().lower() in {
            "no-4d-diff",
            "no-structural-coverage",
            "random-cut",
        }:
            return cls.NO_3D_DIFF
        return None


RolloutCalibratorFn = Callable[[Path, CompiledTaskBlueprint | None], Awaitable[list[float | None]]]


def _copy_skill_into(request_dir: Path, skills_root: Path, role: str) -> None:
    stage_role_skill(request_dir, skills_root, role)


def _stage_readonly_compiler(request_dir: Path, *, include_static_hackcheck: bool = False) -> Path:
    """Stage pure-stdlib `typedgraph2env.compiler` (and optional Tier 2 static hackCheck) read-only into `inbox/compiler/`."""
    pkg_root = Path(__file__).resolve().parents[1]
    compiler_src = pkg_root / "compiler"
    pkg_dst = Path(request_dir) / "inbox" / "compiler" / "typedgraph2env"
    if pkg_dst.exists():
        for existing in pkg_dst.rglob("*"):
            if existing.is_file():
                existing.chmod(0o644)
        shutil.rmtree(pkg_dst)
    comp_dst = pkg_dst / "compiler"
    comp_dst.mkdir(parents=True, exist_ok=True)
    init_path = pkg_dst / "__init__.py"
    init_path.write_text('"""Read-only staged typedgraph2env compiler wrapper."""\n', encoding="utf-8")
    init_path.chmod(0o444)
    for py_file in sorted(compiler_src.glob("*.py")):
        if py_file.is_file() and not py_file.is_symlink():
            dst_file = comp_dst / py_file.name
            shutil.copy2(py_file, dst_file)
            dst_file.chmod(0o444)
    if include_static_hackcheck:
        hc_dst = pkg_dst / "hackcheck"
        rt_dst = pkg_dst / "runtime"
        hc_dst.mkdir(parents=True, exist_ok=True)
        rt_dst.mkdir(parents=True, exist_ok=True)
        hc_init = hc_dst / "__init__.py"
        hc_init.write_text('"""Read-only staged Tier 2 static hackCheck wrapper."""\n', encoding="utf-8")
        hc_init.chmod(0o444)
        sc_dst = hc_dst / "static_checks.py"
        shutil.copy2(pkg_root / "hackcheck" / "static_checks.py", sc_dst)
        sc_dst.chmod(0o444)
        rt_init = rt_dst / "__init__.py"
        rt_init.write_text('"""Read-only staged pure-stdlib runtime constants wrapper."""\n', encoding="utf-8")
        rt_init.chmod(0o444)
        for name in ("config.py", "failures.py"):
            src = pkg_root / "runtime" / name
            dst = rt_dst / name
            shutil.copy2(src, dst)
            dst.chmod(0o444)
    return pkg_dst.parent


def _stage_base_dockerfile(request_dir: Path, *, base_image: str = DEFAULT_TASK_BASE_IMAGE) -> Path:
    """Stage read-only reference `Dockerfile.base` and starter `Dockerfile` into `inbox/base_environment/`."""
    include_r = "base-r" in str(base_image or "").lower()
    base_dir = Path(request_dir) / "inbox" / "base_environment"
    if base_dir.exists():
        for existing in base_dir.rglob("*"):
            if existing.is_file():
                existing.chmod(0o644)
        shutil.rmtree(base_dir)
    base_dir.mkdir(parents=True, exist_ok=True)
    ref_path = base_dir / "Dockerfile.base"
    ref_path.write_text(render_task_base_dockerfile(include_r=include_r), encoding="utf-8")
    ref_path.chmod(0o444)
    starter_path = base_dir / "Dockerfile"
    starter_path.write_text(render_task_starter_dockerfile(include_r=include_r), encoding="utf-8")
    starter_path.chmod(0o444)
    return base_dir


def _stage_previous_task_for_rework(previous_task_dir: Path, request_dir: Path) -> Path:
    """Stage previous rework round's task directory into `inbox/previous_task/` for surgical fixes."""
    dst = Path(request_dir) / "inbox" / "previous_task"
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True, exist_ok=True)
    for item in sorted(Path(previous_task_dir).rglob("*")):
        if item.is_symlink() or "__pycache__" in item.parts or item.suffix == ".pyc":
            continue
        rel = item.relative_to(previous_task_dir)
        target = dst / rel
        if item.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif item.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(item, target)
    return dst


def _extract_task_dir(outbox_dir: Path) -> Path:
    candidate = outbox_dir / "task"
    if candidate.is_dir():
        return candidate
    if (outbox_dir / "task.toml").is_file():
        return outbox_dir
    return candidate


def _make_minimal_nograph_blueprint(seed: LoadedSeed) -> CompiledTaskBlueprint:
    """Minimal blueprint stub for no-graph ablation so leakage/structure checks still apply."""
    return CompiledTaskBlueprint(
        blueprint_id=f"bp_nograph_{seed.seed_id}",
        graph_id=f"nograph_{seed.seed_id}",
        cut_id="nograph",
        seed_id=seed.seed_id,
        pillar=seed.pillar,
        ablation_mode=AblationMode.NO_GRAPH.value,
        base_image=DEFAULT_TASK_BASE_IMAGE,
        cut=BlueprintCut(cut_id="nograph"),
        instruction_spec={
            "seed_id": seed.seed_id,
            "pillar": seed.pillar,
            "public_prompt": [],
            "contract_manifest": [],
            "readonly_inputs": [],
            "forbidden_spoilers": {},
        },
        dockerfile_spec={
            "base_image": DEFAULT_TASK_BASE_IMAGE,
            "redacted_carriers": [],
            "excluded_states": [],
            "sigma_pre_steps": [],
            "deployed_artifacts": [],
            "container_clues": [],
            "readonly_inputs": [],
        },
        solve_spec=(),
        verifier_spec={"verifier_specs": [], "contract_manifest": [], "readonly_inputs": [], "reward_mode": "binary_0_1"},
        difficulty_profile=None,
        source_attribution=dict(seed.attribution),
        blueprint_sha256="",
    )


def _validate_raw_graph_outbox(
    outbox_dir: Path,
    *,
    seed_dir: Path | None = None,
) -> str | None:
    graph_path = outbox_dir / "graph.json"
    if not graph_path.is_file():
        return "Missing required deliverable outbox/graph.json."
    try:
        raw = json.loads(graph_path.read_text(encoding="utf-8"))
        graph = DirectedLockKeyHypergraph.from_dict(raw)
    except Exception as exc:
        return f"Failed to parse outbox/graph.json: {exc}"
    rep = validate_graph(graph, seed_dir=seed_dir)
    if not rep.ok:
        return rep.format_feedback()
    return None


def _validate_task_outbox(
    outbox_dir: Path,
    *,
    blueprint: CompiledTaskBlueprint | None = None,
    basic_only: bool = False,
) -> str | None:
    task_dir = _extract_task_dir(outbox_dir)
    findings = run_tier2_static_audit(task_dir, blueprint, basic_only=basic_only)
    errs = [f for f in findings if f.severity == "error"]
    if errs:
        return "\n".join(f"[{f.code}] ({f.owner.value}) {f.message}" for f in errs)
    return None


def _supports_kwarg(fn: Any, name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    return name in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )


def _make_watchdog_cb(tracker: PipelineRunTracker, exec_rec: dict[str, Any]) -> Callable[..., None]:
    def _cb(event_name: str, **fields: Any) -> None:
        tracker.update_execution(exec_rec, event_name, **fields)

    return _cb


def _archive_partial_timeout(
    tracker: PipelineRunTracker,
    exec_rec: dict[str, Any],
    *,
    seed_id: str,
    pillar: str,
    ablation_mode: str,
    stage: str,
    exc: InfrastructureFailure,
) -> None:
    partial = getattr(exc, "stage_result", None)
    if partial is None:
        return
    archived = archive_execution_trace(
        tracker.obs_root,
        run_id=tracker.run_id,
        execution_id=exec_rec["id"],
        seed_id=seed_id,
        pillar=pillar,
        ablation_mode=ablation_mode,
        stage=stage,
        model=str(getattr(partial, "model", "") or ""),
        started_at=exec_rec["started_at"],
        status="failed",
        prompt_tokens=int(getattr(partial, "prompt_tokens", 0) or 0),
        completion_tokens=int(getattr(partial, "completion_tokens", 0) or 0),
        cached_tokens=int(getattr(partial, "cached_tokens", 0) or 0),
        cost_usd=float(getattr(partial, "cost_usd", 0.0) or 0.0),
        error_message=str(getattr(partial, "error", "") or str(exc)),
        raw_stream_tail=str(getattr(partial, "raw_stream_tail", "") or ""),
        native_logs_dir=str(getattr(partial, "native_logs_dir", "") or ""),
    )
    tracker.finish_execution(
        exec_rec,
        status="failed",
        decision="timeout",
        prompt_tokens=int(getattr(partial, "prompt_tokens", 0) or 0),
        completion_tokens=int(getattr(partial, "completion_tokens", 0) or 0),
        cost_usd=float(getattr(partial, "cost_usd", 0.0) or 0.0),
        trace_archived=archived,
        summary=f"timeout repairs={int(getattr(partial, 'repairs', 0) or 0)}",
        watchdog=str(getattr(partial, "watchdog_state", "healthy") or "healthy"),
    )


class TypedGraphOrchestrator:
    """Executes the 4-step typedgraph2env synthesis pipeline with full stability guarantees."""

    def __init__(
        self,
        settings: TypedGraphSettings,
        *,
        agent_runner: AgentRunnerProtocol,
        sandbox_executor: SandboxExecutorProtocol,
        hackcheck_runner: AgentRunnerProtocol | None = None,
        rollout_calibrator: RolloutCalibratorFn | None = None,
        ablation_mode: AblationMode | str = AblationMode.FULL,
        difficulty_tier: str | None = None,
        precomputed_graphs_dir: Path | str | None = None,
    ) -> None:
        self.settings = settings
        self.agent_runner = agent_runner
        self.sandbox_executor = sandbox_executor
        self.hackcheck_runner = hackcheck_runner
        self.rollout_calibrator = rollout_calibrator
        self.ablation_mode = (
            ablation_mode if isinstance(ablation_mode, AblationMode) else AblationMode(str(ablation_mode))
        )
        self.difficulty_tier = difficulty_tier.strip().lower() if difficulty_tier else None
        self.precomputed_graphs_dir = Path(precomputed_graphs_dir) if precomputed_graphs_dir else None

        # Verify frozen compiler integrity on startup.
        if settings.compiler_fingerprint_path is not None and settings.compiler_fingerprint_path.is_file():
            self.compiler_fp = verify_compiler(settings.compiler_fingerprint_path)
        else:
            self.compiler_fp = compute_compiler_fingerprint()
            verify_compiler(self.compiler_fp)

        self.stage_contracts = compute_stage_contracts(
            settings.skills_root,
            self.compiler_fp,
            ablation_mode=self.ablation_mode.value,
        )

    def _sampling_config(self) -> SamplingConfig:
        mode = self.ablation_mode
        raw_seed = os.environ.get("TG2E_SAMPLING_SEED", "").strip()
        sampling_seed = int(raw_seed) if raw_seed else 42
        if mode == AblationMode.NO_3D_DIFF:
            return SamplingConfig(
                min_depth=2,
                target_depth_range=(2, 6),
                min_state_locks=1,
                start_cut_mode="balanced",
                expose_static_to_prompt=False,
                target_cut_mode="full",
                prefer_hidden_clues=True,
                natural_tier_in_band=True,
                selection_strategy="random",
                max_candidates=40,
                max_selected=3,
                random_selection=True,
                seed=sampling_seed,
            )
        if self.difficulty_tier is not None:
            if self.difficulty_tier in {"structural_coverage", "coverage"}:
                return SamplingConfig.for_structural_coverage(
                    max_selected=3,
                    max_candidates=60,
                    seed=sampling_seed,
                )
            return SamplingConfig.for_tier(
                self.difficulty_tier,
                max_candidates=40,
                max_selected=3,
                random_selection=False,
                seed=sampling_seed,
            )
        return SamplingConfig.for_structural_coverage(
            max_selected=3,
            max_candidates=60,
            seed=sampling_seed,
        )

    def _try_load_precomputed_graph(
        self,
        safe_id: str,
    ) -> tuple[DirectedLockKeyHypergraph | None, Path | None]:
        if self.precomputed_graphs_dir is None:
            return None, None
        candidates = (
            self.precomputed_graphs_dir / safe_id / "step1_graph" / "outbox" / "graph.json",
            self.precomputed_graphs_dir / safe_id / "graph.json",
        )
        for cand in candidates:
            if not cand.is_file() or cand.is_symlink():
                continue
            try:
                raw = json.loads(cand.read_text(encoding="utf-8"))
                graph = DirectedLockKeyHypergraph.from_dict(raw)
                if validate_graph(graph).ok:
                    return graph, cand
            except Exception:
                continue
        return None, None

    async def _run_calibration_hook(
        self,
        task_dir: Path,
        blueprint: CompiledTaskBlueprint | None,
    ) -> dict[str, Any]:
        """Optional 2-trial early-stop rollout calibration with -k 1 single-trial infra retry."""
        if self.rollout_calibrator is None:
            return {"status": "skipped", "mean_reward": None, "rewards": []}
        raw_rewards = await self.rollout_calibrator(task_dir, blueprint)
        valid = [float(r) for r in raw_rewards if r is not None]
        none_count = sum(1 for r in raw_rewards if r is None)
        # Single-trial infra retry (-k 1) when exactly one trial errored with None.
        if none_count == 1 and valid:
            retry_r = await self.rollout_calibrator(task_dir, blueprint)
            for item in retry_r:
                if item is not None:
                    valid.append(float(item))
                    break
        if not valid:
            return {"status": "no_valid_trials", "mean_reward": None, "rewards": list(raw_rewards)}
        mean_r = sum(valid) / len(valid)
        # 2-trial probe early-stop thresholds.
        if all(r >= 0.90 for r in valid):
            decision = "too_easy"
        elif all(r <= 0.15 for r in valid):
            decision = "too_hard"
        elif 0.20 <= mean_r <= 0.80:
            decision = "in_band"
        else:
            decision = "out_of_band"
        return {
            "status": decision,
            "mean_reward": round(mean_r, 4),
            "rewards": valid,
        }

    async def run_seed(
        self,
        seed_dir: Path,
        run_dir: Path,
        *,
        seed_id: str | None = None,
        pillar: str | None = None,
        bundle_spec: dict[str, Any] | None = None,
        resume: bool = False,
        ledger: TokenCostLedger | None = None,
        observer: RunObserver | None = None,
        coverage_tracker: StructuralCoverageTracker | None = None,
    ) -> dict[str, Any]:
        """Run the full 4-step pipeline for a single seed (or Level-1 seed bundle) inside an isolated run dir."""
        run_dir = Path(run_dir)
        run_dir.mkdir(parents=True, exist_ok=True)
        seed = load_seed(
            seed_dir,
            pillar=pillar,
            max_bytes=self.settings.budgets.max_seed_bytes,
            max_files=self.settings.budgets.max_seed_files,
        )
        if (
            not seed.skipped_reason
            and self.ablation_mode != AblationMode.NO_GRAPH
            and bundle_spec is not None
        ):
            seed = attach_bundle_to_seed(
                seed,
                bundle_spec,
                max_bytes=self.settings.budgets.max_seed_bytes,
                max_files=self.settings.budgets.max_seed_files,
            )
        eff_seed_id = seed_id or seed.seed_id
        if seed_id and (not bundle_spec or not bundle_spec.get("nfs_rel_path")):
            seed.nfs_rel_path = canonical_seed_nfs_rel_path(seed.pillar, eff_seed_id)
        use_nfs_seed_pull = bool(self.settings.nfs_source.strip()) and bool(
            getattr(self.agent_runner, "supports_nfs_seed_pull", False)
        )
        safe_id = "".join(c if c.isalnum() or c in "._-" else "_" for c in eff_seed_id)
        seed_work = run_dir / "work" / safe_id
        state_dir = run_dir / "state"
        deliverable_dir = run_dir / "deliverables" / safe_id
        intent_path = state_dir / f"{safe_id}.publication.json"
        status_path = state_dir / f"{safe_id}.status.json"
        result_path = state_dir / f"{safe_id}.result.json"

        eff_ledger = ledger or TokenCostLedger(path=run_dir / "cost_ledger.json")
        eff_observer = observer or RunObserver(
            run_dir,
            heartbeat_interval_sec=self.settings.budgets.heartbeat_interval_sec,
            stale_sec=self.settings.budgets.heartbeat_stale_sec,
        )
        disk_ok, free_mb, disk_status = check_disk_space(
            run_dir,
            min_free_mb=self.settings.budgets.min_disk_free_mb,
            warn_free_mb=self.settings.budgets.warn_disk_free_mb,
        )
        if not disk_ok:
            res = {
                "seed_id": eff_seed_id,
                "pillar": seed.pillar,
                "ablation_mode": self.ablation_mode.value,
                "status": "failed",
                "failure_reason": f"disk_space_blocked ({free_mb:.1f} MiB free)",
                "finished_at": utc_now_iso(),
            }
            atomic_write_json(status_path, {"seed_id": eff_seed_id, "status": "failed"})
            atomic_write_json(result_path, res)
            return res

        if disk_status == "warning":
            eff_observer.emit("disk_low_warning", seed_id=eff_seed_id, free_mb=round(free_mb, 1))

        if seed.skipped_reason:
            res = {
                "seed_id": eff_seed_id,
                "pillar": seed.pillar,
                "ablation_mode": self.ablation_mode.value,
                "status": "failed",
                "failure_reason": f"seed_skipped:{seed.skipped_reason}",
                "finished_at": utc_now_iso(),
            }
            atomic_write_json(status_path, {"seed_id": eff_seed_id, "status": "failed"})
            atomic_write_json(result_path, res)
            return res

        if resume and status_path.is_file() and result_path.is_file():
            try:
                st = json.loads(status_path.read_text(encoding="utf-8"))
                rr = json.loads(result_path.read_text(encoding="utf-8"))
                if st.get("status") in {"passed", "failed"} and st.get("status") == rr.get("status"):
                    return rr
            except Exception:
                pass

        # Per-run flock prevents concurrent orchestrators from stepping on the same seed.
        with FileLock(seed_work / ".run.lock", non_blocking=True):
            atomic_write_json(status_path, {
                "seed_id": eff_seed_id,
                "status": "running",
                "ablation_mode": self.ablation_mode.value,
                "started_at": utc_now_iso(),
            })
            cp_store = CheckpointStore(state_dir / "checkpoints", self.stage_contracts)
            cp_state = cp_store.load(eff_seed_id) if resume else {"seed_id": eff_seed_id, "stages": {}}
            basic_only = self.ablation_mode == AblationMode.NO_HACKCHECK
            rework_limit = self.settings.budgets.hackcheck_rework_limit

            tracker = PipelineRunTracker(
                run_dir / "observability",
                seed_id=eff_seed_id,
                pillar=seed.pillar,
                ablation_mode=self.ablation_mode.value,
                heartbeat_sec=self.settings.budgets.heartbeat_interval_sec,
            )
            await tracker.start()

            seed_start_tokens = eff_ledger.total_tokens()
            graph: DirectedLockKeyHypergraph | None = None
            cut: BlueprintCut | None = None
            validation_report: ValidationReport | None = None
            blueprint: CompiledTaskBlueprint | None = None
            static_check_stats: dict[str, Any] = {}
            rework_rounds = 0
            last_hc_report: HackCheckReport | None = None
            cal_report: dict[str, Any] = {"status": "skipped"}

            try:
                # ---- Step 1 & Step 2 (skipped in no-graph ablation) ----
                if self.ablation_mode != AblationMode.NO_GRAPH:
                    eff_observer.set_phase(f"{eff_seed_id}:graph_build")
                    saved_g = cp_state.get("stages", {}).get("GRAPH_BUILD", {}).get("data")
                    if saved_g and isinstance(saved_g.get("graph"), dict):
                        graph = DirectedLockKeyHypergraph.from_dict(saved_g["graph"])
                    else:
                        pre_graph, pre_path = self._try_load_precomputed_graph(safe_id)
                        if pre_graph is not None:
                            g_exec = tracker.start_execution("graph_construction", sandbox="precomputed")
                            graph = pre_graph
                            cp_store.save_stage(eff_seed_id, "GRAPH_BUILD", {"graph": graph.to_dict()}, state=cp_state)
                            tracker.finish_execution(
                                g_exec,
                                status="completed",
                                decision="reused",
                                summary=f"reused precomputed graph.json from {pre_path}",
                            )
                    if graph is None:
                        g_exec = tracker.start_execution("graph_construction")
                        g_req = seed_work / "step1_graph" / "request"
                        g_out = seed_work / "step1_graph" / "outbox"
                        _copy_skill_into(g_req, self.settings.skills_root, "graph_construction")
                        _stage_readonly_compiler(g_req)
                        staged_seed_dir = stage_seed_for_agent(
                            seed,
                            g_req / "inbox" / "seed",
                            include_bundle=True,
                            nfs_seed_staging=use_nfs_seed_pull,
                            nfs_plan_path=g_req / SEED_PLAN_FILENAME,
                        )
                        prov_check_dir = (
                            materialize_provenance_shadow_tree(
                                seed,
                                seed_work / "step1_graph" / "provenance_shadow",
                                include_bundle=True,
                            )
                            if use_nfs_seed_pull
                            else staged_seed_dir
                        )
                        g_prompt = (
                            f"Construct v2 Directed Lock-Key Hypergraph graph.json for seed '{eff_seed_id}' "
                            f"(pillar={seed.pillar}). "
                            "Self-check with `validate-graph` (G1-G2) using "
                            "`PYTHONPATH=inbox/compiler python3 -m typedgraph2env.compiler validate-graph "
                            "--graph outbox/graph.json --seed-dir inbox/seed` and write to outbox/graph.json."
                        )
                        g_kwargs: dict[str, Any] = {
                            "role": "graph_construction",
                            "request_dir": g_req,
                            "outbox_dir": g_out,
                            "prompt": g_prompt,
                            "seed_id": eff_seed_id,
                            "validator": lambda ob, _sd=prov_check_dir: _validate_raw_graph_outbox(
                                ob,
                                seed_dir=_sd,
                            ),
                            "max_repairs": self.settings.budgets.graph_repair_limit,
                            "timeout_sec": self.settings.budgets.stage_timeout_sec,
                            "ledger": eff_ledger,
                        }
                        if _supports_kwarg(self.agent_runner.run_stage, "watchdog_callback"):
                            g_kwargs["watchdog_callback"] = _make_watchdog_cb(tracker, g_exec)
                        try:
                            g_res = await self.agent_runner.run_stage(**g_kwargs)
                        except InfrastructureFailure as exc:
                            _archive_partial_timeout(
                                tracker,
                                g_exec,
                                seed_id=eff_seed_id,
                                pillar=seed.pillar,
                                ablation_mode=self.ablation_mode.value,
                                stage="graph_construction",
                                exc=exc,
                            )
                            raise
                        g_archived = archive_execution_trace(
                            tracker.obs_root,
                            run_id=tracker.run_id,
                            execution_id=g_exec["id"],
                            seed_id=eff_seed_id,
                            pillar=seed.pillar,
                            ablation_mode=self.ablation_mode.value,
                            stage="graph_construction",
                            model=g_res.model,
                            started_at=g_exec["started_at"],
                            status="completed" if g_res.ok else "failed",
                            prompt_tokens=g_res.prompt_tokens,
                            completion_tokens=g_res.completion_tokens,
                            cached_tokens=g_res.cached_tokens,
                            cost_usd=g_res.cost_usd,
                            error_message=g_res.error,
                            raw_stream_tail=g_res.raw_stream_tail,
                            native_logs_dir=g_res.native_logs_dir,
                        )
                        tracker.finish_execution(
                            g_exec,
                            status="completed" if g_res.ok else "failed",
                            decision="pass" if g_res.ok else "fail",
                            prompt_tokens=g_res.prompt_tokens,
                            completion_tokens=g_res.completion_tokens,
                            cost_usd=g_res.cost_usd,
                            trace_archived=g_archived,
                            summary=f"repairs={g_res.repairs}",
                            watchdog=g_res.watchdog_state,
                        )
                        if not g_res.ok:
                            raise RuntimeError(f"graph_construction_failed: {g_res.error}")
                        graph = DirectedLockKeyHypergraph.from_dict(
                            json.loads((g_res.outbox_dir / "graph.json").read_text(encoding="utf-8"))
                        )
                        cp_store.save_stage(eff_seed_id, "GRAPH_BUILD", {"graph": graph.to_dict()}, state=cp_state)

                    eff_observer.set_phase(f"{eff_seed_id}:compile_sample")
                    cs_exec = tracker.start_execution("compile_sample", sandbox="host")
                    sampler = HypergraphCutSampler(graph)
                    sampling_cfg = self._sampling_config()
                    sampled = sampler.sample(sampling_cfg, coverage_tracker=coverage_tracker)
                    static_check_stats = sampler.last_stats.to_dict()
                    if not sampled:
                        tracker.finish_execution(cs_exec, status="failed", decision="fail", summary="0 valid cuts")
                        raise RuntimeError("no_valid_hypergraph_cut")
                    cut, validation_report = sampled[0]
                    recorded_sig: tuple[int, int, int] | None = None
                    if (
                        coverage_tracker is not None
                        and sampling_cfg.selection_strategy == "structural_coverage"
                        and not sampling_cfg.random_selection
                    ):
                        recorded_sig = coverage_tracker.record(validation_report)
                        coverage_tracker.save_json(state_dir / "coverage_tracker.json")
                    blueprint = emit_blueprint(graph, cut, validation_report, ablation_mode=self.ablation_mode.value)
                    bp_path = seed_work / "step2_compile" / "blueprint.json"
                    atomic_write_json(bp_path, blueprint.to_dict())
                    atomic_write_json(seed_work / "step2_compile" / "validation_report.json", validation_report.to_dict())
                    atomic_write_json(seed_work / "step2_compile" / "static_check_stats.json", static_check_stats)
                    cp_store.save_stage(
                        eff_seed_id,
                        "COMPILE_SAMPLE",
                        {"cut": cut.to_dict(), "blueprint": blueprint.to_dict(), "static_check_stats": static_check_stats},
                        state=cp_state,
                    )
                    dp_label = blueprint.difficulty_profile.topology_label if blueprint.difficulty_profile else ""
                    sig_note = f" sig={recorded_sig}" if recorded_sig is not None else ""
                    tracker.finish_execution(
                        cs_exec,
                        status="completed",
                        decision="pass",
                        summary=f"cut={cut.cut_id} topo={dp_label}{sig_note}",
                    )
                else:
                    blueprint = _make_minimal_nograph_blueprint(seed)

                # ---- Step 3 + Step 4 bounded rework loop (with optional calibration adjust) ----
                feedback_note = ""
                rework_owner_str = ""
                cal_round = 0
                current_task_dir: Path | None = None
                outstanding_audit_findings: tuple[dict[str, Any], ...] = ()

                while True:
                    eff_observer.set_phase(f"{eff_seed_id}:env_instantiate_r{rework_rounds}")
                    role = (
                        "direct_construction"
                        if self.ablation_mode == AblationMode.NO_GRAPH
                        else "env_instantiation"
                    )
                    b_exec = tracker.start_execution(role, rework_round=rework_rounds, calibration_round=cal_round)
                    step3_dir = seed_work / f"step3_build_r{rework_rounds}"
                    req_dir = step3_dir / "request"
                    out_dir = step3_dir / "outbox"
                    _copy_skill_into(req_dir, self.settings.skills_root, role)
                    _step3_bp = None if self.ablation_mode == AblationMode.NO_GRAPH else blueprint
                    _step3_basic_only = self.ablation_mode == AblationMode.NO_HACKCHECK
                    if self.ablation_mode == AblationMode.NO_GRAPH:
                        _stage_readonly_compiler(req_dir, include_static_hackcheck=True)
                        _stage_base_dockerfile(req_dir, base_image=DEFAULT_TASK_BASE_IMAGE)
                        stage_seed_for_agent(
                            seed,
                            req_dir / "inbox" / "seed",
                            include_bundle=False,
                            nfs_seed_staging=use_nfs_seed_pull,
                            nfs_plan_path=req_dir / SEED_PLAN_FILENAME,
                        )
                        prompt = (
                            f"Build a Harbor 1.4 (`schema_version = \"1.4\"`) task from inbox/seed/ for seed '{eff_seed_id}' "
                            "and write it to outbox/task/. Check `inbox/base_environment/Dockerfile.base` for everything "
                            "pre-installed, start `outbox/task/environment/Dockerfile` from `inbox/base_environment/Dockerfile` "
                            "(append only task-specific layers), and ensure rule-based static hackCheck passes before finishing: "
                            "`PYTHONPATH=inbox/compiler python3 -m typedgraph2env.hackcheck.static_checks --task-dir outbox/task`."
                        )
                    else:
                        assert blueprint is not None
                        _stage_readonly_compiler(req_dir, include_static_hackcheck=(not _step3_basic_only))
                        _stage_base_dockerfile(req_dir, base_image=blueprint.base_image or DEFAULT_TASK_BASE_IMAGE)
                        bp_for_worker = blueprint.to_dict()
                        bp_for_worker.pop("ablation_mode", None)
                        atomic_write_json(req_dir / "inbox" / "blueprint.json", bp_for_worker)
                        if graph is not None:
                            atomic_write_json(req_dir / "inbox" / "graph.json", graph.to_dict())
                        stage_seed_for_agent(
                            seed,
                            req_dir / "inbox" / "seed",
                            include_bundle=True,
                            nfs_seed_staging=use_nfs_seed_pull,
                            nfs_plan_path=req_dir / SEED_PLAN_FILENAME,
                        )
                        if _step3_basic_only:
                            prompt = (
                                "Instantiate the validated blueprint in inbox/blueprint.json into a Harbor 1.4 "
                                "(`schema_version = \"1.4\"`) task under outbox/task/. Check `inbox/base_environment/Dockerfile.base` "
                                "for everything pre-installed, start `outbox/task/environment/Dockerfile` from "
                                "`inbox/base_environment/Dockerfile` (append only task-specific layers), use `render-verifier`, "
                                "and verify only basic syntax (`bash -n` on shell scripts, `python3 -m py_compile` on "
                                "`tests/test_outputs.py`) and required Harbor 1.4 files/layout (skip Tier 2 static checks)."
                            )
                        else:
                            prompt = (
                                "Instantiate the validated blueprint in inbox/blueprint.json into a Harbor 1.4 "
                                "(`schema_version = \"1.4\"`) task under outbox/task/. Check `inbox/base_environment/Dockerfile.base` "
                                "for everything pre-installed, start `outbox/task/environment/Dockerfile` from "
                                "`inbox/base_environment/Dockerfile` (append only task-specific layers), use `render-verifier`, "
                                "and ensure rule-based static hackCheck passes before finishing: "
                                "`PYTHONPATH=inbox/compiler python3 -m typedgraph2env.hackcheck.static_checks "
                                "--task-dir outbox/task --blueprint inbox/blueprint.json`."
                            )
                    if feedback_note:
                        has_prev = False
                        if current_task_dir is not None and current_task_dir.is_dir():
                            _stage_previous_task_for_rework(current_task_dir, req_dir)
                            has_prev = True
                        rework_hint = (
                            "Start from `inbox/previous_task/` and re-align all task artifacts to the updated `inbox/blueprint.json`."
                            if rework_owner_str == "blueprint" and has_prev
                            else (
                                f"Start from `inbox/previous_task/` and apply minimal surgical fixes targeting owner='{rework_owner_str}' "
                                "without introducing spoilers or breaking passing contracts."
                                if has_prev
                                else "Fix the reported issues without introducing spoilers or breaking contracts."
                            )
                        )
                        prompt += (
                            f"\n\nREWORK ROUND {rework_rounds} (owner={rework_owner_str}):\n"
                            "<diagnostic_data>\n"
                            f"{feedback_note[:self.settings.budgets.feedback_max_chars]}\n"
                            "</diagnostic_data>\n"
                            f"{rework_hint}"
                        )

                    b_kwargs: dict[str, Any] = {
                        "role": role,
                        "request_dir": req_dir,
                        "outbox_dir": out_dir,
                        "prompt": prompt,
                        "seed_id": eff_seed_id,
                        "validator": lambda ob, _bp=_step3_bp, _bo=_step3_basic_only: _validate_task_outbox(
                            ob, blueprint=_bp, basic_only=_bo
                        ),
                        "max_repairs": self.settings.budgets.build_repair_limit,
                        "timeout_sec": self.settings.budgets.stage_timeout_sec,
                        "ledger": eff_ledger,
                    }
                    if _supports_kwarg(self.agent_runner.run_stage, "watchdog_callback"):
                        b_kwargs["watchdog_callback"] = _make_watchdog_cb(tracker, b_exec)
                    try:
                        b_res = await self.agent_runner.run_stage(**b_kwargs)
                    except InfrastructureFailure as exc:
                        _archive_partial_timeout(
                            tracker,
                            b_exec,
                            seed_id=eff_seed_id,
                            pillar=seed.pillar,
                            ablation_mode=self.ablation_mode.value,
                            stage=role,
                            exc=exc,
                        )
                        raise
                    b_archived = archive_execution_trace(
                        tracker.obs_root,
                        run_id=tracker.run_id,
                        execution_id=b_exec["id"],
                        seed_id=eff_seed_id,
                        pillar=seed.pillar,
                        ablation_mode=self.ablation_mode.value,
                        stage=role,
                        model=b_res.model,
                        started_at=b_exec["started_at"],
                        status="completed" if b_res.ok else "failed",
                        prompt_tokens=b_res.prompt_tokens,
                        completion_tokens=b_res.completion_tokens,
                        cached_tokens=b_res.cached_tokens,
                        cost_usd=b_res.cost_usd,
                        error_message=b_res.error,
                        raw_stream_tail=b_res.raw_stream_tail,
                        native_logs_dir=b_res.native_logs_dir,
                    )
                    tracker.finish_execution(
                        b_exec,
                        status="completed" if b_res.ok else "failed",
                        decision="pass" if b_res.ok else "fail",
                        prompt_tokens=b_res.prompt_tokens,
                        completion_tokens=b_res.completion_tokens,
                        cost_usd=b_res.cost_usd,
                        trace_archived=b_archived,
                        summary=f"round={rework_rounds} repairs={b_res.repairs}",
                        watchdog=b_res.watchdog_state,
                    )
                    if not b_res.ok:
                        raise RuntimeError(f"{role}_failed: {b_res.error}")
                    current_task_dir = _extract_task_dir(b_res.outbox_dir)

                    eff_observer.set_phase(f"{eff_seed_id}:hackcheck_r{rework_rounds}")
                    hc_exec = tracker.start_execution("hackcheck", rework_round=rework_rounds, calibration_round=cal_round)
                    try:
                        hc_report = await run_hackcheck(
                            current_task_dir,
                            blueprint,
                            self.sandbox_executor,
                            hackcheck_runner=None if basic_only else self.hackcheck_runner,
                            skills_root=self.settings.skills_root,
                            ledger=eff_ledger,
                            outstanding_findings=outstanding_audit_findings,
                            basic_only=basic_only,
                            seed_id=eff_seed_id,
                            timeout_sec=self.settings.budgets.stage_timeout_sec,
                            audit_work_dir=step3_dir / "hackcheck_audit",
                            watchdog_callback=_make_watchdog_cb(tracker, hc_exec),
                        )
                    except InfrastructureFailure as exc:
                        _archive_partial_timeout(
                            tracker,
                            hc_exec,
                            seed_id=eff_seed_id,
                            pillar=seed.pillar,
                            ablation_mode=self.ablation_mode.value,
                            stage="hackcheck",
                            exc=exc,
                        )
                        raise
                    last_hc_report = hc_report
                    outstanding_audit_findings = hc_report.outstanding_findings
                    hc_agent_meta = hc_report.probe_metadata.get("hackcheck_audit") or {}
                    hc_trace = hc_report.audit_trace or {}
                    hc_p_tok = int(hc_agent_meta.get("prompt_tokens", 0) or 0)
                    hc_c_tok = int(hc_agent_meta.get("completion_tokens", 0) or 0)
                    hc_cached_tok = int(hc_trace.get("cached_tokens", hc_agent_meta.get("cached_tokens", 0)) or 0)
                    hc_cost = float(hc_agent_meta.get("cost_usd", 0.0) or 0.0)
                    hc_model = str(hc_trace.get("model") or hc_agent_meta.get("model") or "")
                    hc_watchdog = str(hc_trace.get("watchdog_state") or hc_agent_meta.get("watchdog_state") or "healthy")
                    atomic_write_json(step3_dir / "hackcheck_report.json", hc_report.to_dict())
                    hc_archived = archive_execution_trace(
                        tracker.obs_root,
                        run_id=tracker.run_id,
                        execution_id=hc_exec["id"],
                        seed_id=eff_seed_id,
                        pillar=seed.pillar,
                        ablation_mode=self.ablation_mode.value,
                        stage="hackcheck",
                        model=hc_model,
                        started_at=hc_exec["started_at"],
                        status="completed" if hc_report.ok else "failed",
                        prompt_tokens=hc_p_tok,
                        completion_tokens=hc_c_tok,
                        cached_tokens=hc_cached_tok,
                        cost_usd=hc_cost,
                        raw_stream_tail=str(hc_trace.get("raw_stream_tail") or ""),
                        native_logs_dir=str(hc_trace.get("native_logs_dir") or ""),
                        summary_steps=[{
                            "source": "system",
                            "message": hc_report.format_feedback(2000),
                        }],
                    )
                    tracker.finish_execution(
                        hc_exec,
                        status="completed" if hc_report.ok else "failed",
                        decision="pass" if hc_report.ok else "fail",
                        prompt_tokens=hc_p_tok,
                        completion_tokens=hc_c_tok,
                        cost_usd=hc_cost,
                        trace_archived=hc_archived,
                        summary=(
                            f"errors={len(hc_report.errors)}"
                            + (f" owner={hc_report.rework_owner.value}" if hc_report.rework_owner else "")
                        ),
                        watchdog=hc_watchdog,
                    )

                    if hc_report.ok:
                        cal_exec = None
                        if self.rollout_calibrator is not None:
                            cal_exec = tracker.start_execution("calibrate", rework_round=rework_rounds, calibration_round=cal_round)
                        cal_report = await self._run_calibration_hook(current_task_dir, blueprint)
                        if cal_exec is not None:
                            tracker.finish_execution(
                                cal_exec,
                                status="completed",
                                decision=str(cal_report.get("status", "skipped")),
                                mean_reward=cal_report.get("mean_reward"),
                                rewards=cal_report.get("rewards") or [],
                                summary=str(cal_report.get("status", "")),
                            )
                        if (
                            cal_report["status"] in {"too_easy", "too_hard"}
                            and cal_round < self.settings.budgets.calibration_rounds
                            and graph is not None
                            and cut is not None
                            and self.ablation_mode not in {AblationMode.NO_GRAPH, AblationMode.NO_3D_DIFF}
                        ):
                            direction = "harder" if cal_report["status"] == "too_easy" else "easier"
                            new_cut = adjust_cut_difficulty(graph, cut, direction)
                            if new_cut is not None:
                                cal_round += 1
                                cut = new_cut
                                validation_report = validate_blueprint(graph, cut)
                                blueprint = emit_blueprint(graph, cut, validation_report, ablation_mode=self.ablation_mode.value)
                                feedback_note = f"Difficulty calibration shifted cut {direction} (new cut={cut.cut_id})."
                                rework_owner_str = "blueprint"
                                outstanding_audit_findings = ()
                                rework_rounds += 1
                                continue
                        break

                    if rework_rounds >= rework_limit:
                        raise RuntimeError(
                            f"hackcheck_exhausted_rework ({rework_limit}): {hc_report.format_feedback()}"
                        )

                    rework_rounds += 1
                    rework_owner_str = hc_report.rework_owner.value if hc_report.rework_owner else "dockerfile"
                    feedback_note = hc_report.format_feedback(self.settings.budgets.feedback_max_chars)
                    eff_observer.emit(
                        "hackcheck_rework",
                        seed_id=eff_seed_id,
                        round=rework_rounds,
                        owner=rework_owner_str,
                    )

                assert current_task_dir is not None
                # Publish a clean Harbor 1.4 task package (no blueprint.json inside deliverables/<seed_id>/).
                # Store blueprint.json in sibling deliverables_meta/<seed_id>/ for offline Table 2 audits.
                meta_dir = seed_work / "release_stage"
                if meta_dir.exists():
                    shutil.rmtree(meta_dir)
                shutil.copytree(current_task_dir, meta_dir, symlinks=False)
                bp_in_pkg = meta_dir / "blueprint.json"
                if bp_in_pkg.exists() or bp_in_pkg.is_symlink():
                    bp_in_pkg.unlink()
                blueprint_meta_path: Path | None = None
                if blueprint is not None and self.ablation_mode != AblationMode.NO_GRAPH:
                    blueprint_meta_path = run_dir / "deliverables_meta" / eff_seed_id / "blueprint.json"
                    atomic_write_json(blueprint_meta_path, blueprint.to_dict())

                tokens_used = eff_ledger.total_tokens() - seed_start_tokens
                dp_dict = (
                    blueprint.difficulty_profile.to_dict()
                    if blueprint and blueprint.difficulty_profile
                    else None
                )
                eff_bundle_size = 1 if self.ablation_mode == AblationMode.NO_GRAPH else (1 + len(seed.coupled_members))
                result_payload = {
                    "seed_id": eff_seed_id,
                    "pillar": seed.pillar,
                    "ablation_mode": self.ablation_mode.value,
                    "bundle_size": eff_bundle_size,
                    "status": "passed",
                    "deliverable_dir": str(deliverable_dir),
                    "blueprint_path": str(blueprint_meta_path) if blueprint_meta_path is not None else None,
                    "rework_rounds": rework_rounds,
                    "tokens_used": tokens_used,
                    "difficulty_profile": dp_dict,
                    "static_check_stats": static_check_stats,
                    "hackcheck": last_hc_report.to_dict() if last_hc_report else None,
                    "calibration": cal_report,
                    "attribution": seed.attribution,
                    "run_id": tracker.run_id,
                    "finished_at": utc_now_iso(),
                }
                digest = two_phase_publish(
                    meta_dir,
                    deliverable_dir,
                    intent_path,
                    result_path,
                    result_payload,
                )
                result_payload["release_digest"] = digest
                atomic_write_json(status_path, {"seed_id": eff_seed_id, "status": "passed", "release_digest": digest})
                tracker.finish(
                    status="passed",
                    reason="delivered",
                    release_digest=digest,
                    difficulty_profile=dp_dict,
                    calibration=cal_report,
                    rework_rounds=rework_rounds,
                )
                eff_observer.inc_counter("seeds_passed", 1)
                eff_observer.emit("seed_passed", seed_id=eff_seed_id, rework_rounds=rework_rounds, tokens=tokens_used)
                return result_payload

            except Exception as exc:
                retryable, category = classify_exception(exc)
                tokens_used = eff_ledger.total_tokens() - seed_start_tokens
                # Tag unattributed intermediate tokens for this seed in ledger summary cleanly via final outcome record.
                eff_ledger.record(
                    seed_id=eff_seed_id,
                    stage="seed_outcome",
                    outcome="discarded",
                    prompt_tokens=0,
                    completion_tokens=0,
                    cost_usd=0.0,
                )
                result_payload = {
                    "seed_id": eff_seed_id,
                    "pillar": seed.pillar,
                    "ablation_mode": self.ablation_mode.value,
                    "status": "failed",
                    "failure_reason": str(exc),
                    "failure_category": category,
                    "retryable_infra": retryable,
                    "rework_rounds": rework_rounds,
                    "tokens_used": tokens_used,
                    "static_check_stats": static_check_stats,
                    "hackcheck": last_hc_report.to_dict() if last_hc_report else None,
                    "run_id": tracker.run_id,
                    "finished_at": utc_now_iso(),
                }
                atomic_write_json(status_path, {"seed_id": eff_seed_id, "status": "failed"})
                atomic_write_json(result_path, result_payload)
                tracker.finish(
                    status="failed",
                    reason=str(exc),
                    rework_rounds=rework_rounds,
                )
                eff_observer.inc_counter("seeds_failed", 1)
                eff_observer.emit("seed_failed", seed_id=eff_seed_id, reason=str(exc), category=category)
                return result_payload
            finally:
                await tracker.stop()
