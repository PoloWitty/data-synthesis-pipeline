"""Batch driver with flock mutex, immutable plan.json, asyncio concurrency isolation, resume, and reporting."""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from pathlib import Path
from typing import Any

from typedgraph2env.compiler import StructuralCoverageTracker
from typedgraph2env.runtime import (
    FileLock,
    RunObserver,
    TokenCostLedger,
    atomic_write_json,
    check_disk_space,
    utc_now_iso,
)

from .macro_graph import MacroGraphConfig, build_and_sample_macro_bundles
from .orchestrator import AblationMode, TypedGraphOrchestrator


class BatchDriver:
    """Runs a validated seed manifest concurrently with strict isolation and resume safety."""

    def __init__(self, orchestrator: TypedGraphOrchestrator) -> None:
        self.orchestrator = orchestrator

    def validate_manifest(self, entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
        seen: set[str] = set()
        validated: list[dict[str, Any]] = []
        for idx, item in enumerate(entries):
            seed_id = str(item.get("seed_id", "")).strip()
            pillar = str(item.get("pillar", "")).strip()
            seed_dir = Path(str(item.get("seed_dir", "")))
            if not seed_id:
                raise ValueError(f"Manifest entry #{idx} missing seed_id")
            if seed_id in seen:
                raise ValueError(f"Duplicate seed_id in manifest: {seed_id}")
            if pillar not in {"se", "paper"}:
                raise ValueError(f"Manifest entry '{seed_id}' has invalid pillar {pillar!r}")
            if not seed_dir.is_dir():
                raise ValueError(f"Manifest entry '{seed_id}' seed_dir not found: {seed_dir}")
            seen.add(seed_id)
            item_out: dict[str, Any] = {
                "seed_id": seed_id,
                "pillar": pillar,
                "seed_dir": str(seed_dir.resolve()),
            }
            for opt_key in (
                "source",
                "title",
                "nfs_rel_path",
                "bundle_id",
                "domain_group",
                "bundle_size",
                "wave",
                "wave_order",
                "member_seeds",
                "macro_edges",
            ):
                if opt_key in item:
                    item_out[opt_key] = item[opt_key]
            validated.append(item_out)
        return validated

    @staticmethod
    def _is_terminal_resumed(run_dir: Path, seed_id: str) -> dict[str, Any] | None:
        safe_id = "".join(c if c.isalnum() or c in "._-" else "_" for c in seed_id)
        status_path = run_dir / "state" / f"{safe_id}.status.json"
        result_path = run_dir / "state" / f"{safe_id}.result.json"
        if not (status_path.is_file() and result_path.is_file()):
            return None
        try:
            st = json.loads(status_path.read_text(encoding="utf-8"))
            rr = json.loads(result_path.read_text(encoding="utf-8"))
        except Exception:
            return None
        s_val = st.get("status")
        r_val = rr.get("status")
        if s_val in {"passed", "failed"} and r_val in {"passed", "failed"}:
            if s_val != r_val:
                return {
                    "seed_id": seed_id,
                    "status": "failed",
                    "failure_reason": "runner_exit_mismatch",
                }
            return rr
        return None

    async def run(
        self,
        entries: list[dict[str, Any]],
        run_dir: Path,
        *,
        concurrency: int = 4,
        resume: bool = False,
        target_quotas: dict[str, int] | None = None,
        auto_macro_graph: bool = True,
        macro_config: MacroGraphConfig | None = None,
    ) -> dict[str, Any]:
        run_dir = Path(run_dir)
        run_dir.mkdir(parents=True, exist_ok=True)
        disk_ok, free_mb, _ = check_disk_space(
            run_dir,
            min_free_mb=self.orchestrator.settings.budgets.min_disk_free_mb,
            warn_free_mb=self.orchestrator.settings.budgets.warn_disk_free_mb,
        )
        if not disk_ok:
            raise RuntimeError(f"Insufficient disk space ({free_mb:.1f} MiB free)")

        validated = self.validate_manifest(entries)
        norm_quotas: dict[str, int] | None = None
        if target_quotas:
            cleaned_q = {
                k: int(v)
                for k, v in target_quotas.items()
                if k in {"se", "paper"} and v is not None and int(v) > 0
            }
            if cleaned_q:
                norm_quotas = cleaned_q

        with FileLock(run_dir / "batch.lock", non_blocking=True):
            plan_path = run_dir / "plan.json"
            if resume and plan_path.is_file():
                saved_plan = json.loads(plan_path.read_text(encoding="utf-8"))
                if isinstance(saved_plan.get("entries"), list):
                    validated = saved_plan["entries"]
                if norm_quotas is None and isinstance(saved_plan.get("target_quotas"), dict):
                    norm_quotas = {
                        k: int(v) for k, v in saved_plan["target_quotas"].items() if k in {"se", "paper"}
                    }
            else:
                if (
                    self.orchestrator.ablation_mode != AblationMode.NO_GRAPH
                    and auto_macro_graph
                    and validated
                    and not any("member_seeds" in e for e in validated)
                ):
                    macro_graph, validated = build_and_sample_macro_bundles(validated, config=macro_config)
                    atomic_write_json(run_dir / "macro_graph.json", macro_graph.to_dict())
                atomic_write_json(plan_path, {
                    "created_at": utc_now_iso(),
                    "ablation_mode": self.orchestrator.ablation_mode.value,
                    "concurrency": int(concurrency),
                    "target_quotas": norm_quotas,
                    "total_seeds": len(validated),
                    "entries": validated,
                })

            ledger = TokenCostLedger(path=run_dir / "cost_ledger.json")
            if resume:
                ledger.load_if_exists()
            coverage_tracker_path = run_dir / "state" / "coverage_tracker.json"
            if resume:
                if coverage_tracker_path.is_file():
                    coverage_tracker = StructuralCoverageTracker.load_json(coverage_tracker_path)
                else:
                    coverage_tracker = StructuralCoverageTracker()
                    state_dir = run_dir / "state"
                    if state_dir.is_dir():
                        for rp in sorted(state_dir.glob("*.result.json")):
                            try:
                                rr = json.loads(rp.read_text(encoding="utf-8"))
                            except Exception:
                                continue
                            if rr.get("status") != "passed":
                                continue
                            dp = rr.get("difficulty_profile")
                            if isinstance(dp, dict):
                                sk_val = int(dp.get("state_lock_count", 0) or 0) + int(
                                    dp.get("knowledge_lock_count", 0) or 0
                                )
                                d_val = int(dp.get("min_critical_depth", 0) or 0)
                                t_val = int(dp.get("topology_tier", 0) or 0)
                                coverage_tracker.record_signature((sk_val, d_val, t_val))
            else:
                coverage_tracker = StructuralCoverageTracker()
            observer = RunObserver(
                run_dir,
                heartbeat_interval_sec=self.orchestrator.settings.budgets.heartbeat_interval_sec,
                stale_sec=self.orchestrator.settings.budgets.heartbeat_stale_sec,
            )
            await observer.start()
            sem = asyncio.Semaphore(max(1, int(concurrency)))
            use_bundles = self.orchestrator.ablation_mode != AblationMode.NO_GRAPH

            async def _run_entry(entry: dict[str, Any]) -> dict[str, Any]:
                sid = entry["seed_id"]
                if resume:
                    cached = self._is_terminal_resumed(run_dir, sid)
                    if cached is not None:
                        return cached
                b_spec = entry if (use_bundles and ("member_seeds" in entry or "macro_edges" in entry)) else None
                async with sem:
                    try:
                        return await self.orchestrator.run_seed(
                            Path(entry["seed_dir"]),
                            run_dir,
                            seed_id=sid,
                            pillar=entry["pillar"],
                            bundle_spec=b_spec,
                            resume=resume,
                            ledger=ledger,
                            observer=observer,
                            coverage_tracker=coverage_tracker,
                        )
                    except Exception as exc:
                        return {
                            "seed_id": sid,
                            "pillar": entry["pillar"],
                            "status": "failed",
                            "failure_reason": f"isolated_worker_crash: {exc}",
                        }

            reserve_unattempted = 0
            try:
                if norm_quotas is None:
                    results = list(await asyncio.gather(*(_run_entry(e) for e in validated)))
                else:
                    results = []
                    queues: dict[str, list[tuple[int, int, dict[str, Any]]]] = {"se": [], "paper": []}
                    for idx, e in enumerate(validated):
                        queues.setdefault(e["pillar"], []).append((int(e.get("wave_order") or 0), idx, e))
                    for p_key in queues:
                        queues[p_key].sort(key=lambda item: (item[0], item[1]))

                    async def _drain_pillar(p_key: str) -> tuple[list[dict[str, Any]], int]:
                        items = [it[2] for it in queues.get(p_key, [])]
                        if p_key not in norm_quotas:
                            res_all = list(await asyncio.gather(*(_run_entry(e) for e in items)))
                            return res_all, 0
                        quota = norm_quotas[p_key]
                        p_results: list[dict[str, Any]] = []
                        passed_count = 0
                        cursor = 0
                        in_flight: set[asyncio.Task[dict[str, Any]]] = set()

                        while cursor < len(items) or in_flight:
                            while (
                                cursor < len(items)
                                and (passed_count + len(in_flight)) < quota
                            ):
                                entry_next = items[cursor]
                                cursor += 1
                                in_flight.add(asyncio.create_task(_run_entry(entry_next)))

                            if not in_flight:
                                break
                            done, pending = await asyncio.wait(
                                in_flight, return_when=asyncio.FIRST_COMPLETED
                            )
                            in_flight = set(pending)
                            for task_done in done:
                                r_item = task_done.result()
                                p_results.append(r_item)
                                if r_item.get("status") == "passed":
                                    passed_count += 1

                        unattempted = max(0, len(items) - cursor)
                        return p_results, unattempted

                    pillar_outs = await asyncio.gather(
                        _drain_pillar("se"),
                        _drain_pillar("paper"),
                    )
                    for p_res, p_unatt in pillar_outs:
                        results.extend(p_res)
                        reserve_unattempted += p_unatt
            finally:
                await observer.stop()

            return generate_report(
                run_dir,
                results=results,
                ledger=ledger,
                reserve_unattempted=reserve_unattempted,
                target_quotas=norm_quotas,
            )


def generate_report(
    run_dir: Path,
    *,
    results: list[dict[str, Any]] | None = None,
    ledger: TokenCostLedger | None = None,
    reserve_unattempted: int = 0,
    target_quotas: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Generate summary.json and summary.md with Yield, 4D distribution, failures, and amortized cost."""
    run_dir = Path(run_dir)
    if results is None:
        results = []
        state_dir = run_dir / "state"
        if state_dir.is_dir():
            for rp in sorted(state_dir.glob("*.result.json")):
                try:
                    results.append(json.loads(rp.read_text(encoding="utf-8")))
                except Exception:
                    continue

    ledger_summary: dict[str, Any] = {}
    if ledger is not None:
        ledger_summary = ledger.summary()
    elif (run_dir / "cost_ledger.json").is_file():
        try:
            ledger_summary = json.loads((run_dir / "cost_ledger.json").read_text(encoding="utf-8"))
        except Exception:
            ledger_summary = {}

    total = len(results)
    passed = [r for r in results if r.get("status") == "passed"]
    failed = [r for r in results if r.get("status") != "passed"]
    by_pillar = Counter(r.get("pillar", "unknown") for r in passed)
    topo_dist = Counter(
        (r.get("difficulty_profile") or {}).get("topology_label", "none")
        for r in passed
    )
    depth_dist = Counter(
        str((r.get("difficulty_profile") or {}).get("min_critical_depth", 0))
        for r in passed
    )
    total_locks_dist = Counter(
        str(
            int((r.get("difficulty_profile") or {}).get("state_lock_count", 0) or 0)
            + int((r.get("difficulty_profile") or {}).get("knowledge_lock_count", 0) or 0)
        )
        for r in passed
    )
    sig_dist = Counter(
        f"{int((r.get('difficulty_profile') or {}).get('state_lock_count', 0) or 0) + int((r.get('difficulty_profile') or {}).get('knowledge_lock_count', 0) or 0)},"
        f"{int((r.get('difficulty_profile') or {}).get('min_critical_depth', 0) or 0)},"
        f"{int((r.get('difficulty_profile') or {}).get('topology_tier', 0) or 0)}"
        for r in passed
    )
    bundle_dist = {
        "se": dict(Counter(str(r.get("bundle_size", 1)) for r in passed if r.get("pillar") == "se")),
        "paper": dict(Counter(str(r.get("bundle_size", 1)) for r in passed if r.get("pillar") == "paper")),
    }
    failure_reasons = Counter(
        str(r.get("failure_reason", "unknown")).split(":", 1)[0]
        for r in failed
    )

    static_eval_total = 0
    static_pass_total = 0
    static_by_rule: Counter[str] = Counter()
    static_by_check: Counter[str] = Counter()
    for r in results:
        st = r.get("static_check_stats") or {}
        if not isinstance(st, dict):
            continue
        static_eval_total += int(st.get("candidates_evaluated", 0) or 0)
        static_pass_total += int(st.get("passed", 0) or 0)
        for k, v in (st.get("intercepted_by_rule") or {}).items():
            static_by_rule[str(k)] += int(v)
        for k, v in (st.get("intercepted_by_check") or {}).items():
            static_by_check[str(k)] += int(v)
    static_check_stats_agg = {
        "candidates_evaluated": static_eval_total,
        "passed": static_pass_total,
        "intercepted_by_rule": dict(sorted(static_by_rule.items())),
        "intercepted_by_check": dict(sorted(static_by_check.items())),
    }

    totals = ledger_summary.get("totals") or {}
    total_tokens = int(totals.get("prompt_tokens", 0)) + int(totals.get("completion_tokens", 0))
    total_cost_usd = float(totals.get("cost_usd", 0.0))
    yield_rate = (len(passed) / total) if total else 0.0
    amortized_tokens = (total_tokens / len(passed)) if passed else None
    amortized_cost = (total_cost_usd / len(passed)) if passed else None

    summary = {
        "generated_at": utc_now_iso(),
        "run_dir": str(run_dir),
        "total_seeds": total,
        "passed": len(passed),
        "failed": len(failed),
        "reserve_unattempted": int(reserve_unattempted),
        "target_quotas": target_quotas,
        "yield_rate": round(yield_rate, 4),
        "passed_by_pillar": dict(by_pillar),
        "bundle_size_distribution": bundle_dist,
        "topology_distribution": dict(topo_dist),
        "critical_path_depth_distribution": dict(depth_dist),
        "total_locks_distribution": dict(sorted(total_locks_dist.items())),
        "structural_signature_distribution": dict(sorted(sig_dist.items())),
        "static_check_stats": static_check_stats_agg,
        "failure_taxonomy": dict(failure_reasons),
        "cost_totals": {
            "total_tokens": total_tokens,
            "total_cost_usd": round(total_cost_usd, 6),
            "amortized_tokens_per_delivered": round(amortized_tokens, 1) if amortized_tokens is not None else None,
            "amortized_cost_usd_per_delivered": round(amortized_cost, 6) if amortized_cost is not None else None,
        },
        "results": results,
    }
    atomic_write_json(run_dir / "summary.json", summary)

    md_lines = [
        "# typedgraph2env Run Summary",
        "",
        f"- **Run Dir**: `{run_dir}`",
        f"- **Total Seeds**: {total} | **Passed**: {len(passed)} | **Failed**: {len(failed)} | **Yield**: {yield_rate:.1%}",
        f"- **Passed by Pillar**: {dict(by_pillar)}",
        f"- **Topology Distribution**: {dict(topo_dist)}",
        f"- **Depth Distribution**: {dict(depth_dist)}",
        f"- **Static Check Intercepts**: {static_check_stats_agg['intercepted_by_check']}",
        f"- **Total Tokens**: {total_tokens} (USD {total_cost_usd:.4f})",
        (
            f"- **Amortized Cost / Delivered**: {amortized_tokens:.1f} tokens (USD {amortized_cost:.4f})"
            if amortized_tokens is not None and amortized_cost is not None
            else "- **Amortized Cost / Delivered**: N/A (0 delivered)"
        ),
        "",
        "## Failure Taxonomy",
        "",
    ]
    if failure_reasons:
        for k, v in sorted(failure_reasons.items()):
            md_lines.append(f"- `{k}`: {v}")
    else:
        md_lines.append("- None")
    (run_dir / "summary.md").write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    return summary
