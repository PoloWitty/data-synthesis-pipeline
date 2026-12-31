"""Unified CLI for typedgraph2env (`python3 -m typedgraph2env ...`)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path, PurePosixPath

from .compiler import (
    BlueprintCut,
    CompiledTaskBlueprint,
    DirectedLockKeyHypergraph,
    HypergraphCutSampler,
    SamplingConfig,
    compute_compiler_fingerprint,
    emit_blueprint,
    validate_blueprint,
    validate_graph,
    verify_compiler,
)
from .control import BatchController, build_control_template
from .hackcheck import run_hackcheck
from .observability import (
    DEFAULT_INTERVAL,
    DEFAULT_MAX_BYTES,
    E2BControlTraceReader,
    E2BNFSTraceReader,
    LocalTraceReader,
    run_trace_sync_loop,
    serve_dashboard,
)
from .observability.sync_traces import MOUNT_POINT as TRACE_SYNC_MOUNT_POINT
from .pipeline import (
    DEFAULT_PART_B_MACRO_GRAPH_NAME,
    DEFAULT_PART_B_MANIFEST_NAME,
    DEFAULT_PART_B_MANIFEST_PATH,
    DEFAULT_PART_B_REPORT_NAME,
    AblationMode,
    BatchDriver,
    MacroGraphConfig,
    TypedGraphOrchestrator,
    audit_task_dir,
    build_and_sample_macro_bundles,
    curate_part_b_initial_pool,
    generate_report,
    load_manifest,
    resolve_blueprint_path_for_task,
)
from .runtime import (
    DEFAULT_NFS_SERVER,
    DEFAULT_NFS_SOURCE,
    DEFAULT_TASK_BASE_NAME,
    E2BAgentRunner,
    HarborE2BSandboxExecutor,
    LocalSubprocessSandboxExecutor,
    atomic_write_json,
    build_task_base_template,
    load_settings,
    sync_seed_pool_to_e2b_nfs,
)


def _load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _resolve_control_manifest(
    action: str,
    manifest: Path | None,
    *,
    resume: bool,
    workspace: Path,
    batch: str,
) -> Path | None:
    if action != "up" or manifest is not None or resume:
        return manifest
    ctl_state_exists = (workspace / "control" / f"{batch}.json").is_file()
    if ctl_state_exists:
        return None
    return DEFAULT_PART_B_MANIFEST_PATH


def _resolve_nfs_trace_root(
    batch: str,
    state: dict[str, object],
    explicit_remote_root: str | None,
) -> str:
    if explicit_remote_root:
        return explicit_remote_root
    remote_ws = str(state.get("remote_workspace") or "").strip()
    mount_root = str(state.get("nfs_mount_root") or "/mnt/tg2e-nfs").strip()
    if remote_ws and mount_root:
        try:
            rel_ws = PurePosixPath(remote_ws).relative_to(PurePosixPath(mount_root))
            return str(PurePosixPath(TRACE_SYNC_MOUNT_POINT) / rel_ws / "batches" / batch / "observability")
        except ValueError:
            pass
    return f"{TRACE_SYNC_MOUNT_POINT}/batches/{batch}/observability"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="typedgraph2env",
        description="typedgraph2env: Bipartite lock-key graph compiled RL env synthesis CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    cc_p = sub.add_parser("check-compiler", help="Verify compiler fingerprint integrity")
    cc_p.add_argument("--fingerprint", type=Path, default=None)

    cg_p = sub.add_parser("compile-graph", help="Validate raw graph and optionally compile a cut into blueprint")
    cg_p.add_argument("--graph", type=Path, required=True)
    cg_p.add_argument("--cut", type=Path, default=None)
    cg_p.add_argument("--seed-dir", type=Path, default=None)
    cg_p.add_argument("--ablation-mode", choices=[m.value for m in AblationMode], default="full")
    cg_p.add_argument("--out", type=Path, default=None)

    sc_p = sub.add_parser("sample-cuts", help="Sample 3D-controlled BlueprintCuts passing B1-B4")
    sc_p.add_argument("--graph", type=Path, required=True)
    sc_p.add_argument("--max-selected", type=int, default=3)
    sc_p.add_argument("--start-cut-mode", choices=("upstream", "balanced", "prematerialized"), default="upstream")
    sc_p.add_argument("--target-cut-mode", choices=("full", "truncated_stage"), default="full")
    sc_p.add_argument("--difficulty-tier", choices=("easy", "medium", "hard", "structural_coverage"), default=None)
    sc_p.add_argument(
        "--selection-strategy",
        choices=("structural_coverage", "composite_rank", "random"),
        default=None,
    )
    sc_p.add_argument("--random-selection", action="store_true")
    sc_p.add_argument("--seed", type=int, default=42)
    sc_p.add_argument("--out", type=Path, default=None)

    hc_p = sub.add_parser("hackcheck", help="Run Step 4 hackCheck on a Harbor 1.4 task directory")
    hc_p.add_argument("--task-dir", type=Path, required=True)
    hc_p.add_argument("--blueprint", type=Path, default=None)
    hc_p.add_argument("--backend", choices=("local", "e2b"), default="local")
    hc_p.add_argument("--basic-only", action="store_true")

    run_p = sub.add_parser("run", help="Run 4-step synthesis pipeline for a single seed")
    run_p.add_argument("--seed-dir", type=Path, required=True)
    run_p.add_argument("--seed-id", default=None)
    run_p.add_argument("--pillar", choices=("se", "paper"), default=None)
    run_p.add_argument("--run-dir", type=Path, required=True)
    run_p.add_argument("--ablation-mode", choices=[m.value for m in AblationMode], default="full")
    run_p.add_argument("--difficulty-tier", choices=("easy", "medium", "hard", "structural_coverage"), default=None)
    run_p.add_argument("--precomputed-graphs-dir", type=Path, default=None, help="Reuse validated graph.json files from a prior run dir")
    run_p.add_argument("--pool", choices=("pilot", "production"), default=None, help="E2B pool override for worker/verifier sandboxes")
    run_p.add_argument("--nfs-source", default=None, help="E2B NFS export (<server>:<path>) for transient worker seed pull")
    run_p.add_argument("--handoff-nfs-root", default=None, help="Local/control mounted NFS root for archive handoff")
    run_p.add_argument("--resume", action="store_true")

    batch_p = sub.add_parser("batch", help="Run concurrent synthesis across a JSONL seed manifest")
    batch_p.add_argument(
        "--manifest",
        type=Path,
        default=DEFAULT_PART_B_MANIFEST_PATH,
        help="JSONL seed manifest (default: v2 disjoint 396-bundle Part B manifest)",
    )
    batch_p.add_argument("--run-dir", type=Path, required=True)
    batch_p.add_argument("--ablation-mode", choices=[m.value for m in AblationMode], default="full")
    batch_p.add_argument("--difficulty-tier", choices=("easy", "medium", "hard", "structural_coverage"), default=None)
    batch_p.add_argument("--precomputed-graphs-dir", type=Path, default=None, help="Reuse validated graph.json files from a prior run dir")
    batch_p.add_argument("--pool", choices=("pilot", "production"), default=None, help="E2B pool override for worker/verifier sandboxes")
    batch_p.add_argument("--concurrency", type=int, default=4)
    batch_p.add_argument("--target-se", type=int, default=None, help="Stop launching reserve SE seeds once N passed")
    batch_p.add_argument("--target-paper", type=int, default=None, help="Stop launching reserve Paper seeds once N passed")
    batch_p.add_argument("--nfs-source", default=None, help="E2B NFS export (<server>:<path>) for transient worker seed pull")
    batch_p.add_argument("--handoff-nfs-root", default=None, help="Local/control mounted NFS root for archive handoff")
    batch_p.add_argument("--resume", action="store_true")

    sns_p = sub.add_parser(
        "sync-nfs-seeds",
        help="One-time idempotent upload of all unique raw seeds in a manifest onto E2B cluster NFS",
    )
    sns_p.add_argument(
        "--manifest",
        type=Path,
        default=DEFAULT_PART_B_MANIFEST_PATH,
        help="JSONL seed manifest (default: v2 disjoint 396-bundle Part B manifest)",
    )
    sns_p.add_argument("--nfs-source", default=DEFAULT_NFS_SOURCE)
    sns_p.add_argument("--nfs-server", default=DEFAULT_NFS_SERVER)
    sns_p.add_argument("--out-manifest", type=Path, default=None)

    _default_mg = MacroGraphConfig()
    cpb_p = sub.add_parser(
        "curate-part-b",
        help="Extract closed Part B initial seed pool from SETA Synth+Evol and build Level-1 Macro-Graph bundles",
    )
    cpb_p.add_argument("--workspace-root", type=Path, default=Path.cwd())
    cpb_p.add_argument("--out-dir", type=Path, required=True)
    cpb_p.add_argument("--pool-scope", choices=("scope_b", "waves_475", "final_250"), default="scope_b")
    cpb_p.add_argument("--target-se", type=int, default=160)
    cpb_p.add_argument("--target-paper", type=int, default=90)
    cpb_p.add_argument("--base-affinity-threshold", type=float, default=_default_mg.base_affinity_threshold)
    cpb_p.add_argument("--size-threshold-step", type=float, default=_default_mg.size_threshold_step)
    cpb_p.add_argument("--max-bundle-records", type=int, default=_default_mg.max_bundle_records)
    cpb_p.add_argument("--allow-overlap", action="store_true", help="Disable strict disjoint partitioning (legacy ego-bundles)")
    cpb_p.add_argument("--max-neighbor-reuse", type=int, default=_default_mg.max_neighbor_reuse)
    cpb_p.add_argument("--manifest-name", default=DEFAULT_PART_B_MANIFEST_NAME)
    cpb_p.add_argument("--macro-graph-name", default=DEFAULT_PART_B_MACRO_GRAPH_NAME)
    cpb_p.add_argument("--report-name", default=DEFAULT_PART_B_REPORT_NAME)

    bmg_p = sub.add_parser(
        "build-macro-graph",
        help="Build Level-1 Corpus Macro-Graph and sample adaptive bundles for any JSONL seed manifest",
    )
    bmg_p.add_argument("--manifest", type=Path, required=True)
    bmg_p.add_argument("--out-dir", type=Path, required=True)
    bmg_p.add_argument("--base-affinity-threshold", type=float, default=_default_mg.base_affinity_threshold)
    bmg_p.add_argument("--size-threshold-step", type=float, default=_default_mg.size_threshold_step)
    bmg_p.add_argument("--max-bundle-records", type=int, default=_default_mg.max_bundle_records)
    bmg_p.add_argument("--allow-overlap", action="store_true", help="Disable strict disjoint partitioning (legacy ego-bundles)")
    bmg_p.add_argument("--max-neighbor-reuse", type=int, default=_default_mg.max_neighbor_reuse)

    au_p = sub.add_parser("audit", help="Run offline Table 2 quality audit (I1-I4) on a task directory")
    au_p.add_argument("--task-dir", type=Path, required=True)
    au_p.add_argument("--blueprint", type=Path, default=None)

    rp_p = sub.add_parser("report", help="Generate summary.json and summary.md for a run directory")
    rp_p.add_argument("--run-dir", type=Path, required=True)

    obs_p = sub.add_parser("observe", help="Serve the read-only live web observatory dashboard")
    obs_p.add_argument("--run-dir", type=Path, default=None)
    obs_p.add_argument("--workspace", type=Path, default=None)
    obs_p.add_argument("--batch", default=None)
    obs_p.add_argument("--host", default="127.0.0.1")
    obs_p.add_argument("--port", type=int, default=8090)

    st_p = sub.add_parser("sync-traces", help="Periodically sync archived trajectories into local dashboard")
    st_p.add_argument("--workspace", type=Path, required=True)
    st_p.add_argument("--batch", required=True)
    st_p.add_argument("--remote-root", default=None)
    st_p.add_argument("--run-id", default=None)
    st_p.add_argument("--mode", choices=("nfs", "control", "local"), default="local")
    st_p.add_argument("--interval", type=int, default=DEFAULT_INTERVAL)
    st_p.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES)
    st_p.add_argument("--once", action="store_true")
    st_p.add_argument("--nfs-server", default="")
    st_p.add_argument("--nfs-source", default="")

    ctl_p = sub.add_parser("control", help="Manage decoupled E2B control sandbox for a batch")
    ctl_p.add_argument("action", choices=("up", "status", "down"))
    ctl_p.add_argument("--workspace", type=Path, required=True)
    ctl_p.add_argument("--batch", required=True)
    ctl_p.add_argument("--template", default="tg2e-control")
    ctl_p.add_argument("--pool", choices=("pilot", "production"), default="pilot")
    ctl_p.add_argument("--allow-production", action="store_true")
    ctl_p.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help="JSONL seed manifest (for new `control up`, defaults to data/part_b_pool/part_b_manifest_v2_disjoint396.jsonl)",
    )
    ctl_p.add_argument("--ablation-mode", choices=[m.value for m in AblationMode], default="full")
    ctl_p.add_argument("--difficulty-tier", choices=("easy", "medium", "hard", "structural_coverage"), default=None)
    ctl_p.add_argument("--precomputed-graphs-dir", default=None, help="Remote NFS path to reuse validated graph.json files")
    ctl_p.add_argument("--concurrency", type=int, default=4)
    ctl_p.add_argument("--target-se", type=int, default=None)
    ctl_p.add_argument("--target-paper", type=int, default=None)
    ctl_p.add_argument("--remote-workspace", default="/workspace/tg2e-runs")
    ctl_p.add_argument("--remote-cwd", default="/workspace/typedgraph2env")
    ctl_p.add_argument("--nfs-source", default=None)
    ctl_p.add_argument("--once", action="store_true")
    ctl_p.add_argument("--resume", action="store_true")
    ctl_p.add_argument("--sync-traces-interval", type=int, default=0)

    bct_p = sub.add_parser("build-control-template", help="Build credential-free E2B control template")
    bct_p.add_argument("--repo", type=Path, default=Path.cwd())
    bct_p.add_argument("--name", default="tg2e-control")
    bct_p.add_argument("--base-template", default=os.environ.get("TG2E_CONTROL_BASE_TEMPLATE", ""))
    bct_p.add_argument("--pool", choices=("pilot", "production"), default="production")
    bct_p.add_argument("--concurrency", type=int, default=10)
    bct_p.add_argument("--disk-mb", type=int, default=12288)

    btb_p = sub.add_parser("build-task-base", help="Build unified E2B task base image (tg2e-task-base-v1)")
    btb_p.add_argument("--name", default=None)
    btb_p.add_argument("--include-r", action="store_true", help="Include R + scientific R packages")
    btb_p.add_argument("--pool", choices=("pilot", "production"), default="production")
    btb_p.add_argument("--out", type=Path, default=None)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "check-compiler":
        fp = verify_compiler(args.fingerprint) if args.fingerprint else compute_compiler_fingerprint()
        print(json.dumps({"ok": True, "fingerprint": fp}, ensure_ascii=False, indent=2))
        return 0

    if args.command == "compile-graph":
        graph = DirectedLockKeyHypergraph.from_dict(_load_json(args.graph))
        if args.cut is None:
            rep = validate_graph(graph, seed_dir=args.seed_dir)
            out_obj = rep.to_dict()
            ok = rep.ok
        else:
            raw_cut = _load_json(args.cut)
            cut = BlueprintCut.from_dict(raw_cut["cut"] if isinstance(raw_cut.get("cut"), dict) else raw_cut)
            rep = validate_blueprint(graph, cut)
            if rep.ok:
                bp = emit_blueprint(graph, cut, rep, ablation_mode=args.ablation_mode)
                out_obj = {"report": rep.to_dict(), "blueprint": bp.to_dict()}
            else:
                out_obj = {"report": rep.to_dict()}
            ok = rep.ok
        text = json.dumps(out_obj, ensure_ascii=False, indent=2)
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text + "\n", encoding="utf-8")
        else:
            print(text)
        return 0 if ok else 1

    if args.command == "sample-cuts":
        graph = DirectedLockKeyHypergraph.from_dict(_load_json(args.graph))
        if args.selection_strategy == "structural_coverage" or args.difficulty_tier == "structural_coverage":
            cfg = SamplingConfig.for_structural_coverage(
                max_selected=args.max_selected,
                seed=args.seed,
            )
        elif args.difficulty_tier is not None:
            cfg = SamplingConfig.for_tier(
                args.difficulty_tier,
                max_selected=args.max_selected,
                random_selection=(args.random_selection or args.selection_strategy == "random"),
                seed=args.seed,
            )
        else:
            is_rand = bool(args.random_selection or args.selection_strategy == "random")
            cfg = SamplingConfig(
                max_selected=args.max_selected,
                start_cut_mode=args.start_cut_mode,
                target_cut_mode=args.target_cut_mode,
                selection_strategy="random" if is_rand else "composite_rank",
                random_selection=is_rand,
                seed=args.seed,
            )
        sampler = HypergraphCutSampler(graph)
        results = sampler.sample(cfg)
        text = json.dumps(
            {
                "count": len(results),
                "stats": sampler.last_stats.to_dict(),
                "cuts": [{"cut": c.to_dict(), "report": r.to_dict()} for c, r in results],
            },
            ensure_ascii=False,
            indent=2,
        )
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text + "\n", encoding="utf-8")
        else:
            print(text)
        return 0 if results else 1

    if args.command == "hackcheck":
        settings = load_settings(apply_env=(args.backend == "e2b"))
        bp = CompiledTaskBlueprint.from_dict(_load_json(args.blueprint)) if args.blueprint else None
        executor = (
            HarborE2BSandboxExecutor(settings)
            if args.backend == "e2b"
            else LocalSubprocessSandboxExecutor()
        )
        rep = asyncio.run(run_hackcheck(args.task_dir, bp, executor, basic_only=args.basic_only))
        print(json.dumps(rep.to_dict(), ensure_ascii=False, indent=2))
        return 0 if rep.ok else 1

    if args.command == "audit":
        bp = None
        bp_path = resolve_blueprint_path_for_task(args.task_dir, args.blueprint)
        if bp_path is not None:
            bp = CompiledTaskBlueprint.from_dict(_load_json(bp_path))
        res = audit_task_dir(args.task_dir, bp)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if args.command == "sync-nfs-seeds":
        settings = load_settings(apply_env=True)
        entries = load_manifest(args.manifest)
        sync_rep = asyncio.run(
            sync_seed_pool_to_e2b_nfs(
                entries,
                settings,
                nfs_source=args.nfs_source,
                nfs_server=args.nfs_server,
                out_manifest_path=args.out_manifest,
            )
        )
        print(json.dumps(sync_rep, ensure_ascii=False, indent=2))
        return 0

    if args.command == "curate-part-b":
        mg_cfg = MacroGraphConfig(
            base_affinity_threshold=args.base_affinity_threshold,
            size_threshold_step=args.size_threshold_step,
            max_bundle_records=args.max_bundle_records,
            disjoint_bundles=not args.allow_overlap,
            max_neighbor_reuse=args.max_neighbor_reuse,
        )
        report = curate_part_b_initial_pool(
            args.workspace_root,
            args.out_dir,
            pool_scope=args.pool_scope,
            target_se=args.target_se,
            target_paper=args.target_paper,
            config=mg_cfg,
            manifest_filename=args.manifest_name,
            macro_graph_filename=args.macro_graph_name,
            report_filename=args.report_name,
        )
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0

    if args.command == "build-macro-graph":
        mg_cfg = MacroGraphConfig(
            base_affinity_threshold=args.base_affinity_threshold,
            size_threshold_step=args.size_threshold_step,
            max_bundle_records=args.max_bundle_records,
            disjoint_bundles=not args.allow_overlap,
            max_neighbor_reuse=args.max_neighbor_reuse,
        )
        entries = load_manifest(args.manifest)
        macro_graph, bundled = build_and_sample_macro_bundles(entries, config=mg_cfg)
        args.out_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(args.out_dir / "macro_graph.json", macro_graph.to_dict())
        out_manifest = args.out_dir / "bundled_manifest.jsonl"
        out_manifest.write_text(
            "\n".join(json.dumps(item, ensure_ascii=False) for item in bundled) + ("\n" if bundled else ""),
            encoding="utf-8",
        )
        print(json.dumps({
            "out_manifest": str(out_manifest),
            "macro_graph_summary": macro_graph.summary(),
        }, ensure_ascii=False, indent=2))
        return 0

    if args.command == "report":
        summary = generate_report(args.run_dir)
        print(json.dumps({
            "run_dir": summary["run_dir"],
            "total_seeds": summary["total_seeds"],
            "passed": summary["passed"],
            "failed": summary["failed"],
            "yield_rate": summary["yield_rate"],
        }, ensure_ascii=False, indent=2))
        return 0

    if args.command == "observe":
        if args.run_dir is not None:
            run_dir = args.run_dir
            obs_root = run_dir / "observability"
            ctl_state = None
        elif args.workspace is not None and args.batch:
            run_dir = args.workspace / "batches" / args.batch
            obs_root = run_dir / "observability"
            ctl_state = args.workspace / "control" / f"{args.batch}.json"
        else:
            parser.error("observe requires either --run-dir or (--workspace and --batch)")
            return 2
        return serve_dashboard(
            obs_root,
            host=args.host,
            port=args.port,
            run_dir=run_dir,
            control_state_path=ctl_state,
        )

    if args.command == "sync-traces":
        settings = load_settings(apply_env=(args.mode != "local"))
        local_obs = args.workspace / "batches" / args.batch / "observability"
        ctl_state_path = args.workspace / "control" / f"{args.batch}.json"
        if args.mode == "local":
            remote_root = args.remote_root or str(local_obs)
            factory = LocalTraceReader
        elif args.mode == "control":
            state = _load_json(ctl_state_path)
            sid = str(state.get("sandbox_id") or "")
            if not sid:
                raise SystemExit("No active control sandbox_id in local control state")
            remote_root = args.remote_root or f"{state['remote_workspace']}/batches/{args.batch}/observability"
            pool = str(state.get("pool") or settings.e2b_pool)
            sbx_user = str(state.get("sandbox_user") or "user")
            factory = lambda: E2BControlTraceReader(sandbox_id=sid, pool=pool, sandbox_user=sbx_user)
        else:
            state = _load_json(ctl_state_path) if ctl_state_path.is_file() else {}
            remote_root = _resolve_nfs_trace_root(args.batch, state, args.remote_root)
            eff_nfs_source = (
                args.nfs_source
                or str(state.get("nfs_source") or "")
                or settings.nfs_source
                or DEFAULT_NFS_SOURCE
            ).strip()
            eff_nfs_server = (
                args.nfs_server
                or (eff_nfs_source.split(":", 1)[0] if ":" in eff_nfs_source else "")
                or settings.nfs_server
                or DEFAULT_NFS_SERVER
            ).strip()
            sbx_user = str(state.get("sandbox_user") or "user")
            factory = lambda: E2BNFSTraceReader(
                template=str(state.get("template") or settings.worker_template),
                pool=str(state.get("pool") or settings.e2b_pool),
                batch=args.batch,
                nfs_server=eff_nfs_server,
                nfs_source=eff_nfs_source,
                sandbox_user=sbx_user,
            )
        history = asyncio.run(run_trace_sync_loop(
            local_obs,
            remote_root,
            factory,
            run_id=args.run_id,
            interval_sec=args.interval,
            max_bytes=args.max_bytes,
            once=args.once,
        ))
        print(json.dumps({"cycles": history}, ensure_ascii=False, indent=2))
        return 0

    if args.command == "control":
        load_settings(apply_env=True)
        eff_manifest = _resolve_control_manifest(
            args.action,
            args.manifest,
            resume=args.resume,
            workspace=args.workspace,
            batch=args.batch,
        )
        ctl = BatchController(
            workspace=args.workspace,
            batch=args.batch,
            template=args.template,
            pool=args.pool,
            allow_production=args.allow_production,
            remote_workspace=args.remote_workspace,
            remote_cwd=args.remote_cwd,
            manifest_path=eff_manifest,
            ablation_mode=args.ablation_mode,
            difficulty_tier=args.difficulty_tier,
            precomputed_graphs_dir=args.precomputed_graphs_dir,
            concurrency=args.concurrency,
            target_se=args.target_se,
            target_paper=args.target_paper,
            nfs_source=args.nfs_source,
            once=args.once,
            resume=args.resume,
            sync_traces_interval_sec=args.sync_traces_interval,
        )
        if args.action == "up":
            return asyncio.run(ctl.up())
        if args.action == "status":
            print(json.dumps(asyncio.run(ctl.status()), ensure_ascii=False, indent=2))
            return 0
        print(json.dumps(asyncio.run(ctl.down()), ensure_ascii=False, indent=2))
        return 0

    if args.command == "build-control-template":
        load_settings(apply_env=True)
        info = build_control_template(
            repo_root=args.repo,
            name=args.name,
            base_template=args.base_template,
            pool=args.pool,
            concurrency=args.concurrency,
            disk_mb=args.disk_mb,
        )
        print(json.dumps({
            "template_id": getattr(info, "template_id", None),
            "alias": getattr(info, "alias", None),
            "build_id": getattr(info, "build_id", None),
        }, ensure_ascii=False, indent=2))
        return 0

    if args.command == "build-task-base":
        load_settings(apply_env=True)
        info = build_task_base_template(
            name=args.name or None,
            include_r=args.include_r,
            pool=args.pool,
            output_path=args.out,
        )
        print(json.dumps({
            "template_id": getattr(info, "template_id", None),
            "name": args.name or (DEFAULT_TASK_BASE_NAME if not args.include_r else "tg2e-task-base-r-v1"),
            "include_r": bool(args.include_r),
        }, ensure_ascii=False, indent=2))
        return 0

    overrides: dict[str, str] = {}
    if getattr(args, "pool", None):
        overrides["e2b_pool"] = str(args.pool).strip()
    if getattr(args, "nfs_source", None):
        overrides["nfs_source"] = str(args.nfs_source).strip()
    if getattr(args, "handoff_nfs_root", None):
        overrides["handoff_nfs_root"] = str(args.handoff_nfs_root).strip()
    settings = load_settings(apply_env=True, **overrides)
    agent_runner = E2BAgentRunner(settings)
    sandbox_executor = HarborE2BSandboxExecutor(settings)
    orchestrator = TypedGraphOrchestrator(
        settings,
        agent_runner=agent_runner,
        sandbox_executor=sandbox_executor,
        hackcheck_runner=agent_runner,
        ablation_mode=args.ablation_mode,
        difficulty_tier=getattr(args, "difficulty_tier", None),
        precomputed_graphs_dir=getattr(args, "precomputed_graphs_dir", None),
    )

    if args.command == "run":
        result = asyncio.run(
            orchestrator.run_seed(
                args.seed_dir,
                args.run_dir,
                seed_id=args.seed_id,
                pillar=args.pillar,
                resume=args.resume,
            )
        )
        generate_report(args.run_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
        return 0 if result.get("status") == "passed" else 1

    if args.command == "batch":
        entries = load_manifest(
            args.manifest,
            nfs_mount_root=(settings.handoff_nfs_root or None),
        )
        quotas = {}
        if args.target_se is not None:
            quotas["se"] = args.target_se
        if args.target_paper is not None:
            quotas["paper"] = args.target_paper
        summary = asyncio.run(
            BatchDriver(orchestrator).run(
                entries,
                args.run_dir,
                concurrency=args.concurrency,
                resume=args.resume,
                target_quotas=quotas or None,
            )
        )
        print(json.dumps({
            "run_dir": summary["run_dir"],
            "total_seeds": summary["total_seeds"],
            "passed": summary["passed"],
            "failed": summary["failed"],
            "reserve_unattempted": summary.get("reserve_unattempted", 0),
            "yield_rate": summary["yield_rate"],
        }, ensure_ascii=False, indent=2))
        return 0 if summary["failed"] == 0 or (quotas and all(summary["passed_by_pillar"].get(k, 0) >= v for k, v in quotas.items())) else 1

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
