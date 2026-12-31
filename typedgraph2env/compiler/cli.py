"""CLI for typedgraph2env v2 Directed Lock-Key Hypergraph compiler & static self-checkers."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .blueprint import CompiledTaskBlueprint, emit_blueprint
from .checker import validate_blueprint, validate_graph
from .freeze import compute_compiler_fingerprint
from .sampler import HypergraphCutSampler, SamplingConfig
from .schema import BlueprintCut, DirectedLockKeyHypergraph
from .verifier_templates import render_verifier_files


def _load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _extract_cut(raw: dict) -> BlueprintCut:
    if isinstance(raw.get("cut"), dict):
        return BlueprintCut.from_dict(raw["cut"])
    return BlueprintCut.from_dict(raw)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="typedgraph2env.compiler",
        description="v2 Directed Lock-Key Hypergraph Compiler & Static Self-Checker CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("fingerprint", help="Print SHA-256 compiler fingerprint")

    for cmd_name in ("validate-graph", "check-graph"):
        vg = sub.add_parser(cmd_name, help="Stage 1: validate graph.json against G1-G2")
        vg.add_argument("--graph", type=Path, required=True)
        vg.add_argument("--seed-dir", type=Path, default=None)

    vb = sub.add_parser("validate-blueprint", help="Stage 2: validate blueprint/cut JSON against B1-B4")
    vb.add_argument("--graph", type=Path, required=True)
    vb.add_argument("--blueprint", type=Path, required=True)

    sp = sub.add_parser("sample", help="Sample 3D-controlled BlueprintCuts passing B1-B4")
    sp.add_argument("--graph", type=Path, required=True)
    sp.add_argument("--min-depth", type=int, default=2)
    sp.add_argument("--max-selected", type=int, default=3)
    sp.add_argument("--start-cut-mode", choices=("upstream", "balanced", "prematerialized"), default="balanced")
    sp.add_argument("--target-cut-mode", choices=("full", "truncated_stage"), default="full")
    sp.add_argument("--expose-static-to-prompt", action="store_true")
    sp.add_argument("--difficulty-tier", choices=("easy", "medium", "hard", "structural_coverage"), default=None)
    sp.add_argument(
        "--selection-strategy",
        choices=("structural_coverage", "composite_rank", "random"),
        default=None,
    )
    sp.add_argument("--target-composite-min", type=float, default=None)
    sp.add_argument("--target-composite-max", type=float, default=None)
    sp.add_argument("--random-selection", action="store_true")
    sp.add_argument("--emit-blueprint", action="store_true")
    sp.add_argument("--seed", type=int, default=42)
    sp.add_argument("--out", type=Path, default=None)

    cp = sub.add_parser("compile", help="Validate cut (B1-B4) and emit CompiledTaskBlueprint JSON")
    cp.add_argument("--graph", type=Path, required=True)
    cp.add_argument("--cut", type=Path, required=True)
    cp.add_argument("--ablation-mode", default="full")
    cp.add_argument("--out", type=Path, default=None)

    rv = sub.add_parser("render-verifier", help="Render preset tests/test.sh and tests/test_outputs.py")
    rv.add_argument("--blueprint", type=Path, required=True)
    rv.add_argument("--out-dir", type=Path, required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "fingerprint":
        print(json.dumps(compute_compiler_fingerprint(), indent=2, sort_keys=True))
        return 0

    if args.command in ("validate-graph", "check-graph"):
        graph = DirectedLockKeyHypergraph.from_dict(_load_json(args.graph))
        rep = validate_graph(graph, seed_dir=args.seed_dir)
        print(json.dumps(rep.to_dict(), ensure_ascii=False, indent=2))
        return 0 if rep.ok else 1

    if args.command == "validate-blueprint":
        graph = DirectedLockKeyHypergraph.from_dict(_load_json(args.graph))
        cut = _extract_cut(_load_json(args.blueprint))
        rep = validate_blueprint(graph, cut)
        print(json.dumps(rep.to_dict(), ensure_ascii=False, indent=2))
        return 0 if rep.ok else 1

    if args.command == "sample":
        graph = DirectedLockKeyHypergraph.from_dict(_load_json(args.graph))
        if args.selection_strategy == "structural_coverage" or args.difficulty_tier == "structural_coverage":
            cfg = SamplingConfig.for_structural_coverage(
                min_depth=args.min_depth,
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
            comp_lo = args.target_composite_min if args.target_composite_min is not None else 0.30
            comp_hi = args.target_composite_max if args.target_composite_max is not None else 0.80
            is_rand = bool(args.random_selection or args.selection_strategy == "random")
            cfg = SamplingConfig(
                min_depth=args.min_depth,
                max_selected=args.max_selected,
                start_cut_mode=args.start_cut_mode,
                target_cut_mode=args.target_cut_mode,
                expose_static_to_prompt=args.expose_static_to_prompt,
                target_composite_range=(comp_lo, comp_hi),
                selection_strategy="random" if is_rand else "composite_rank",
                random_selection=is_rand,
                seed=args.seed,
            )
        sampler = HypergraphCutSampler(graph)
        results = sampler.sample(cfg)
        if args.emit_blueprint and len(results) == 1:
            bp = emit_blueprint(graph, results[0][0], results[0][1])
            text = json.dumps(bp.to_dict(), ensure_ascii=False, indent=2)
        else:
            payload: dict = {
                "count": len(results),
                "stats": sampler.last_stats.to_dict(),
                "cuts": [
                    {
                        "cut": c.to_dict(),
                        "report": r.to_dict(),
                        **({"blueprint": emit_blueprint(graph, c, r).to_dict()} if args.emit_blueprint else {}),
                    }
                    for c, r in results
                ],
            }
            text = json.dumps(payload, ensure_ascii=False, indent=2)
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text + "\n", encoding="utf-8")
        else:
            print(text)
        return 0 if results else 1

    if args.command == "compile":
        graph = DirectedLockKeyHypergraph.from_dict(_load_json(args.graph))
        cut = _extract_cut(_load_json(args.cut))
        rep = validate_blueprint(graph, cut)
        if not rep.ok:
            print(json.dumps(rep.to_dict(), ensure_ascii=False, indent=2))
            return 1
        bp = emit_blueprint(graph, cut, rep, ablation_mode=args.ablation_mode)
        text = json.dumps(bp.to_dict(), ensure_ascii=False, indent=2)
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text + "\n", encoding="utf-8")
        else:
            print(text)
        return 0

    if args.command == "render-verifier":
        bp = CompiledTaskBlueprint.from_dict(_load_json(args.blueprint))
        test_sh, test_py = render_verifier_files(bp)
        out_dir = args.out_dir
        out_dir.mkdir(parents=True, exist_ok=True)
        sh_path = out_dir / "test.sh"
        py_path = out_dir / "test_outputs.py"
        sh_path.write_text(test_sh, encoding="utf-8")
        sh_path.chmod(0o755)
        py_path.write_text(test_py, encoding="utf-8")
        print(json.dumps({"ok": True, "test_sh": str(sh_path), "test_outputs_py": str(py_path)}, indent=2))
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
