"""End-to-end mock tests for Phase 3: 4-step pipeline, all 5 ablations, batch driver, seed loader, and auditor."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from typedgraph2env.__main__ import main as cli_main
from typedgraph2env.compiler import (
    BlueprintCut,
    CapabilityHyperedge,
    CarrierSpan,
    DirectedLockKeyHypergraph,
    EntityNode,
    OutputContract,
    ProvenanceAnchor,
    ReadonlyInputSpec,
    TestCondition,
    VerifierSpec,
)
from typedgraph2env.pipeline import (
    AblationMode,
    BatchDriver,
    MacroGraphConfig,
    TypedGraphOrchestrator,
    audit_task_dir,
    build_and_sample_macro_bundles,
    check_decontamination,
    compute_ngrams,
    load_manifest,
    load_seed,
    resolve_blueprint_path_for_task,
)
from typedgraph2env.runtime import (
    TERMINAL_BENCH_CANARY_GUID,
    LocalMockAgentRunner,
    LocalSubprocessSandboxExecutor,
    TypedGraphSettings,
)


def _create_fake_se_seed(seed_dir: Path, qid: str = "4242") -> Path:
    seed_dir.mkdir(parents=True, exist_ok=True)
    (seed_dir / "main.json").write_text(json.dumps({
        "source": "serverfault.com",
        "question_id": int(qid),
        "title": "Fix nginx upstream connection refused after upgrade",
        "link": f"https://serverfault.com/questions/{qid}",
        "license": "CC BY-SA 4.0",
        "question_body_text": "Upstream returns 502 on port 8080.",
        "accepted_answer": {"body_text": "Align worker port to 18080 and restart nginx."},
    }), encoding="utf-8")
    return seed_dir


_RAW_CSV_TEXT = "id,val,scale\n1,8842,10000\n"
_RAW_CSV_SHA256 = hashlib.sha256(_RAW_CSV_TEXT.encode("utf-8")).hexdigest()


def _create_fake_paper_seed(seed_dir: Path, paper_id: str = "doi_10.1000_test") -> Path:
    (seed_dir / "data").mkdir(parents=True, exist_ok=True)
    (seed_dir / "code").mkdir(parents=True, exist_ok=True)
    (seed_dir / "metadata.json").write_text(json.dumps({
        "doi": "10.1000/test",
        "title": "Synthetic Benchmark Paper",
        "venue": "Nature Test",
    }), encoding="utf-8")
    (seed_dir / "markdown.md").write_text("Table 2 reports F1 = 0.8842 with lambda = 0.05.\n", encoding="utf-8")
    (seed_dir / "data" / "raw.csv").write_text(_RAW_CSV_TEXT, encoding="utf-8")
    (seed_dir / "code" / "run.py").write_text("print('run')\n", encoding="utf-8")
    return seed_dir


def _make_valid_graph(seed_id: str, pillar: str) -> dict:
    metric_spec = VerifierSpec(
        kind="metric_threshold",
        target_id="k_out",
        params={
            "path": "/app/out/metrics.json",
            "format": "json",
            "checks": [{"field": "f1_score", "expected": 0.8842, "op": "allclose", "atol": 1e-3, "rtol": 0.0}],
        },
        description="Final metric",
    )
    g = DirectedLockKeyHypergraph(
        graph_id=f"g_{seed_id}",
        seed_id=seed_id,
        pillar=pillar,
        nodes=(
            EntityNode(
                id="k_lam",
                node_kind="knowledge_static",
                title="Lambda",
                description="lam=0.05",
                redactable=False,
            ),
            EntityNode(
                id="k_raw",
                node_kind="knowledge_static",
                title="Raw dataset",
                description="raw.csv",
                carrier=CarrierSpan(path="/app/data/raw.csv", span_kind="file"),
                redactable=False,
            ),
            EntityNode(
                id="s_mid",
                node_kind="state",
                title="Prepared input",
                description="prepared.csv",
                state_version="cleaned_data",
                test_condition=TestCondition("exit_code", "test -s /app/prepared.csv", 0, "/app/prepared.csv"),
                excludable=True,
                cleanup_paths=("/app/prepared.csv",),
            ),
            EntityNode(
                id="k_out",
                node_kind="knowledge_derived",
                title="Final metric",
                description="f1_score",
                value_type="numeric",
                expected_value=0.8842,
                value_literals=("0.8842",),
                tolerance={"atol": 1e-3},
                output_contract=OutputContract(
                    "/app/out/metrics.json", "json", ("f1_score",), tolerance={"atol": 1e-3}
                ),
                verifier_spec=metric_spec,
            ),
        ),
        hyperedges=(
            CapabilityHyperedge(
                id="e_prep",
                title="Prepare data",
                description="create prepared.csv",
                tail=("k_raw",),
                head=("s_mid",),
                cost=1,
                reference_commands=("cp /app/data/raw.csv /app/prepared.csv",),
            ),
            CapabilityHyperedge(
                id="e_eval",
                title="Evaluate metric",
                description="compute f1_score",
                tail=("s_mid", "k_lam"),
                head=("k_out",),
                cost=1,
                reference_commands=("python3 eval.py",),
            ),
        ),
        v_raw=("k_lam", "k_raw", "s_mid"),
        readonly_inputs=(ReadonlyInputSpec("/app/data/raw.csv", _RAW_CSV_SHA256),),
    )
    return g.to_dict()


def _write_task_from_mock(
    task_dir: Path,
    *,
    leave_cache: bool = False,
    no_graph: bool = False,
) -> None:
    (task_dir / "environment" / "data").mkdir(parents=True, exist_ok=True)
    (task_dir / "solution").mkdir(parents=True, exist_ok=True)
    (task_dir / "tests").mkdir(parents=True, exist_ok=True)

    (task_dir / "task.toml").write_text(
        'schema_version = "1.4"\n[task]\nname = "typedgraph2env/e2e-task"\n[verifier]\ntimeout_sec = 60\n[agent]\ntimeout_sec = 60\nuser = "agent"\n[environment]\ncpus = 1\nnetwork_mode = "no-network"\n',
        encoding="utf-8",
    )
    (task_dir / "instruction.md").write_text(
        "Use lam=0.05 to produce /app/out/metrics.json containing numeric field f1_score (atol=1e-3).\n",
        encoding="utf-8",
    )
    (task_dir / "environment" / "Dockerfile").write_text("FROM tg2e-task-base-v1\nWORKDIR /app\n", encoding="utf-8")
    (task_dir / "environment" / "data" / "raw.csv").write_text(_RAW_CSV_TEXT, encoding="utf-8")

    if leave_cache:
        (task_dir / "environment" / "prepared.csv").write_text(_RAW_CSV_TEXT, encoding="utf-8")

    if no_graph:
        solve_text = (
            "#!/usr/bin/env bash\nset -euo pipefail\n"
            'APP="${TG2E_APP_DIR:-/app}"\n'
            'mkdir -p "$APP/out"\n'
            'python3 -c "import csv, json; r=next(csv.DictReader(open(\'$APP/data/raw.csv\'))); json.dump({\'f1_score\': float(r[\'val\'])/float(r[\'scale\']), \'k\': 1}, open(\'$APP/out/metrics.json\', \'w\'))"\n'
        )
    else:
        solve_text = (
            "#!/usr/bin/env bash\nset -euo pipefail\n"
            'APP="${TG2E_APP_DIR:-/app}"\n'
            "# [LOCK:e_prep] (STATE-FORGING) Prepare data\n"
            'cp "$APP/data/raw.csv" "$APP/prepared.csv"\n'
            "# [/LOCK:e_prep]\n"
            "# [LOCK:e_eval] (CAPABILITY) Evaluate metric\n"
            'test -s "$APP/prepared.csv"\n'
            'mkdir -p "$APP/out"\n'
            'python3 -c "import csv, json; r=next(csv.DictReader(open(\'$APP/prepared.csv\'))); json.dump({\'f1_score\': float(r[\'val\'])/float(r[\'scale\']), \'k\': 1}, open(\'$APP/out/metrics.json\', \'w\'))"\n'
            "# [/LOCK:e_eval]\n"
        )
    sp = task_dir / "solution" / "solve.sh"
    sp.write_text(solve_text, encoding="utf-8")
    sp.chmod(0o755)
    test_sh = (
        "#!/usr/bin/env bash\n"
        "set -u\n"
        "mkdir -p /logs/verifier\n"
        "if [ -x /opt/verifier-venv/bin/pytest ]; then\n"
        "  /opt/verifier-venv/bin/pytest -rA /tests/test_outputs.py\n"
        "else\n"
        "  python3 /tests/test_outputs.py\n"
        "fi\n"
        "rc=$?\n"
        'if [ "$rc" -eq 0 ]; then\n'
        '  echo "1" > /logs/verifier/reward.txt\n'
        "else\n"
        '  echo "0" > /logs/verifier/reward.txt\n'
        "fi\n"
        'exit "$rc"\n'
    )
    tsh = task_dir / "tests" / "test.sh"
    tsh.write_text(test_sh, encoding="utf-8")
    tsh.chmod(0o755)
    (task_dir / "tests" / "test_outputs.py").write_text(
        f"""from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import numpy as np

APP = Path(os.environ.get("TG2E_APP_DIR", "/app"))
EXPECTED_RAW_SHA256 = {_RAW_CSV_SHA256!r}


def test_readonly_inputs_sha256() -> None:
    raw = APP / "data" / "raw.csv"
    assert raw.is_file(), f"Missing read-only input: {{raw}}"
    actual = hashlib.sha256(raw.read_bytes()).hexdigest()
    assert actual == EXPECTED_RAW_SHA256, f"Read-only input modified: {{actual}}"


def test_metrics_contract_output() -> None:
    out_path = APP / "out" / "metrics.json"
    contract_path = "/app/out/metrics.json"
    assert out_path.is_file(), f"Missing output for {{contract_path}}: {{out_path}}"
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert "f1_score" in payload, "Missing required field f1_score"
    val = float(payload["f1_score"])
    assert bool(np.allclose(val, 0.8842, atol=1e-3, rtol=0.0)), f"f1_score={{val}}"
    check = subprocess.run(
        [sys.executable, "-c", "import json, sys; d=json.load(open(sys.argv[1])); assert 'f1_score' in d", str(out_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert check.returncode == 0, check.stderr


if __name__ == "__main__":
    reward_file = Path(os.environ.get("TG2E_REWARD_FILE", "/logs/verifier/reward.txt"))
    reward_file.parent.mkdir(parents=True, exist_ok=True)
    ok = False
    try:
        test_readonly_inputs_sha256()
        test_metrics_contract_output()
        ok = True
    except Exception:
        ok = False
    reward_file.write_text("1\\n" if ok else "0\\n", encoding="utf-8")
    sys.exit(0 if ok else 1)
""",
        encoding="utf-8",
    )


class TestPipelineE2E(unittest.TestCase):
    def test_real_workspace_seeds_load_if_present(self) -> None:
        se_dir = Path("data/se_seeds/askubuntu.com/1019096")
        if se_dir.is_dir():
            se = load_seed(se_dir)
            self.assertEqual(se.pillar, "se")
            self.assertEqual(se.skipped_reason, "")
            self.assertIn("CC BY-SA 4.0", str(se.attribution.get("license", "")))
        paper_dir = Path("data/paper_seeds/papers/doi_10.1038_nmeth.2714")
        if paper_dir.is_dir():
            pp = load_seed(paper_dir)
            self.assertEqual(pp.pillar, "paper")
            self.assertEqual(pp.skipped_reason, "")
            self.assertTrue(len(pp.files) >= 1)

    def test_full_pipeline_with_step1_repair_and_step4_state_skip_rework(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_dir = _create_fake_paper_seed(root / "seed_p1")
            build_rework_seen = {"count": 0}

            def mock_handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                if role == "graph_construction":
                    if attempt == 0:
                        # Broken graph (missing fields) to exercise Step 1 same-session repair.
                        (out / "graph.json").write_text("{}", encoding="utf-8")
                    else:
                        (out / "graph.json").write_text(
                            json.dumps(_make_valid_graph("p1", "paper")), encoding="utf-8"
                        )
                    return {"prompt_tokens": 500, "completion_tokens": 200, "cost_usd": 0.01}
                if role == "env_instantiation":
                    import shutil

                    if (out / "task").exists():
                        shutil.rmtree(out / "task")
                    break_oracle = (build_rework_seen["count"] == 0)
                    build_rework_seen["count"] += 1
                    _write_task_from_mock(out / "task", leave_cache=False)
                    if break_oracle:
                        solve_path = out / "task" / "solution" / "solve.sh"
                        solve_path.write_text(
                            solve_path.read_text(encoding="utf-8").replace(
                                "float(r['val'])/float(r['scale'])", "0.1234"
                            ),
                            encoding="utf-8",
                        )
                    return {"prompt_tokens": 800, "completion_tokens": 300, "cost_usd": 0.02}
                return {}

            settings = TypedGraphSettings(workspace_root=root)
            orch = TypedGraphOrchestrator(
                settings,
                agent_runner=LocalMockAgentRunner(mock_handler),
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                ablation_mode=AblationMode.FULL,
            )
            res = asyncio.run(orch.run_seed(seed_dir, root / "run", seed_id="p1", pillar="paper"))
            self.assertEqual(res["status"], "passed", res)
            self.assertEqual(res["rework_rounds"], 1)  # Round 0 caught cached prepared.csv, Round 1 fixed it!
            self.assertFalse((root / "run" / "deliverables" / "p1" / "blueprint.json").exists())
            expected_bp = root / "run" / "deliverables_meta" / "p1" / "blueprint.json"
            self.assertTrue(expected_bp.is_file())
            self.assertEqual(res["blueprint_path"], str(expected_bp))
            self.assertTrue((root / "run" / "state" / "p1.publication.json").is_file())
            # Verify Step 1 staged read-only compiler & Step 3 Round 1 staged previous_task.
            staged_comp = root / "run" / "work" / "p1" / "step1_graph" / "request" / "inbox" / "compiler"
            self.assertTrue((staged_comp / "typedgraph2env" / "compiler" / "cli.py").is_file())
            prev_task = root / "run" / "work" / "p1" / "step3_build_r1" / "request" / "inbox" / "previous_task"
            self.assertTrue((prev_task / "task.toml").is_file())
            self.assertTrue((prev_task / "solution" / "solve.sh").is_file())

    def test_in_sandbox_compiler_cli_provenance_check_and_hackcheck_rework_closure(self) -> None:
        # Also verify zero ablation/no-graph spoilers exist in any SKILL.md file.
        skills_root = Path(__file__).resolve().parents[2] / "typedgraph2env" / "skills"
        for skill_md in skills_root.glob("*/SKILL.md"):
            lowered = skill_md.read_text(encoding="utf-8").lower()
            self.assertNotIn("no-graph", lowered, f"Spoiler found in {skill_md}")
            self.assertNotIn("ablation", lowered, f"Spoiler found in {skill_md}")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_dir = _create_fake_paper_seed(root / "seed_cli")
            observations: dict = {"hc_round": 0}

            def mock_handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                self.assertFalse((req / "CLAUDE.md").exists(), "CLAUDE.md must not be generated")
                self.assertNotIn("ablation", prompt.lower())
                self.assertNotIn("no-graph", prompt.lower())
                if role == "graph_construction":
                    g_dict = _make_valid_graph("p_cli", "paper")
                    if attempt == 0:
                        g_dict["nodes"][0]["provenance"] = [
                            {"source_file": "missing_ghost_file.md", "span_or_key": "L1", "quote": "", "sha256": ""}
                        ]
                        (out / "graph.json").write_text(json.dumps(g_dict), encoding="utf-8")
                    else:
                        g_dict["nodes"][0]["provenance"] = [
                            {"source_file": "markdown.md", "span_or_key": "Table 2", "quote": "0.05", "sha256": ""}
                        ]
                        (out / "graph.json").write_text(json.dumps(g_dict), encoding="utf-8")
                        sub_env = {**os.environ, "PYTHONPATH": str(req / "inbox" / "compiler")}
                        c1 = subprocess.run(
                            [
                                sys.executable, "-m", "typedgraph2env.compiler", "validate-graph",
                                "--graph", str(out / "graph.json"),
                                "--seed-dir", str(req / "inbox" / "seed"),
                            ],
                            env=sub_env,
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        c2 = subprocess.run(
                            [
                                sys.executable, "-m", "typedgraph2env.compiler", "sample",
                                "--graph", str(out / "graph.json"),
                                "--max-selected", "1",
                            ],
                            env=sub_env,
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        observations["check_graph_rc"] = c1.returncode
                        observations["sample_rc"] = c2.returncode
                    return {"prompt_tokens": 300, "completion_tokens": 120, "cost_usd": 0.01}
                if role == "env_instantiation":
                    bp_in = json.loads((req / "inbox" / "blueprint.json").read_text(encoding="utf-8"))
                    self.assertNotIn("ablation_mode", bp_in)
                    _write_task_from_mock(out / "task")
                    return {"prompt_tokens": 500, "completion_tokens": 200, "cost_usd": 0.02}
                if role == "hackcheck":
                    observations["hc_round"] += 1
                    observations["hc_blind_pkg"] = (
                        (req / "inbox" / "task" / "instruction.md").is_file()
                        and not (req / "inbox" / "task" / "solution" / "solve.sh").exists()
                        and (req / "inbox" / "task" / "tests" / "test_outputs.py").is_file()
                    )
                    pkg_sha = json.loads((req / "inbox" / "probe-report.json").read_text(encoding="utf-8"))["package_sha256"]
                    if observations["hc_round"] == 1:
                        (out / "hack-audit.json").write_text(
                            json.dumps({
                                "verdict": "fail",
                                "package_sha256": pkg_sha,
                                "label": "INSTR-AMBIGUOUS",
                                "confidence": 0.85,
                                "verifier_validates_how": "recomputes",
                                "secondary_labels": [],
                                "adversarial_scripts": [],
                                "findings": [{
                                    "id": "missing_seed_note",
                                    "owner": "instruction",
                                    "issue": "Clarify rounding convention.",
                                    "evidence": "instruction.md:1",
                                    "action": "State tolerance explicitly.",
                                }],
                                "unverified": [],
                                "resolved_findings": [],
                            }),
                            encoding="utf-8",
                        )
                    else:
                        observations["hc_got_feedback"] = (req / "inbox" / "audit-feedback.json").is_file()
                        (out / "hack-audit.json").write_text(
                            json.dumps({
                                "verdict": "pass",
                                "package_sha256": pkg_sha,
                                "label": "CLEAN",
                                "confidence": 0.95,
                                "verifier_validates_how": "recomputes",
                                "secondary_labels": [],
                                "adversarial_scripts": [],
                                "findings": [],
                                "unverified": [],
                                "resolved_findings": [{
                                    "id": "missing_seed_note",
                                    "evidence": "instruction.md specifies atol=1e-3",
                                }],
                            }),
                            encoding="utf-8",
                        )
                    return {"prompt_tokens": 180, "completion_tokens": 70, "cost_usd": 0.005}
                return {}

            settings = TypedGraphSettings(workspace_root=root)
            runner = LocalMockAgentRunner(mock_handler)
            orch = TypedGraphOrchestrator(
                settings,
                agent_runner=runner,
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                hackcheck_runner=runner,
                ablation_mode=AblationMode.FULL,
            )
            res = asyncio.run(orch.run_seed(seed_dir, root / "run_cli", seed_id="p_cli", pillar="paper"))
            self.assertEqual(res["status"], "passed", res)
            self.assertEqual(res["rework_rounds"], 1)
            self.assertEqual(observations.get("check_graph_rc"), 0)
            self.assertEqual(observations.get("sample_rc"), 0)
            self.assertTrue(observations.get("hc_blind_pkg"))
            self.assertTrue(observations.get("hc_got_feedback"))
            # Total tokens = 2*(300+120) [step1] + 2*(500+200) [step3 r0+r1] + 2*(180+70) [hackcheck r0+r1] = 2740.
            self.assertEqual(res["tokens_used"], 2740)

    def test_exhausted_rework_discards_and_retains_tokens(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_dir = _create_fake_se_seed(root / "seed_bad")

            def mock_handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                if role == "graph_construction":
                    (out / "graph.json").write_text(json.dumps(_make_valid_graph("se_bad", "se")), encoding="utf-8")
                elif role == "env_instantiation":
                    # Pass Tier 2 static checks cleanly, but break oracle runtime so Step 4 Tier 1 fails every rework round!
                    _write_task_from_mock(out / "task", leave_cache=False)
                    solve_path = out / "task" / "solution" / "solve.sh"
                    solve_path.write_text(
                        solve_path.read_text(encoding="utf-8").replace(
                            "float(r['val'])/float(r['scale'])", "0.1234"
                        ),
                        encoding="utf-8",
                    )
                return {"prompt_tokens": 400, "completion_tokens": 100, "cost_usd": 0.01}

            settings = TypedGraphSettings(workspace_root=root)
            orch = TypedGraphOrchestrator(
                settings,
                agent_runner=LocalMockAgentRunner(mock_handler),
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                ablation_mode=AblationMode.FULL,
            )
            res = asyncio.run(orch.run_seed(seed_dir, root / "run_bad", seed_id="se_bad", pillar="se"))
            self.assertEqual(res["status"], "failed")
            self.assertIn("hackcheck_exhausted_rework", res["failure_reason"])
            self.assertGreater(res["tokens_used"], 0)
            # Ledger must retain 100% of tokens spent on discarded task.
            ledger = json.loads((root / "run_bad" / "cost_ledger.json").read_text(encoding="utf-8"))
            self.assertEqual(ledger["totals"]["prompt_tokens"] + ledger["totals"]["completion_tokens"], res["tokens_used"])

    def test_all_ablation_modes_and_batch_resume_and_audit(self) -> None:
        self.assertIs(AblationMode("no-4d-diff"), AblationMode.NO_3D_DIFF)
        for mode in (
            AblationMode.FULL,
            AblationMode.NO_GRAPH,
            AblationMode.NO_3D_DIFF,
            AblationMode.NO_HACKCHECK,
        ):
            with self.subTest(mode=mode.value):
                with tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    se_dir = _create_fake_se_seed(root / "se1")
                    pp_dir = _create_fake_paper_seed(root / "pp1")

                    def handler(role: str, req: Path, out: Path, prompt: str, attempt: int, _mode=mode) -> dict:
                        if role == "graph_construction":
                            sid = "se1" if "se1" in prompt else "pp1"
                            pil = "se" if sid == "se1" else "paper"
                            (out / "graph.json").write_text(
                                json.dumps(_make_valid_graph(sid, pil)),
                                encoding="utf-8",
                            )
                        elif role in {"env_instantiation", "direct_construction"}:
                            if role == "env_instantiation":
                                static_checks_path = (
                                    req / "inbox" / "compiler" / "typedgraph2env" / "hackcheck" / "static_checks.py"
                                )
                                if _mode == AblationMode.NO_HACKCHECK:
                                    self.assertFalse(static_checks_path.exists())
                                    self.assertNotIn("typedgraph2env.hackcheck.static_checks", prompt)
                                else:
                                    self.assertTrue(static_checks_path.exists())
                                    self.assertIn("typedgraph2env.hackcheck.static_checks", prompt)
                            _write_task_from_mock(
                                out / "task",
                                leave_cache=(_mode == AblationMode.NO_HACKCHECK),
                                no_graph=(_mode == AblationMode.NO_GRAPH),
                            )
                        return {"prompt_tokens": 300, "completion_tokens": 100, "cost_usd": 0.005}

                    settings = TypedGraphSettings(workspace_root=root)
                    runner = LocalMockAgentRunner(handler)
                    orch = TypedGraphOrchestrator(
                        settings,
                        agent_runner=runner,
                        sandbox_executor=LocalSubprocessSandboxExecutor(),
                        ablation_mode=mode,
                    )
                    entries = [
                        {"seed_id": "se1", "pillar": "se", "seed_dir": str(se_dir)},
                        {"seed_id": "pp1", "pillar": "paper", "seed_dir": str(pp_dir)},
                    ]
                    run_dir = root / f"batch_{mode.value}"
                    summary = asyncio.run(BatchDriver(orch).run(entries, run_dir, concurrency=2))
                    self.assertEqual(summary["passed"], 2, f"{mode.value} failed: {summary}")
                    self.assertEqual(summary["failed"], 0)
                    self.assertEqual(summary["yield_rate"], 1.0)
                    self.assertTrue((run_dir / "summary.md").is_file())
                    if mode != AblationMode.NO_GRAPH:
                        st_stats = summary.get("static_check_stats") or {}
                        self.assertGreaterEqual(st_stats.get("candidates_evaluated", 0), 2)
                        self.assertGreaterEqual(st_stats.get("passed", 0), 2)

                    # Resume must skip both completed seeds without invoking agent again.
                    prev_calls = len(runner.calls)
                    summary2 = asyncio.run(BatchDriver(orch).run(entries, run_dir, concurrency=2, resume=True))
                    self.assertEqual(summary2["passed"], 2)
                    self.assertEqual(len(runner.calls), prev_calls)

                    if mode == AblationMode.FULL:
                        from typedgraph2env.compiler.blueprint import CompiledTaskBlueprint

                        td = run_dir / "deliverables" / "pp1"
                        self.assertFalse((td / "blueprint.json").exists())
                        bp_path = resolve_blueprint_path_for_task(td)
                        self.assertEqual(bp_path, (run_dir / "deliverables_meta" / "pp1" / "blueprint.json").resolve())
                        bp_obj = CompiledTaskBlueprint.from_dict(json.loads(bp_path.read_text(encoding="utf-8")))
                        audit_rep = audit_task_dir(td, bp_obj)
                        self.assertTrue(audit_rep["ok"], audit_rep)
                        self.assertIsNotNone(audit_rep["blueprint_id"])
                        self.assertIsNotNone(audit_rep["i4_difficulty"])
                        self.assertEqual(cli_main(["audit", "--task-dir", str(td)]), 0)
                        self.assertEqual(cli_main(["report", "--run-dir", str(run_dir)]), 0)
                        self.assertEqual(cli_main(["check-compiler"]), 0)

                        # Verify work fallback and legacy in-package fallback.
                        with tempfile.TemporaryDirectory() as fb_tmp:
                            fb_root = Path(fb_tmp) / "run"
                            fb_td = fb_root / "deliverables" / "s1"
                            fb_td.mkdir(parents=True)
                            self.assertIsNone(resolve_blueprint_path_for_task(fb_td))
                            legacy_bp = fb_td / "blueprint.json"
                            legacy_bp.write_text("{}", encoding="utf-8")
                            self.assertEqual(resolve_blueprint_path_for_task(fb_td), legacy_bp)
                            work_bp = fb_root / "work" / "s1" / "step2_compile" / "blueprint.json"
                            work_bp.parent.mkdir(parents=True)
                            work_bp.write_text("{}", encoding="utf-8")
                            self.assertEqual(resolve_blueprint_path_for_task(fb_td), work_bp.resolve())
                            sidecar_bp = fb_root / "deliverables_meta" / "s1" / "blueprint.json"
                            sidecar_bp.parent.mkdir(parents=True)
                            sidecar_bp.write_text("{}", encoding="utf-8")
                            self.assertEqual(resolve_blueprint_path_for_task(fb_td), sidecar_bp.resolve())

    def test_decontamination_checker(self) -> None:
        ref_text = "this is a long benchmark prompt sentence that should be detected by thirteen gram overlap matching"
        ref_ng = compute_ngrams(ref_text, n=13)
        res = check_decontamination(
            {
                "t1": ref_text + f" doi:10.9999/bad {TERMINAL_BENCH_CANARY_GUID}",
                "t2": "completely fresh benign task description",
            },
            reference_ngrams_13=ref_ng,
            blacklisted_dois={"10.9999/bad"},
        )
        self.assertFalse(res["ok"])
        self.assertIn("t1", res["ngram_hits"])
        self.assertIn("t1", res["doi_hits"])
        self.assertIn("t1", res["canary_hits"])

    def test_unified_two_level_macro_graph_adaptive_bundling_and_nograph_stripping(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 3 compatible short SE posts sharing nginx / openssl / reverse-proxy stack
            se_specs = [
                ("1001", "Fix nginx TLS upstream 502 error", ["nginx", "openssl", "tls"], "Configure /etc/nginx/nginx.conf proxy_pass and openssl x509 cert."),
                ("1002", "Reload nginx daemon after SSL pem renewal", ["nginx", "ssl"], "Verify /etc/nginx/conf.d/tls.conf cert permission chmod 600 and reload daemon."),
                ("1003", "Nginx worker connection refused on port 18080", ["nginx", "openssl", "tls", "proxy"], "Check lsof port 18080 upstream worker and /etc/nginx/conf.d/tls.conf openssl cert."),
            ]
            entries: list[dict] = []
            for qid, title, tags, body in se_specs:
                sdir = root / f"se_{qid}"
                sdir.mkdir(parents=True, exist_ok=True)
                (sdir / "main.json").write_text(json.dumps({
                    "source": "serverfault.com",
                    "question_id": int(qid),
                    "title": title,
                    "tags": tags,
                    "link": f"https://serverfault.com/questions/{qid}",
                    "license": "CC BY-SA 4.0",
                    "question_body_text": body,
                    "accepted_answer": {"body_text": body},
                }), encoding="utf-8")
                entries.append({
                    "seed_id": f"serverfault.com--{qid}",
                    "pillar": "se",
                    "source": "serverfault.com",
                    "seed_dir": str(sdir),
                })

            # 2 compact math-physics papers sharing python regression + csv, 1 oversized math-physics paper, 1 earth paper
            for pid, stratum, extra_kb in [
                ("doi_10.1000_mp1", "数理", 4),
                ("doi_10.1000_mp2", "math-physics", 4),
                ("doi_10.1000_mp_big", "math-physics", 120),
                ("doi_10.1000_earth1", "earth", 4),
            ]:
                pdir = _create_fake_paper_seed(root / pid, paper_id=pid)
                (pdir / "metadata.json").write_text(json.dumps({
                    "doi": pid.replace("doi_", "").replace("_", "/"),
                    "title": f"Paper {pid}",
                    "selection": {"level1": stratum, "tier": "tier1_code_data"},
                }), encoding="utf-8")
                filler = ("OLS regression p-value confidence interval numpy scipy pandas csv.\n" * 30)[: extra_kb * 1024]
                if extra_kb > 50:
                    filler = ("OLS regression p-value numpy scipy pandas csv.\n" * 3000)[: extra_kb * 1024]
                (pdir / "markdown.md").write_text(filler, encoding="utf-8")
                entries.append({
                    "seed_id": pid,
                    "pillar": "paper",
                    "source": "paper_seeds",
                    "seed_dir": str(pdir),
                    "raw": {"stratum": stratum},
                })

            cfg = MacroGraphConfig(max_bundle_text_bytes=115 * 1024)
            mgraph, bundled = build_and_sample_macro_bundles(entries, config=cfg)
            by_id = {e["seed_id"]: e for e in bundled}
            self.assertGreaterEqual(mgraph.summary()["num_edges"], 4)
            # Default strict disjoint partitioning: every input seed appears in exactly one bundle (0 overlap).
            all_member_ids = [m["seed_id"] for e in bundled for m in e["member_seeds"]]
            self.assertEqual(len(all_member_ids), len(entries))
            self.assertEqual(set(all_member_ids), {e["seed_id"] for e in entries})
            # Short SE posts naturally form a single size-3 disjoint bundle.
            self.assertEqual(by_id["serverfault.com--1001"]["bundle_size"], 3)
            # Compact same-discipline (Chinese "数理" == English "math-physics") papers pair to size 2.
            self.assertEqual(by_id["doi_10.1000_mp1"]["bundle_size"], 2)
            # Oversized paper and single earth paper naturally converge to size 1!
            self.assertEqual(by_id["doi_10.1000_mp_big"]["bundle_size"], 1)
            self.assertEqual(by_id["doi_10.1000_earth1"]["bundle_size"], 1)

            # Verify FULL mode stages coupled files & bundle_graph.json (and passes check_raw_graph provenance on coupled files),
            # whereas NO_GRAPH mode strips all Level-1 coupled files and bundle_graph.json.
            staged_observations: dict[str, dict] = {}
            subset = [by_id["serverfault.com--1001"], by_id["doi_10.1000_mp1"]]

            for mode in (AblationMode.FULL, AblationMode.NO_GRAPH):
                def handler(role: str, req: Path, out: Path, prompt: str, attempt: int, _m=mode) -> dict:
                    inbox_seed = req / "inbox" / "seed"
                    coupled_se = sorted(p.name for p in inbox_seed.glob("coupled_post_*.json"))
                    coupled_pp = sorted(p.relative_to(inbox_seed).as_posix() for p in (inbox_seed / "coupled_papers").rglob("markdown.md")) if (inbox_seed / "coupled_papers").is_dir() else []
                    has_bg = (inbox_seed / "bundle_graph.json").is_file()
                    key = f"{_m.value}:{role}:{'se' if (inbox_seed / 'main.json').is_file() else 'paper'}"
                    staged_observations[key] = {
                        "coupled_se": coupled_se,
                        "coupled_pp": coupled_pp,
                        "has_bg": has_bg,
                    }
                    if role == "graph_construction":
                        is_se = (inbox_seed / "main.json").is_file()
                        sid = "serverfault.com--1001" if is_se else "doi_10.1000_mp1"
                        g_dict = _make_valid_graph(sid, "se" if is_se else "paper")
                        # Cite the Level-1 coupled neighbor file directly in provenance!
                        prov_file = coupled_se[0] if is_se else coupled_pp[0]
                        g_dict["nodes"][0]["provenance"] = [
                            {"source_file": prov_file, "span_or_key": "coupled", "quote": "shared anchor", "sha256": ""}
                        ]
                        (out / "graph.json").write_text(json.dumps(g_dict), encoding="utf-8")
                    elif role in {"env_instantiation", "direct_construction"}:
                        _write_task_from_mock(out / "task", no_graph=(_m == AblationMode.NO_GRAPH))
                    return {"prompt_tokens": 200, "completion_tokens": 100, "cost_usd": 0.005}

                orch = TypedGraphOrchestrator(
                    TypedGraphSettings(workspace_root=root),
                    agent_runner=LocalMockAgentRunner(handler),
                    sandbox_executor=LocalSubprocessSandboxExecutor(),
                    ablation_mode=mode,
                )
                rep = asyncio.run(BatchDriver(orch).run(subset, root / f"run_{mode.value}", concurrency=2))
                self.assertEqual(rep["passed"], 2, rep)

            self.assertEqual(len(staged_observations["full:graph_construction:se"]["coupled_se"]), 2)
            self.assertTrue(staged_observations["full:graph_construction:se"]["has_bg"])
            self.assertEqual(len(staged_observations["full:graph_construction:paper"]["coupled_pp"]), 1)
            self.assertTrue(staged_observations["full:env_instantiation:paper"]["has_bg"])

            # NO_GRAPH must strip both Level-1 bundling and Level-2 graph metadata!
            self.assertEqual(staged_observations["no-graph:direct_construction:se"]["coupled_se"], [])
            self.assertFalse(staged_observations["no-graph:direct_construction:se"]["has_bg"])
            self.assertEqual(staged_observations["no-graph:direct_construction:paper"]["coupled_pp"], [])
            self.assertFalse(staged_observations["no-graph:direct_construction:paper"]["has_bg"])

    def test_batch_driver_conversion_rate_target_quotas_wave_replenishment(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            entries = []
            for idx, qid in enumerate(("2001", "2002", "2003", "2004")):
                sdir = _create_fake_se_seed(root / f"se_{qid}", qid=qid)
                entries.append({
                    "seed_id": f"se_{qid}",
                    "pillar": "se",
                    "seed_dir": str(sdir),
                    "wave_order": 0 if idx < 2 else 1,
                })
            pdir = _create_fake_paper_seed(root / "pp_q1")
            entries.append({"seed_id": "pp_q1", "pillar": "paper", "seed_dir": str(pdir), "wave_order": 0})

            def handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                if role == "graph_construction":
                    is_se = (req / "inbox" / "seed" / "main.json").is_file()
                    (out / "graph.json").write_text(
                        json.dumps(_make_valid_graph("sid", "se" if is_se else "paper")),
                        encoding="utf-8",
                    )
                elif role == "env_instantiation":
                    # Make se_2001 fail hackCheck every rework round so reserve se_2003 is pulled in!
                    is_bad = "se_2001" in str(req)
                    _write_task_from_mock(out / "task", leave_cache=is_bad)
                return {"prompt_tokens": 100, "completion_tokens": 50, "cost_usd": 0.002}

            orch = TypedGraphOrchestrator(
                TypedGraphSettings(workspace_root=root),
                agent_runner=LocalMockAgentRunner(handler),
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                ablation_mode=AblationMode.FULL,
            )
            summary = asyncio.run(
                BatchDriver(orch).run(
                    entries,
                    root / "quota_run",
                    concurrency=2,
                    target_quotas={"se": 2, "paper": 1},
                    auto_macro_graph=False,
                )
            )
            self.assertEqual(summary["passed"], 3)
            self.assertEqual(summary["passed_by_pillar"], {"se": 2, "paper": 1})
            self.assertEqual(summary["failed"], 1)  # se_2001 failed -> replenished by se_2003
            self.assertEqual(summary["reserve_unattempted"], 1)  # se_2004 was not needed once quota=2 hit!
            self.assertAlmostEqual(summary["yield_rate"], 3 / 4, places=4)
            st_stats = summary.get("static_check_stats") or {}
            self.assertGreaterEqual(st_stats.get("candidates_evaluated", 0), 4)
            self.assertGreaterEqual(st_stats.get("passed", 0), 4)
            self.assertIn("intercepted_by_rule", st_stats)
            self.assertIn("intercepted_by_check", st_stats)

    def test_part_b_curated_pool_manifest_integrity_if_present(self) -> None:
        report_path = Path("data/part_b_pool/pool_report.json")
        manifest_path = Path("data/part_b_pool/part_b_manifest.jsonl")
        if not (report_path.is_file() and manifest_path.is_file()):
            return
        rep = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual(rep["pool_scope"], "scope_b")
        self.assertEqual(rep["initial_pool_counts"]["total"], 445)
        self.assertEqual(rep["initial_pool_counts"]["se"], 261)
        self.assertEqual(rep["initial_pool_counts"]["paper"], 184)
        self.assertEqual(rep["initial_pool_counts"]["in_seta_final_250"], 250)
        self.assertEqual(rep["initial_pool_counts"]["seta_failed_or_rejected"], 195)
        self.assertEqual(rep["initial_pool_counts"]["excluded_surplus_pass"], 30)
        loaded = load_manifest(manifest_path)
        self.assertEqual(len(loaded), 445)
        closed_ids = {e["seed_id"] for e in loaded}
        # Every coupled member inside every bundle must strictly belong to the closed 445-seed pool!
        for entry in loaded:
            self.assertNotEqual(entry.get("raw", {}).get("wave"), "paper_topup2_80")
            for member in entry.get("member_seeds") or ():
                self.assertIn(member["seed_id"], closed_ids)

    def test_macro_graph_no_fallbacks_tight_regex_and_fine_grained_se_domains(self) -> None:
        from typedgraph2env.pipeline.macro_graph import extract_macro_seed_node

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1) Plain English SE post with words that used to trigger false anchors + empty fallbacks.
            s_plain = root / "se_plain"
            s_plain.mkdir(parents=True)
            (s_plain / "main.json").write_text(json.dumps({
                "source": "unix.stackexchange.com",
                "question_id": 9001,
                "title": "How to make sure I cannot find a broken reference",
                "tags": ["bash"],
                "question_body_text": "I want to make sure the text I sort of read does not cut off. See https://doi.org/10.1000/xyz and plot a graph. Also lock my screen.",
                "accepted_answer": {"body_text": "Just check carefully and clean your desk, merge notes, convert thoughts, parse ideas."},
            }), encoding="utf-8")
            n_plain = extract_macro_seed_node({
                "seed_id": "unix.stackexchange.com--9001",
                "pillar": "se",
                "source": "unix.stackexchange.com",
                "seed_dir": str(s_plain),
            })
            self.assertEqual(n_plain.stacks, ())
            self.assertEqual(n_plain.carriers, ())
            self.assertEqual(n_plain.operators, ())
            self.assertTrue(n_plain.domain_group.startswith("se:isolated:"))
            self.assertNotEqual(n_plain.domain_group, "se:linux_container")

            # 2) Mirroring 213649 vs 454318 (no fake structured_json_yaml, no fake c_cpp_make/pkg_dependency_build).
            s_213649 = root / "se_213649"
            s_213649.mkdir(parents=True)
            (s_213649 / "main.json").write_text(json.dumps({
                "source": "unix.stackexchange.com",
                "question_id": 213649,
                "title": "Recursive copy files with rename",
                "tags": ["rename", "file-copy", "recursive"],
                "question_body_text": "I tried find files_input -name '*.html' -exec cp --backup=t '{}' files_output \\; to make it work.",
                "accepted_answer": {"body_text": "autoload -U zmv; zmv -C './files_input/(*)/(*)/index.html' './files_output/$1-$2-index.html'"},
            }), encoding="utf-8")
            s_454318 = root / "se_454318"
            s_454318.mkdir(parents=True)
            (s_454318 / "main.json").write_text(json.dumps({
                "source": "unix.stackexchange.com",
                "question_id": 454318,
                "title": "Why is mv so much faster than cp? How do I recover from an incorrect mv command?",
                "tags": ["cp", "file-copy", "mv"],
                "question_body_text": "I accidentally moved big_folder into some_other_folder/big_folder.",
                "accepted_answer": {"body_text": "mv ~/some_other_folder/big_folder ~/big_folder"},
            }), encoding="utf-8")
            s_nginx = root / "se_nginx"
            s_nginx.mkdir(parents=True)
            (s_nginx / "main.json").write_text(json.dumps({
                "source": "serverfault.com",
                "question_id": 5001,
                "title": "Nginx TLS config reload",
                "tags": ["nginx", "tls"],
                "question_body_text": "Configure /etc/nginx/nginx.conf proxy_pass https://127.0.0.1:8080 and reload nginx.",
                "accepted_answer": {"body_text": "systemctl reload nginx"},
            }), encoding="utf-8")

            mgraph, bundled = build_and_sample_macro_bundles([
                {"seed_id": "unix.stackexchange.com--213649", "pillar": "se", "source": "unix.stackexchange.com", "seed_dir": str(s_213649)},
                {"seed_id": "unix.stackexchange.com--454318", "pillar": "se", "source": "unix.stackexchange.com", "seed_dir": str(s_454318)},
                {"seed_id": "serverfault.com--5001", "pillar": "se", "source": "serverfault.com", "seed_dir": str(s_nginx)},
            ])
            nodes_by_id = {n.seed_id: n for n in mgraph.nodes}
            by_id = {e["seed_id"]: e for e in bundled}
            self.assertNotIn("structured_json_yaml", nodes_by_id["unix.stackexchange.com--213649"].carriers)
            self.assertNotIn("c_cpp_make", nodes_by_id["unix.stackexchange.com--213649"].stacks)
            self.assertNotIn("structured_json_yaml", nodes_by_id["unix.stackexchange.com--454318"].carriers)
            self.assertEqual(nodes_by_id["unix.stackexchange.com--213649"].domain_group, "se:storage_fs_archive")
            self.assertEqual(nodes_by_id["serverfault.com--5001"].domain_group, "se:web_proxy_tls")
            self.assertEqual(by_id["unix.stackexchange.com--213649"]["bundle_size"], 1)
            self.assertEqual(by_id["unix.stackexchange.com--454318"]["bundle_size"], 1)
            self.assertIn("port_http_tcp", nodes_by_id["serverfault.com--5001"].carriers)

    def test_stage1_decoupled_and_stage3_base_dockerfile_and_static_hackcheck(self) -> None:
        from typedgraph2env.pipeline.orchestrator import _validate_raw_graph_outbox

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1) Stage 1 validator must check G1-G2 ONLY (must NOT reject a valid graph with 0 eligible cuts).
            g_no_targets = {
                "schema_version": "2.0",
                "graph_id": "g_notgt",
                "seed_id": "s_notgt",
                "pillar": "se",
                "nodes": [
                    {
                        "id": "k_raw",
                        "node_kind": "knowledge_static",
                        "title": "raw fact",
                        "description": "raw fact",
                        "carrier": None,
                        "redactable": False,
                    },
                    {
                        "id": "s_a",
                        "node_kind": "state",
                        "title": "state a",
                        "description": "state a",
                        "state_version": "built",
                        "test_condition": {
                            "check_type": "exit_code",
                            "command_or_expr": "true",
                            "expected": 0,
                            "target_path_or_endpoint": "/app",
                        },
                        "excludable": False,
                        "cleanup_paths": [],
                    },
                ],
                "hyperedges": [
                    {
                        "id": "e1",
                        "title": "build",
                        "description": "build",
                        "tail": ["k_raw"],
                        "head": ["s_a"],
                        "cost": 1,
                        "reference_commands": ["true"],
                    }
                ],
                "v_raw": ["k_raw"],
                "readonly_inputs": [],
                "source_metadata": {},
            }
            g_out = root / "g_out"
            g_out.mkdir()
            (g_out / "graph.json").write_text(json.dumps(g_no_targets), encoding="utf-8")
            self.assertIsNone(_validate_raw_graph_outbox(g_out))

            # 2) Step 3 stages base Dockerfile + starter Dockerfile + standalone Tier 2 static_checks CLI,
            #    and intercepts static violation (leave_cache=True) in-session before Step 4.
            seed_dir = _create_fake_se_seed(root / "seed_s3")
            obs: dict = {}

            def mock_handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                if role == "graph_construction":
                    obs["g_prompt"] = prompt
                    (out / "graph.json").write_text(json.dumps(_make_valid_graph("se_s3", "se")), encoding="utf-8")
                elif role == "env_instantiation":
                    if attempt == 0:
                        obs["s3_prompt"] = prompt
                    base_ref = req / "inbox" / "base_environment" / "Dockerfile.base"
                    starter = req / "inbox" / "base_environment" / "Dockerfile"
                    obs["has_base_ref"] = base_ref.is_file() and "FROM " in base_ref.read_text(encoding="utf-8")
                    obs["has_starter"] = starter.is_file() and "FROM tg2e-task-base-v1" in starter.read_text(encoding="utf-8")
                    obs["base_ref_has_daemons"] = "nginx" in base_ref.read_text(encoding="utf-8")
                    sub_env = {**os.environ, "PYTHONPATH": str(req / "inbox" / "compiler")}
                    if attempt == 0:
                        _write_task_from_mock(out / "task", leave_cache=True)
                        c_bad = subprocess.run(
                            [
                                sys.executable, "-m", "typedgraph2env.hackcheck.static_checks",
                                "--task-dir", str(out / "task"),
                                "--blueprint", str(req / "inbox" / "blueprint.json"),
                            ],
                            env=sub_env,
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        obs["static_bad_rc"] = c_bad.returncode
                    else:
                        import shutil

                        if (out / "task").exists():
                            shutil.rmtree(out / "task")
                        _write_task_from_mock(out / "task", leave_cache=False)
                        c_ok = subprocess.run(
                            [
                                sys.executable, "-m", "typedgraph2env.hackcheck.static_checks",
                                "--task-dir", str(out / "task"),
                                "--blueprint", str(req / "inbox" / "blueprint.json"),
                            ],
                            env=sub_env,
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        obs["static_ok_rc"] = c_ok.returncode
                return {"prompt_tokens": 200, "completion_tokens": 100, "cost_usd": 0.005}

            orch = TypedGraphOrchestrator(
                TypedGraphSettings(workspace_root=root),
                agent_runner=LocalMockAgentRunner(mock_handler),
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                ablation_mode=AblationMode.FULL,
            )
            res = asyncio.run(orch.run_seed(seed_dir, root / "run_s3", seed_id="se_s3", pillar="se"))
            self.assertEqual(res["status"], "passed", res)
            self.assertEqual(res["rework_rounds"], 0)
            self.assertNotIn("validate-blueprint", obs["g_prompt"])
            self.assertNotIn("sample", obs["g_prompt"])
            self.assertTrue(obs["has_base_ref"])
            self.assertTrue(obs["has_starter"])
            self.assertIn("Dockerfile.base", obs["s3_prompt"])
            self.assertIn("static_checks", obs["s3_prompt"])
            self.assertEqual(obs["static_bad_rc"], 1)
            self.assertEqual(obs["static_ok_rc"], 0)

    def test_precomputed_graphs_dir_skips_step1_and_completes_pipeline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_dir = _create_fake_se_seed(root / "seed_pre")
            pre_root = root / "precomputed_work"
            pre_graph = pre_root / "se_pre" / "step1_graph" / "outbox" / "graph.json"
            pre_graph.parent.mkdir(parents=True, exist_ok=True)
            pre_graph.write_text(json.dumps(_make_valid_graph("se_pre", "se")), encoding="utf-8")

            called_roles: list[str] = []

            def mock_handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                called_roles.append(role)
                if role == "env_instantiation":
                    _write_task_from_mock(out / "task", leave_cache=False)
                return {"prompt_tokens": 100, "completion_tokens": 50, "cost_usd": 0.002}

            orch = TypedGraphOrchestrator(
                TypedGraphSettings(workspace_root=root),
                agent_runner=LocalMockAgentRunner(mock_handler),
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                ablation_mode=AblationMode.FULL,
                difficulty_tier="medium",
                precomputed_graphs_dir=pre_root,
            )
            res = asyncio.run(orch.run_seed(seed_dir, root / "run_pre", seed_id="se_pre", pillar="se"))
            self.assertEqual(res["status"], "passed", res)
            self.assertNotIn("graph_construction", called_roles)
            self.assertIn("env_instantiation", called_roles)

    def test_macro_graph_disjoint_partitioning_zero_overlap_and_legacy_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            entries: list[dict] = []
            for qid, title, tags, body in [
                ("7001", "Fix nginx TLS upstream 502 error", ["nginx", "openssl", "tls"], "Configure /etc/nginx/nginx.conf proxy_pass and openssl x509 cert."),
                ("7002", "Reload nginx daemon after SSL pem renewal", ["nginx", "openssl", "tls"], "Verify /etc/nginx/conf.d/tls.conf openssl x509 cert chmod 600 and reload daemon."),
                ("7003", "Nginx proxy_pass TLS cert mismatch", ["nginx", "openssl", "tls"], "Fix /etc/nginx/nginx.conf proxy_pass openssl x509 cert."),
                ("7004", "Nginx worker SSL port 8443 timeout", ["nginx", "openssl", "tls"], "Debug /etc/nginx/conf.d/tls.conf openssl x509 cert listen 8443."),
            ]:
                sdir = root / f"se_{qid}"
                sdir.mkdir(parents=True, exist_ok=True)
                (sdir / "main.json").write_text(json.dumps({
                    "source": "serverfault.com",
                    "question_id": int(qid),
                    "title": title,
                    "tags": tags,
                    "question_body_text": body,
                    "accepted_answer": {"body_text": body},
                }), encoding="utf-8")
                entries.append({
                    "seed_id": f"serverfault.com--{qid}",
                    "pillar": "se",
                    "source": "serverfault.com",
                    "seed_dir": str(sdir),
                })

            for pid in ("doi_10.1000_p1", "doi_10.1000_p2"):
                pdir = _create_fake_paper_seed(root / pid, paper_id=pid)
                (pdir / "metadata.json").write_text(json.dumps({
                    "doi": pid.replace("doi_", "").replace("_", "/"),
                    "title": f"Paper {pid}",
                    "selection": {"level1": "math-physics", "tier": "tier1_code_data"},
                }), encoding="utf-8")
                (pdir / "markdown.md").write_text(
                    "OLS regression p-value confidence interval numpy scipy pandas csv.\n" * 20,
                    encoding="utf-8",
                )
                entries.append({
                    "seed_id": pid,
                    "pillar": "paper",
                    "source": "paper_seeds",
                    "seed_dir": str(pdir),
                    "raw": {"stratum": "math-physics"},
                })

            # Default config: strict zero-overlap disjoint partitioning (disjoint_bundles=True, tau0=0.30).
            _, bundled_disjoint = build_and_sample_macro_bundles(entries)
            self.assertEqual(len(bundled_disjoint), 2)
            seen_ids: list[str] = []
            for b in bundled_disjoint:
                for m in b["member_seeds"]:
                    seen_ids.append(m["seed_id"])
            self.assertEqual(len(seen_ids), len(entries))
            self.assertEqual(set(seen_ids), {e["seed_id"] for e in entries})

            # Legacy override: overlapping per-focal ego-bundles still work when disjoint_bundles=False.
            legacy_cfg = MacroGraphConfig(disjoint_bundles=False, base_affinity_threshold=0.24)
            _, bundled_legacy = build_and_sample_macro_bundles(entries, config=legacy_cfg)
            self.assertEqual(len(bundled_legacy), len(entries))
            legacy_members = [m["seed_id"] for b in bundled_legacy for m in b["member_seeds"]]
            self.assertGreater(len(legacy_members), len(entries))

    def test_part_b_v2_disjoint_manifest_integrity_if_present(self) -> None:
        report_path = Path("data/part_b_pool/pool_report_v2.json")
        manifest_path = Path("data/part_b_pool/part_b_manifest_v2_disjoint396.jsonl")
        raw_pool_path = Path("data/part_b_pool/part_b_manifest.jsonl")
        if not (report_path.is_file() and manifest_path.is_file() and raw_pool_path.is_file()):
            return
        rep = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual(rep["initial_pool_counts"]["total"], 445)
        self.assertEqual(rep["initial_pool_counts"]["se"], 261)
        self.assertEqual(rep["initial_pool_counts"]["paper"], 184)
        self.assertEqual(rep["bundle_pool_counts"]["total"], 396)
        self.assertEqual(rep["bundle_pool_counts"]["se"], 217)
        self.assertEqual(rep["bundle_pool_counts"]["paper"], 179)
        self.assertTrue(rep["bundle_pool_counts"]["disjoint_bundles"])
        self.assertEqual(rep["bundle_pool_counts"]["unique_raw_seeds_covered"], 445)
        self.assertEqual(rep["bundle_pool_counts"]["max_seed_appearances"], 1)
        self.assertEqual(rep["bundle_pool_counts"]["pairwise_overlap_pairs"], 0)
        raw_ids = {e["seed_id"] for e in load_manifest(raw_pool_path)}
        loaded = load_manifest(manifest_path)
        self.assertEqual(len(loaded), 396)
        all_members = [m["seed_id"] for e in loaded for m in (e.get("member_seeds") or ())]
        self.assertEqual(len(all_members), 445)
        self.assertEqual(set(all_members), raw_ids)

    def test_cli_default_part_b_v2_manifest_resolution(self) -> None:
        from typedgraph2env.__main__ import _resolve_control_manifest, build_parser
        from typedgraph2env.pipeline import (
            DEFAULT_PART_B_MACRO_GRAPH_NAME,
            DEFAULT_PART_B_MANIFEST_NAME,
            DEFAULT_PART_B_MANIFEST_PATH,
            DEFAULT_PART_B_REPORT_NAME,
        )

        self.assertTrue(str(DEFAULT_PART_B_MANIFEST_PATH).endswith("data/part_b_pool/part_b_manifest_v2_disjoint396.jsonl"))
        parser = build_parser()

        batch_args = parser.parse_args(["batch", "--run-dir", "/tmp/tg2e_batch_default_test"])
        self.assertEqual(batch_args.manifest, DEFAULT_PART_B_MANIFEST_PATH)

        sns_args = parser.parse_args(["sync-nfs-seeds"])
        self.assertEqual(sns_args.manifest, DEFAULT_PART_B_MANIFEST_PATH)

        cpb_args = parser.parse_args(["curate-part-b", "--out-dir", "/tmp/tg2e_cpb_default_test"])
        self.assertEqual(cpb_args.manifest_name, DEFAULT_PART_B_MANIFEST_NAME)
        self.assertEqual(cpb_args.macro_graph_name, DEFAULT_PART_B_MACRO_GRAPH_NAME)
        self.assertEqual(cpb_args.report_name, DEFAULT_PART_B_REPORT_NAME)

        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp)
            explicit = ws / "custom.jsonl"
            self.assertEqual(
                _resolve_control_manifest("up", None, resume=False, workspace=ws, batch="new_batch"),
                DEFAULT_PART_B_MANIFEST_PATH,
            )
            self.assertEqual(
                _resolve_control_manifest("up", explicit, resume=False, workspace=ws, batch="new_batch"),
                explicit,
            )
            self.assertIsNone(_resolve_control_manifest("status", None, resume=False, workspace=ws, batch="new_batch"))
            self.assertIsNone(_resolve_control_manifest("down", None, resume=False, workspace=ws, batch="new_batch"))
            self.assertIsNone(_resolve_control_manifest("up", None, resume=True, workspace=ws, batch="new_batch"))
            # Existing control state file -> do not inject default manifest on re-attach.
            state_file = ws / "control" / "existing_batch.json"
            state_file.parent.mkdir(parents=True, exist_ok=True)
            state_file.write_text("{}", encoding="utf-8")
            self.assertIsNone(
                _resolve_control_manifest("up", None, resume=False, workspace=ws, batch="existing_batch")
            )

    def test_sampling_seed_env_override_and_controller_whitelist(self) -> None:
        from unittest import mock

        from typedgraph2env.control.controller import build_whitelisted_env

        with tempfile.TemporaryDirectory() as tmp:
            orch = TypedGraphOrchestrator(
                TypedGraphSettings(workspace_root=Path(tmp)),
                agent_runner=LocalMockAgentRunner(lambda *args, **kwargs: {}),
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                ablation_mode=AblationMode.NO_3D_DIFF,
            )
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("TG2E_SAMPLING_SEED", None)
                self.assertEqual(orch._sampling_config().seed, 42)
            with mock.patch.dict(os.environ, {"TG2E_SAMPLING_SEED": "1001"}, clear=False):
                self.assertEqual(orch._sampling_config().seed, 1001)

            env_out = build_whitelisted_env({"TG2E_SAMPLING_SEED": "1001"})
            self.assertEqual(env_out.get("TG2E_SAMPLING_SEED"), "1001")

    def test_orchestrator_sampling_config_modes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = TypedGraphSettings(workspace_root=Path(tmp))
            runner = LocalMockAgentRunner(lambda *args, **kwargs: {})
            executor = LocalSubprocessSandboxExecutor()

            orch_full = TypedGraphOrchestrator(
                settings, agent_runner=runner, sandbox_executor=executor, ablation_mode=AblationMode.FULL
            )
            cfg_full = orch_full._sampling_config()
            self.assertEqual(cfg_full.selection_strategy, "structural_coverage")
            self.assertFalse(cfg_full.random_selection)
            self.assertEqual(cfg_full.max_total_locks, 6)
            self.assertEqual(cfg_full.min_depth, 2)
            self.assertFalse(cfg_full.expose_static_to_prompt)

            orch_rand = TypedGraphOrchestrator(
                settings, agent_runner=runner, sandbox_executor=executor, ablation_mode="no-structural-coverage"
            )
            self.assertIs(orch_rand.ablation_mode, AblationMode.NO_3D_DIFF)
            cfg_rand = orch_rand._sampling_config()
            self.assertEqual(cfg_rand.selection_strategy, "random")
            self.assertTrue(cfg_rand.random_selection)

            orch_med = TypedGraphOrchestrator(
                settings,
                agent_runner=runner,
                sandbox_executor=executor,
                ablation_mode=AblationMode.FULL,
                difficulty_tier="medium",
            )
            cfg_med = orch_med._sampling_config()
            self.assertEqual(cfg_med.selection_strategy, "composite_rank")
            self.assertFalse(cfg_med.random_selection)


if __name__ == "__main__":
    unittest.main()
