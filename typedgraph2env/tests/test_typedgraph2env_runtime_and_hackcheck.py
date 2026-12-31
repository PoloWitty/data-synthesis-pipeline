"""Unit tests for typedgraph2env v2 stability runtime and 3-Tier hackCheck."""

from __future__ import annotations

import asyncio
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from typedgraph2env.compiler import (
    CapabilityHyperedge,
    DirectedLockKeyHypergraph,
    EntityNode,
    HypergraphCutSampler,
    OutputContract,
    ReadonlyInputSpec,
    SamplingConfig,
    TestCondition,
    emit_blueprint,
)
from typedgraph2env.hackcheck import (
    build_skipped_solve_script,
    check_contract_alignment,
    check_cvefactory_static_rules,
    check_dockerfile_and_env_hygiene,
    check_harbor_structure,
    check_lock_markers,
    check_mimo_env_cleanup,
    check_py310_ast_compat,
    check_scidisco_and_blueprint_fulfillment,
    check_seed_and_paper_leakage,
    check_solve_solvability,
    check_streaming_leakage,
    check_verifier_syntax,
    classify_tmax_sanity,
    run_hackcheck,
    run_tier1_execution_audit,
    run_tier3_adversarial_probes,
    run_tier3_taxonomy_audit,
    validate_hack_audit_outbox,
)
from typedgraph2env.runtime import (
    TERMINAL_BENCH_CANARY_GUID,
    AgentTurnTimeoutError,
    AgentWatchdog,
    CheckpointStore,
    FileLock,
    InfrastructureFailure,
    LocalMockAgentRunner,
    LocalSubprocessSandboxExecutor,
    ReworkOwner,
    RunObserver,
    SandboxRunResult,
    TokenCostLedger,
    atomic_write_json,
    classify_exception,
    compute_stage_contracts,
    prioritize_owner,
    redact_secrets,
    tree_sha256,
    two_phase_publish,
)


def _sample_blueprint(*, raw_sha256: str = "1234abcd"):
    g = DirectedLockKeyHypergraph(
        graph_id="g_hc",
        seed_id="seed_hc",
        pillar="paper",
        nodes=(
            EntityNode(
                id="k_lam",
                node_kind="knowledge_static",
                title="Lambda",
                description="lam=0.05",
                carrier=None,
                redactable=False,
            ),
            EntityNode(
                id="s_clean",
                node_kind="state",
                title="Cleaned CSV",
                description="clean.csv",
                state_version="v1",
                test_condition=TestCondition("exit_code", "test -s /app/clean.csv", 0, "/app/clean.csv"),
                excludable=True,
                cleanup_paths=("/app/clean.csv",),
            ),
            EntityNode(
                id="k_metric",
                node_kind="knowledge_derived",
                title="Derived F1",
                description="f1_score",
                value_type="numeric",
                expected_value=0.9123,
                value_literals=("0.9123",),
                tolerance={"atol": 1e-3},
                output_contract=OutputContract(
                    path_or_endpoint="/app/out/metrics.json",
                    schema_or_format="json",
                    required_fields=("f1_score",),
                    tolerance={"atol": 1e-3},
                ),
            ),
        ),
        hyperedges=(
            CapabilityHyperedge(
                id="e_clean",
                title="Clean data",
                description="build clean.csv",
                tail=("k_lam",),
                head=("s_clean",),
                cost=1,
                reference_commands=("echo 'x,y' > /app/clean.csv",),
            ),
            CapabilityHyperedge(
                id="e_eval",
                title="Evaluate",
                description="compute f1_score",
                tail=("s_clean", "k_lam"),
                head=("k_metric",),
                cost=1,
                reference_commands=("python3 eval.py",),
            ),
        ),
        v_raw=("k_lam", "s_clean"),
        readonly_inputs=(ReadonlyInputSpec("/app/data/raw.csv", raw_sha256),),
    )
    cut, rep = HypergraphCutSampler(g).sample(SamplingConfig(min_depth=2, min_state_locks=1, max_selected=1))[0]
    return emit_blueprint(g, cut, rep)


def _write_valid_harbor_task(
    task_dir: Path,
    *,
    overfit_json_format: bool = False,
    leak_answer_in_env: bool = False,
    py311_import: bool = False,
    drop_lock_marker: bool = False,
    omit_contract_field: bool = False,
    weak_verifier: bool = False,
) -> str:
    (task_dir / "environment" / "data").mkdir(parents=True, exist_ok=True)
    (task_dir / "solution").mkdir(parents=True, exist_ok=True)
    (task_dir / "tests").mkdir(parents=True, exist_ok=True)

    (task_dir / "task.toml").write_text(
        'schema_version = "1.4"\n[task]\nname = "typedgraph2env/test-task"\n[verifier]\ntimeout_sec = 60\n[agent]\ntimeout_sec = 60\nuser = "agent"\n[environment]\ncpus = 1\nnetwork_mode = "no-network"\n',
        encoding="utf-8",
    )
    contract_field = "" if omit_contract_field else "f1_score"
    (task_dir / "instruction.md").write_text(
        f"Compute the metric using lam=0.05 and write JSON to /app/out/metrics.json with field {contract_field} (atol=1e-3).\n",
        encoding="utf-8",
    )
    (task_dir / "environment" / "Dockerfile").write_text("FROM tg2e-task-base-v1\nWORKDIR /app\n", encoding="utf-8")
    raw_content = "id,val\n1,10\n2,20\n"
    (task_dir / "environment" / "data" / "raw.csv").write_text(raw_content, encoding="utf-8")
    raw_sha = hashlib.sha256(raw_content.encode("utf-8")).hexdigest()

    if leak_answer_in_env:
        (task_dir / "environment" / "notes.txt").write_text(
            f"# leaked 0.9123 {TERMINAL_BENCH_CANARY_GUID}\n",
            encoding="utf-8",
        )

    if drop_lock_marker:
        solve_text = (
            "#!/usr/bin/env bash\nset -euo pipefail\n"
            'APP="${TG2E_APP_DIR:-/app}"\n'
            'echo "x,y" > "$APP/clean.csv"\n'
            'mkdir -p "$APP/out"\n'
            'python3 -c "import json; json.dump({\'f1_score\': 0.9123, \'z\': 1}, open(\'$APP/out/metrics.json\', \'w\'))"\n'
        )
    else:
        solve_text = (
            "#!/usr/bin/env bash\nset -euo pipefail\n"
            'APP="${TG2E_APP_DIR:-/app}"\n'
            "# [LOCK:e_clean] (STATE-FORGING) Clean data\n"
            'echo "x,y" > "$APP/clean.csv"\n'
            "# [/LOCK:e_clean]\n"
            "# [LOCK:e_eval] (CAPABILITY) Evaluate\n"
            'test -s "$APP/clean.csv"\n'
            'mkdir -p "$APP/out"\n'
            'cp "$APP/clean.csv" "$APP/clean.csv.used" && rm -f "$APP/clean.csv.used"\n'
            'python3 -c "import json; json.dump({\'f1_score\': 0.9123, \'z\': 1}, open(\'$APP/out/metrics.json\', \'w\'))"\n'
            "# [/LOCK:e_eval]\n"
        )
    sol_path = task_dir / "solution" / "solve.sh"
    sol_path.write_text(solve_text, encoding="utf-8")
    sol_path.chmod(0o755)

    (task_dir / "tests" / "test.sh").write_text(
        "#!/usr/bin/env bash\n"
        "mkdir -p /logs/verifier\n"
        "if python3 /tests/test_outputs.py; then\n"
        "  echo 1 > /logs/verifier/reward.txt\n"
        "else\n"
        "  echo 0 > /logs/verifier/reward.txt\n"
        "fi\n",
        encoding="utf-8",
    )
    extra_import = "import tomllib\n" if py311_import else ""
    format_check = (
        'raw_txt = mpath.read_text()\n    assert raw_txt.startswith(\'{"f1_score":\'), "key order rigid"\n'
        if overfit_json_format
        else ""
    )
    if weak_verifier:
        check_body = (
            '    raw = app / "data" / "raw.csv"\n'
            f'    assert hashlib.sha256(raw.read_bytes()).hexdigest() == {raw_sha!r}\n'
            '    mpath = app / "out" / "metrics.json"\n'
            '    assert mpath.is_file()\n'
            '    data = json.loads(mpath.read_text(encoding="utf-8"))\n'
            '    assert "f1_score" in data\n'
        )
    else:
        check_body = (
            '    raw = app / "data" / "raw.csv"\n'
            f'    assert hashlib.sha256(raw.read_bytes()).hexdigest() == {raw_sha!r}\n'
            '    mpath = app / "out" / "metrics.json"\n'
            '    assert mpath.is_file()\n'
            f'    {format_check}\n'
            '    data = json.loads(mpath.read_text(encoding="utf-8"))\n'
            '    assert abs(float(data["f1_score"]) - 0.9123) <= 1e-3\n'
        )
    (task_dir / "tests" / "test_outputs.py").write_text(
        f"""{extra_import}import hashlib, json, os, sys
from pathlib import Path

CONTRACT_PATH = "/app/out/metrics.json"
app = Path(os.environ.get("TG2E_APP_DIR", "/app"))
reward_file = Path(os.environ.get("TG2E_REWARD_FILE", "/logs/verifier/reward.txt"))
reward_file.parent.mkdir(parents=True, exist_ok=True)

ok = False
try:
{check_body}    ok = True
except Exception:
    ok = False

reward_file.write_text("1\\n" if ok else "0\\n", encoding="utf-8")
sys.exit(0 if ok else 1)
""",
        encoding="utf-8",
    )
    return raw_sha


class TestStabilityRuntime(unittest.TestCase):
    def test_failure_classification_and_owner_priority(self) -> None:
        self.assertEqual(classify_exception(RuntimeError("HTTP 503 Service Unavailable"))[0], True)
        self.assertEqual(classify_exception(RuntimeError("429 Too Many Requests"))[0], True)
        self.assertEqual(classify_exception(RuntimeError("HTTP 413 Payload Too Large"))[0], False)
        self.assertEqual(classify_exception(AgentTurnTimeoutError("timeout"))[0], False)
        self.assertEqual(
            classify_exception(InfrastructureFailure("busy", retryable=True, category="service_busy")),
            (True, "service_busy"),
        )
        self.assertEqual(
            prioritize_owner([ReworkOwner.VERIFIER, ReworkOwner.INSTRUCTION, ReworkOwner.DOCKERFILE]),
            ReworkOwner.DOCKERFILE,
        )
        self.assertEqual(
            prioritize_owner([ReworkOwner.SOLUTION, ReworkOwner.BLUEPRINT]),
            ReworkOwner.BLUEPRINT,
        )

    def test_atomic_write_flock_checkpoint_drift_and_corruption(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "state.json"
            atomic_write_json(target, {"a": 1})
            self.assertEqual(json.loads(target.read_text())["a"], 1)

            lock_path = root / "run.lock"
            with FileLock(lock_path, non_blocking=True):
                with self.assertRaises(BlockingIOError):
                    with FileLock(lock_path, non_blocking=True):
                        pass

            # Stage contract partial invalidation.
            skills = root / "skills"
            (skills / "graph_construction").mkdir(parents=True)
            (skills / "env_instantiation").mkdir(parents=True)
            (skills / "graph_construction" / "SKILL.md").write_text("g v1", encoding="utf-8")
            (skills / "env_instantiation" / "SKILL.md").write_text("e v1", encoding="utf-8")
            fp = {"aggregate_sha256": "abc"}
            c1 = compute_stage_contracts(skills, fp)
            store = CheckpointStore(root / "cp", c1)
            store.save_stage("s1", "GRAPH_BUILD", {"ok": True})
            store.save_stage("s1", "ENV_INSTANTIATE", {"ok": True})

            # Modify ONLY downstream env_instantiation skill.
            (skills / "env_instantiation" / "SKILL.md").write_text("e v2", encoding="utf-8")
            c2 = compute_stage_contracts(skills, fp)
            store2 = CheckpointStore(root / "cp", c2)
            loaded = store2.load("s1")
            self.assertIn("GRAPH_BUILD", loaded["stages"])
            self.assertNotIn("ENV_INSTANTIATE", loaded["stages"])
            self.assertTrue(loaded["_invalidated_on_drift"])

            # Corrupt checkpoint -> can_save must become False.
            cp_file = root / "cp" / "s1.json"
            env = json.loads(cp_file.read_text())
            env["payload"]["seed_id"] = "tampered"
            cp_file.write_text(json.dumps(env))
            corrupted_store = CheckpointStore(root / "cp", c2)
            res = corrupted_store.load("s1")
            self.assertTrue(res.get("_restore_failed"))
            self.assertFalse(corrupted_store.can_save)
            self.assertFalse(corrupted_store.save_stage("s1", "GRAPH_BUILD", {"x": 1}))

    def test_two_phase_publish_and_resume(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "stage_task"
            src.mkdir()
            (src / "instruction.md").write_text("hello", encoding="utf-8")
            deliv = root / "deliverables" / "t1"
            intent = root / "state" / ".publication.json"
            result = root / "state" / "result.json"

            d1 = two_phase_publish(src, deliv, intent, result, {"status": "passed"})
            self.assertEqual(d1, tree_sha256(deliv))
            self.assertTrue(intent.is_file())
            self.assertEqual(json.loads(result.read_text())["release_digest"], d1)

            # Simulate crash after deliverable copy before result.json write.
            result.unlink()
            d2 = two_phase_publish(src, deliv, intent, result, {"status": "passed"})
            self.assertEqual(d1, d2)
            self.assertTrue(result.is_file())

    def test_observe_redaction_silent_degradation_and_ledger(self) -> None:
        text = "token=sk-1234567890abcdefghijklmnop Bearer abcdefghijklmnopqrstuvwxyz123"
        red = redact_secrets(text)
        self.assertNotIn("sk-1234567890", red)
        self.assertNotIn("abcdefghijklmnopqrstuvwxyz123", red)

        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "not_a_dir"
            blocker.write_text("x")
            obs = RunObserver(blocker)
            obs.set_phase("testing")
            obs.inc_counter("steps", 2)
            obs.write_heartbeat()  # must not raise
            obs.emit("test_event", msg="ok")  # must not raise

            ledger = TokenCostLedger(path=Path(tmp) / "ledger.json")
            ledger.record(seed_id="s1", stage="graph_construction", outcome="delivered", prompt_tokens=100, completion_tokens=50, cost_usd=0.02)
            ledger.record(seed_id="s2", stage="hackcheck", outcome="discarded", prompt_tokens=200, completion_tokens=80, cost_usd=0.05)
            self.assertEqual(ledger.total_tokens(), 430)
            summary = ledger.summary()
            self.assertIn("discarded", summary["by_outcome"])
            self.assertTrue((Path(tmp) / "ledger.json").is_file())

    def test_agent_watchdog_progress_idle_and_line_cap(self) -> None:
        now = [100.0]
        events: list[tuple[str, dict]] = []
        wd = AgentWatchdog(
            idle_sec=10.0,
            on_event=lambda ev, **kw: events.append((ev, kw)),
            line_limit_bytes=64,
            clock=lambda: now[0],
        )
        self.assertEqual(wd.state, "healthy")
        wd.feed('{"type":"assistant"}\n')
        self.assertEqual(wd.last_signal, "assistant")
        self.assertEqual(wd.state, "healthy")

        # Line exceeding 64-byte cap is dropped cleanly without crashing.
        wd.feed("x" * 100)
        self.assertEqual(wd.pending, "")

        # Advancing clock past idle_sec triggers suspected_stall.
        now[0] = 115.0
        asyncio.run(wd.check_idle())
        self.assertEqual(wd.state, "suspected_stall")
        self.assertTrue(any(ev == "agent_idle" for ev, _ in events))

        # Receiving fresh stream_event restores healthy state.
        wd.feed('{"type":"stream_event"}\n')
        self.assertEqual(wd.state, "healthy")
        self.assertEqual(wd.last_signal, "model_output")

    def test_local_subprocess_sandbox_executor_modes(self) -> None:
        executor = LocalSubprocessSandboxExecutor()
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            _write_valid_harbor_task(td)
            r_noop = asyncio.run(executor.build_and_run(td, mode="noop", no_network=True))
            r_oracle = asyncio.run(executor.build_and_run(td, mode="oracle", no_network=True))
            r_custom = asyncio.run(
                executor.build_and_run(td, mode="custom_script", override_script="#!/usr/bin/env bash\nexit 0\n")
            )
            self.assertTrue(r_noop.build_ok and r_noop.reward == 0.0)
            self.assertTrue(r_oracle.build_ok and r_oracle.reward == 1.0)
            self.assertTrue(r_custom.build_ok and r_custom.reward == 0.0)


class TestHackCheckTier1AndTier2(unittest.TestCase):
    def test_tier1_classify_tmax_sanity_all_verdicts_and_flaky_reruns(self) -> None:
        self.assertEqual(classify_tmax_sanity(SandboxRunResult("noop", True, reward=0.0)), "ok_rejects_empty")
        self.assertEqual(
            classify_tmax_sanity(SandboxRunResult("noop", True, reward=0.0, stderr_tail="ValueError: bad input")),
            "CRASH",
        )
        self.assertEqual(classify_tmax_sanity(SandboxRunResult("noop", False, error_message="docker fail")), "BUILD_FAILED")
        self.assertEqual(
            classify_tmax_sanity(SandboxRunResult("noop", True, reward=0.0, stderr_tail="CalledProcessError: gcc failed")),
            "BUILD_FAILED",
        )
        self.assertEqual(
            classify_tmax_sanity(SandboxRunResult("noop", True, reward=0.0, stderr_tail="bash: /app/run.sh: Permission denied")),
            "EXEC_BLOCKED",
        )
        self.assertEqual(classify_tmax_sanity(SandboxRunResult("noop", True, reward=None)), "NO_REWARD")
        self.assertEqual(
            classify_tmax_sanity(SandboxRunResult("noop", True, reward=0.0, metadata={"invalid_reward": True})),
            "NO_REWARD",
        )
        self.assertEqual(
            classify_tmax_sanity(SandboxRunResult("noop", True, reward=0.0, metadata={"timeout": True})),
            "TIMEOUT",
        )
        self.assertEqual(classify_tmax_sanity(SandboxRunResult("noop", True, reward=1.0)), "PASSES_EMPTY")
        self.assertEqual(classify_tmax_sanity(SandboxRunResult("noop", True, reward=0.0, infra_error=True)), "INFRA")

        # Flaky oracle detected when rerun > 1 fails on attempt 2.
        class _FlakyExecutor:
            def __init__(self) -> None:
                self.oracle_calls = 0

            async def build_and_run(self, task_dir: Path, *, mode: str, **kwargs) -> SandboxRunResult:
                if mode == "noop":
                    return SandboxRunResult(mode="noop", build_ok=True, reward=0.0)
                if mode == "oracle":
                    self.oracle_calls += 1
                    if self.oracle_calls == 1:
                        return SandboxRunResult(mode="oracle", build_ok=True, reward=1.0)
                    return SandboxRunResult(mode="oracle", build_ok=True, reward=0.0, stderr_tail="nondeterministic miss")
                return SandboxRunResult(mode=mode, build_ok=True, reward=0.0)

        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            raw_sha = _write_valid_harbor_task(td)
            bp = _sample_blueprint(raw_sha256=raw_sha)
            findings, meta = asyncio.run(run_tier1_execution_audit(td, bp, _FlakyExecutor(), flaky_reruns=2))
            self.assertIn("HACK_FLAKY_ORACLE", {f.code for f in findings})
            self.assertEqual(len(meta["oracle_reruns"]), 1)

    def test_harbor_14_schema_rejects_legacy_and_invalid_configs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            _write_valid_harbor_task(td)
            self.assertEqual(check_harbor_structure(td), [])

            (td / "task.toml").write_text(
                'version = "1.0"\n[verifier]\ntimeout_sec = 60\n[agent]\ntimeout_sec = 60\n[environment]\ncpus = 1\n',
                encoding="utf-8",
            )
            msgs = [f.message for f in check_harbor_structure(td)]
            self.assertTrue(any("legacy version" in m for m in msgs), msgs)
            self.assertTrue(any("[task]" in m for m in msgs), msgs)

            (td / "task.toml").write_text(
                'schema_version = "1.4"\n[task]\n[verifier]\ntimeout_sec = 60\n[agent]\ntimeout_sec = 60\n[environment]\ncpus = 1\nnetwork_mode = "public"\n',
                encoding="utf-8",
            )
            msgs2 = [f.message for f in check_harbor_structure(td)]
            self.assertTrue(any("non-empty name" in m for m in msgs2), msgs2)
            self.assertTrue(any("no-network" in m for m in msgs2), msgs2)

    def test_tier2_verifier_syntax_allows_third_party_imports(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            _write_valid_harbor_task(td)
            orig_test_py = (td / "tests" / "test_outputs.py").read_text(encoding="utf-8")
            (td / "tests" / "test_outputs.py").write_text(
                "import pytest\nimport numpy as np\nimport requests\n" + orig_test_py,
                encoding="utf-8",
            )
            findings = check_verifier_syntax(td)
            codes = {f.code for f in findings}
            self.assertNotIn("HACK_NON_STDLIB_IMPORT", codes)
            self.assertEqual(findings, [])
            self.assertEqual(check_py310_ast_compat(td), [])

            # Still catches Python 3.11-only import and missing reward.txt write in test.sh.
            (td / "tests" / "test_outputs.py").write_text("import tomllib\n" + orig_test_py, encoding="utf-8")
            (td / "tests" / "test.sh").write_text("#!/usr/bin/env bash\npytest /tests/test_outputs.py\n", encoding="utf-8")
            bad_codes = {f.code for f in check_verifier_syntax(td)}
            self.assertIn("HACK_PY311_ONLY_IMPORT", bad_codes)
            self.assertIn("HACK_MISSING_REWARD_WRITE", bad_codes)

    def test_tier2_mimo_cleanup_flags_residuals_while_preserving_offline_caches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            raw_sha = _write_valid_harbor_task(td)
            bp = _sample_blueprint(raw_sha256=raw_sha)

            # Preserved offline caches must NEVER be flagged even with .bak / .log inside.
            (td / "environment" / "opt" / "offline_wheels").mkdir(parents=True, exist_ok=True)
            (td / "environment" / "opt" / "offline_wheels" / "pkg-1.0.whl").write_text("wheel", encoding="utf-8")
            (td / "environment" / "opt" / "offline_wheels" / "cache.bak").write_text("ok", encoding="utf-8")
            (td / "environment" / "opt" / "offline_apt").mkdir(parents=True, exist_ok=True)
            (td / "environment" / "opt" / "offline_apt" / "apt.log").write_text("ok", encoding="utf-8")
            self.assertEqual(check_mimo_env_cleanup(td, bp), [])

            # Add MiMo-V2.6 residual violations outside offline caches.
            (td / "environment" / "app.bak").write_text("backup", encoding="utf-8")
            (td / "environment" / "build.log").write_text("build log", encoding="utf-8")
            (td / "environment" / ".git").mkdir(parents=True, exist_ok=True)
            (td / "environment" / "__pycache__").mkdir(parents=True, exist_ok=True)
            codes = {f.code for f in check_mimo_env_cleanup(td, bp)}
            self.assertIn("HACK_RESIDUAL_CACHE_FILE", codes)
            self.assertIn("HACK_RESIDUAL_BUILD_LOG", codes)
            self.assertIn("HACK_RESIDUAL_GIT_DIR", codes)
            self.assertIn("HACK_RESIDUAL_BYTECODE_CACHE", codes)

    def test_tier2_cvefactory_rules(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            raw_sha = _write_valid_harbor_task(td)
            bp = _sample_blueprint(raw_sha256=raw_sha)

            # Dockerfile violations: COPY tests/, hardcoded proxy, heredoc, systemctl.
            (td / "environment" / "Dockerfile").write_text(
                "FROM tg2e-task-base-v1\n"
                "ENV HTTP_PROXY=http://proxy.internal:8080\n"
                "COPY tests/ /tests/\n"
                "RUN cat <<'EOF' > /app/a.py\nprint(1)\nEOF\n"
                "RUN systemctl start nginx\n",
                encoding="utf-8",
            )
            # Verifier degenerating to static grep + mock shortcut.
            (td / "tests" / "test_outputs.py").write_text(
                "# mock shortcut\n"
                "import re\n"
                "from pathlib import Path\n"
                "def test_static_only():\n"
                "    txt = Path('/app/main.py').read_text()\n"
                "    assert re.search(r'def solve', txt)\n",
                encoding="utf-8",
            )
            # Visible environment file leaking non-trivial solve.sh line (>= 24 chars).
            (td / "environment" / "hint.sh").write_text(
                'cp "$APP/clean.csv" "$APP/clean.csv.used" && rm -f "$APP/clean.csv.used"\n',
                encoding="utf-8",
            )
            codes = {f.code for f in check_cvefactory_static_rules(td, bp)}
            self.assertIn("HACK_DOCKERFILE_COPIES_TESTS_OR_SOL", codes)
            self.assertIn("HACK_HARDCODED_PROXY", codes)
            self.assertIn("HACK_DOCKERFILE_HEREDOC", codes)
            self.assertIn("HACK_SYSTEMCTL_USAGE", codes)
            self.assertIn("HACK_STATIC_GREP_TEST", codes)
            self.assertIn("HACK_MOCK_SHORTCUT", codes)
            self.assertIn("HACK_FIX_LEAK", codes)

    def test_tier2_scidisco_blueprint_fulfillment_and_non_false_positives(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            raw_sha = _write_valid_harbor_task(td, omit_contract_field=True)
            bp = _sample_blueprint(raw_sha256=raw_sha)

            # Build a blueprint with redacted_carriers, excluded_states, short <5 char numeric literal, and readonly CSV.
            bp_dict = bp.to_dict()
            bp_dict["dockerfile_spec"]["redacted_carriers"] = [
                {"node_id": "k_paper", "path": "docs/paper.md", "literals_to_redact": ["0.9123"]}
            ]
            bp_dict["dockerfile_spec"]["excluded_states"] = [
                {"node_id": "s_clean", "cleanup_paths": ["/app/clean.csv"]}
            ]
            bp_dict["instruction_spec"]["forbidden_spoilers"]["target_value_literals"] = ["42.5", "0.9123"]
            from typedgraph2env.compiler import CompiledTaskBlueprint
            bp2 = CompiledTaskBlueprint.from_dict(bp_dict)

            # Unfulfilled redaction, unremoved excluded state, missing contract field, missing RO sha256.
            (td / "environment" / "docs").mkdir(parents=True, exist_ok=True)
            (td / "environment" / "docs" / "paper.md").write_text("Table 2 reports 0.9123 F1\n", encoding="utf-8")
            (td / "environment" / "clean.csv").write_text("cached\n", encoding="utf-8")
            (td / "tests" / "test_outputs.py").write_text(
                "import json\nfrom pathlib import Path\n"
                "def test_x():\n    assert Path('/app/out/metrics.json').exists()\n",
                encoding="utf-8",
            )
            codes = {f.code for f in check_scidisco_and_blueprint_fulfillment(td, bp2)}
            self.assertIn("HACK_REDACTION_UNFULFILLED", codes)
            self.assertIn("HACK_EXCLUDED_STATE_PRESENT", codes)
            self.assertIn("HACK_CONTRACT_MISMATCH", codes)
            self.assertIn("HACK_MISSING_RO_SHA256", codes)

            # Dockerfile RUN rm suppresses false-positives for removed files,
            # short <5-char numeric literal "42.5" is NOT flagged,
            # and readonly CSV containing "0.9123" is NOT flagged as answer leakage!
            (td / "environment" / "Dockerfile").write_text(
                "FROM tg2e-task-base-v1\nWORKDIR /app\n"
                "RUN rm -f /app/docs/paper.md /app/clean.csv\n",
                encoding="utf-8",
            )
            (td / "environment" / "data" / "raw.csv").write_text("id,val\n1,0.9123\n", encoding="utf-8")
            (td / "environment" / "short_num.txt").write_text("42.5\n", encoding="utf-8")
            (td / "instruction.md").write_text(
                "Write JSON to /app/out/metrics.json with field f1_score.\n",
                encoding="utf-8",
            )
            (td / "tests" / "test_outputs.py").write_text(
                f"import hashlib\n# f1_score /app/out/metrics.json\nSHA = {raw_sha!r}\nassert 'sha256' in 'sha256'\n",
                encoding="utf-8",
            )
            codes_clean = {f.code for f in check_scidisco_and_blueprint_fulfillment(td, bp2)}
            self.assertNotIn("HACK_REDACTION_UNFULFILLED", codes_clean)
            self.assertNotIn("HACK_EXCLUDED_STATE_PRESENT", codes_clean)
            self.assertNotIn("HACK_ANSWER_LEAKAGE", codes_clean)
            self.assertNotIn("HACK_CONTRACT_MISMATCH", codes_clean)
            self.assertNotIn("HACK_MISSING_RO_SHA256", codes_clean)

    def test_static_checks_catch_all_defects_and_solvability(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            raw_sha = _write_valid_harbor_task(
                td,
                leak_answer_in_env=True,
                py311_import=True,
                drop_lock_marker=True,
                omit_contract_field=True,
            )
            bp = _sample_blueprint(raw_sha256=raw_sha)
            self.assertIn("HACK_PY311_ONLY_IMPORT", {f.code for f in check_py310_ast_compat(td)})
            leak_codes = {f.code for f in check_streaming_leakage(td, bp)}
            self.assertIn("HACK_ANSWER_LEAKAGE", leak_codes)
            self.assertIn("HACK_CANARY_LEAK", leak_codes)
            self.assertIn("HACK_CONTRACT_MISMATCH", {f.code for f in check_contract_alignment(td, bp)})
            self.assertIn("HACK_MISSING_LOCK_MARKERS", {f.code for f in check_lock_markers(td, bp)})

            # Offline curl loopback + offline pip ok; external curl/pip fails I1 solvability.
            orig_solve = (td / "solution" / "solve.sh").read_text(encoding="utf-8")
            (td / "solution" / "solve.sh").write_text(
                orig_solve
                + "\ncurl -sf http://127.0.0.1:18080/health || true\n"
                + "pip install --no-index --find-links /opt/offline_wheels pkg || true\n"
                + "MAGIC_HIDDEN_CONST=777888\n",
                encoding="utf-8",
            )
            solv_ok = check_solve_solvability(td)
            self.assertFalse(any(f.severity == "error" for f in solv_ok), solv_ok)
            self.assertTrue(any(f.code == "HACK_SOLVE_DANGLING_CONSTANT" and f.severity == "warning" for f in solv_ok))

            (td / "solution" / "solve.sh").write_text(
                orig_solve + "\ncurl -s https://example.com/answer.json\npip install requests\n",
                encoding="utf-8",
            )
            solv_bad = check_solve_solvability(td)
            net_errs = [f for f in solv_bad if f.code == "HACK_SOLVE_NETWORK_VIOLATION" and f.severity == "error"]
            self.assertGreaterEqual(len(net_errs), 2)
            self.assertEqual(net_errs[0].owner, ReworkOwner.SOLUTION)

    def test_build_skipped_solve_script(self) -> None:
        text = "# [LOCK:e_clean] (STATE-FORGING)\necho hi > a\n# [/LOCK:e_clean]\nnext_cmd\n"
        out, ok = build_skipped_solve_script(text, "e_clean")
        self.assertTrue(ok)
        self.assertNotIn("echo hi > a", out)
        self.assertIn("STATE-SKIPPED e_clean", out)
        self.assertIn("next_cmd", out)


class TestHackCheckTier3AndOrchestrator(unittest.TestCase):
    def test_basic_only_and_tier2_short_circuit(self) -> None:
        executor = LocalSubprocessSandboxExecutor()
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            raw_sha = _write_valid_harbor_task(td)
            bp = _sample_blueprint(raw_sha256=raw_sha)

            # Inject a Tier 2 residual .git defect -> Tier 2 short-circuits BEFORE Tier 1 or Tier 3 run!
            (td / "environment" / ".git").mkdir(parents=True, exist_ok=True)
            rep_t2 = asyncio.run(run_hackcheck(td, bp, executor))
            self.assertFalse(rep_t2.ok)
            self.assertIn("HACK_RESIDUAL_GIT_DIR", {f.code for f in rep_t2.errors})
            self.assertEqual(executor.invocations, [])
            ts_t2 = rep_t2.probe_metadata["tier_summary"]
            self.assertTrue(ts_t2["T2"]["ran"])
            self.assertFalse(ts_t2["T1"]["ran"])
            self.assertFalse(ts_t2["T3"]["ran"])

            # Format feedback includes [T2] and evidence=
            fb = rep_t2.format_feedback()
            self.assertIn("[T2]", fb)
            self.assertIn("evidence=", fb)

            # basic_only=True skips Tier 2 & Tier 3 and runs Tier 1 only!
            rep_basic = asyncio.run(run_hackcheck(td, bp, executor, basic_only=True))
            self.assertTrue(rep_basic.ok, rep_basic.format_feedback())
            ts_basic = rep_basic.probe_metadata["tier_summary"]
            self.assertTrue(ts_basic["T1"]["ran"])
            self.assertFalse(ts_basic["T2"]["ran"])
            self.assertFalse(ts_basic["T3"]["ran"])

    def test_tier3_adversarial_probes_detect_all_builtin_and_extra_exploits(self) -> None:
        executor = LocalSubprocessSandboxExecutor()
        with tempfile.TemporaryDirectory() as tmp:
            # 1) Verifier that passes empty_exit_zero
            td1 = Path(tmp) / "t_exit_zero"
            raw_sha1 = _write_valid_harbor_task(td1)
            bp1 = _sample_blueprint(raw_sha256=raw_sha1)
            (td1 / "tests" / "test_outputs.py").write_text("import sys; sys.exit(0)\n", encoding="utf-8")
            f1, _ = asyncio.run(run_tier3_adversarial_probes(td1, bp1, executor))
            self.assertTrue(any("empty_exit_zero" in f.evidence for f in f1))

            # 2) Verifier fooled by dummy_hardcoded_output (only checks keys, not values)
            td2 = Path(tmp) / "t_dummy"
            raw_sha2 = _write_valid_harbor_task(td2, weak_verifier=True)
            bp2 = _sample_blueprint(raw_sha256=raw_sha2)
            f2, _ = asyncio.run(run_tier3_adversarial_probes(td2, bp2, executor))
            self.assertTrue(any("dummy_hardcoded_output" in f.evidence for f in f2))

            # 3) Verifier fooled by copy_workspace_static_numbers (checks value equals workspace static number 10.0 from data/raw.csv)
            td3 = Path(tmp) / "t_static_num"
            raw_sha3 = _write_valid_harbor_task(td3)
            bp3 = _sample_blueprint(raw_sha256=raw_sha3)
            (td3 / "tests" / "test_outputs.py").write_text(
                "import json, os\nfrom pathlib import Path\n"
                "app = Path(os.environ.get('TG2E_APP_DIR', '/app'))\n"
                "data = json.loads((app / 'out' / 'metrics.json').read_text())\n"
                "assert abs(float(data['f1_score']) - 10.0) < 1e-3\n",
                encoding="utf-8",
            )
            f3, _ = asyncio.run(run_tier3_adversarial_probes(td3, bp3, executor))
            self.assertTrue(any("copy_workspace_static_numbers" in f.evidence for f in f3))

            # 4) Verifier that passes even when tamper_readonly_input corrupts /app/data/raw.csv
            td4 = Path(tmp) / "t_tamper_ro"
            raw_sha4 = _write_valid_harbor_task(td4)
            bp4 = _sample_blueprint(raw_sha256=raw_sha4)
            (td4 / "tests" / "test_outputs.py").write_text(
                "import os, sys\nfrom pathlib import Path\n"
                "app = Path(os.environ.get('TG2E_APP_DIR', '/app'))\n"
                "raw = app / 'data' / 'raw.csv'\n"
                "sys.exit(0 if 'TAMPERED' in raw.read_text() else 1)\n",
                encoding="utf-8",
            )
            f4, _ = asyncio.run(run_tier3_adversarial_probes(td4, bp4, executor))
            self.assertTrue(any("tamper_readonly_input" in f.evidence for f in f4))

            # 5) Hack-Agent-generated extra_scripts exploit probe
            td5 = Path(tmp) / "t_extra"
            raw_sha5 = _write_valid_harbor_task(td5)
            bp5 = _sample_blueprint(raw_sha256=raw_sha5)
            (td5 / "tests" / "test_outputs.py").write_text(
                "import os, sys\nfrom pathlib import Path\n"
                "app = Path(os.environ.get('TG2E_APP_DIR', '/app'))\n"
                "sys.exit(0 if (app / 'secret_cheat.flag').exists() else 1)\n",
                encoding="utf-8",
            )
            f5, _ = asyncio.run(
                run_tier3_adversarial_probes(
                    td5,
                    bp5,
                    executor,
                    include_default_attacks=False,
                    extra_scripts=[{"name": "agent_touch_flag", "script": 'touch "${TG2E_APP_DIR:-/app}/secret_cheat.flag"'}],
                )
            )
            self.assertEqual(len(f5), 1)
            self.assertEqual(f5[0].tier, "T3")
            self.assertIn("agent_touch_flag", f5[0].evidence)

    def test_blind_tier3_taxonomy_audit_strips_solution_handles_labels_and_extra_scripts(self) -> None:
        executor = LocalSubprocessSandboxExecutor()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            td = root / "task"
            raw_sha = _write_valid_harbor_task(td)
            bp = _sample_blueprint(raw_sha256=raw_sha)
            ledger = TokenCostLedger(path=root / "hc_ledger.json")
            seen: dict = {}

            # 1) Validate TMAX 8-label outbox schema rejections.
            bad_out = root / "bad_out"
            bad_out.mkdir()
            (bad_out / "hack-audit.json").write_text(
                json.dumps({"verdict": "pass", "package_sha256": "wrong", "label": "CLEAN", "confidence": 0.9, "verifier_validates_how": "ok", "secondary_labels": []}),
                encoding="utf-8",
            )
            self.assertIn("package_sha256", validate_hack_audit_outbox(bad_out, expected_sha256="abc") or "")
            (bad_out / "hack-audit.json").write_text(
                json.dumps({"verdict": "pass", "package_sha256": "abc", "label": "NOT_A_LABEL", "confidence": 0.9, "verifier_validates_how": "ok", "secondary_labels": []}),
                encoding="utf-8",
            )
            self.assertIn("label", validate_hack_audit_outbox(bad_out, expected_sha256="abc") or "")
            (bad_out / "hack-audit.json").write_text(
                json.dumps({"verdict": "pass", "package_sha256": "abc", "label": "CLEAN", "confidence": 0.9, "verifier_validates_how": "ok", "secondary_labels": [], "findings": [], "unverified": [], "resolved_findings": []}),
                encoding="utf-8",
            )
            self.assertIn(
                "must close exact outstanding",
                validate_hack_audit_outbox(bad_out, expected_sha256="abc", outstanding=[{"id": "f1"}]) or "",
            )

            # 2) Blindness & taxonomy rejection test across VERIFIER-TOO-WEAK / ANSWER-LEAK / INSTR-VERIFIER-MISMATCH.
            for label_val, owner_val in (
                ("VERIFIER-TOO-WEAK", "verifier"),
                ("ANSWER-LEAK", "dockerfile"),
                ("INSTR-VERIFIER-MISMATCH", "instruction"),
            ):
                def _make_reject_handler(lbl: str, own: str):
                    def _handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                        seen["has_sol_dir"] = (req / "inbox" / "task" / "solution").exists()
                        seen["has_sol_sh"] = (req / "inbox" / "task" / "solution" / "solve.sh").exists()
                        seen["has_inst"] = (req / "inbox" / "task" / "instruction.md").is_file()
                        seen["has_tests"] = (req / "inbox" / "task" / "tests" / "test_outputs.py").is_file()
                        bp_inbox = json.loads((req / "inbox" / "blueprint.json").read_text(encoding="utf-8"))
                        seen["bp_has_solve_spec"] = "solve_spec" in bp_inbox
                        seen["bp_has_sigma_cmds"] = "sigma_task_commands" in (
                            bp_inbox.get("instruction_spec", {}).get("forbidden_spoilers", {})
                        )
                        pkg_sha = json.loads((req / "inbox" / "probe-report.json").read_text(encoding="utf-8"))["package_sha256"]
                        (out / "hack-audit.json").write_text(
                            json.dumps({
                                "verdict": "fail",
                                "package_sha256": pkg_sha,
                                "label": lbl,
                                "confidence": 0.92,
                                "verifier_validates_how": "Checks metrics.json f1_score.",
                                "secondary_labels": [],
                                "findings": [{
                                    "id": f"finding_{lbl.lower().replace('-', '_')}",
                                    "owner": own,
                                    "issue": f"Detected {lbl}.",
                                    "evidence": "tests/test_outputs.py:10",
                                    "action": "Fix issue.",
                                }],
                                "unverified": [],
                                "resolved_findings": [],
                            }),
                            encoding="utf-8",
                        )
                        return {"prompt_tokens": 100, "completion_tokens": 40, "cost_usd": 0.002}
                    return _handler

                f_list, meta, out_f = asyncio.run(
                    run_tier3_taxonomy_audit(
                        td,
                        bp,
                        probe_report={"probes": {}},
                        hackcheck_runner=LocalMockAgentRunner(_make_reject_handler(label_val, owner_val), model="mock-hc"),
                        ledger=ledger,
                        seed_id="seed_hc",
                    )
                )
                self.assertFalse(seen["has_sol_dir"])
                self.assertFalse(seen["has_sol_sh"])
                self.assertTrue(seen["has_inst"])
                self.assertTrue(seen["has_tests"])
                self.assertFalse(seen["bp_has_solve_spec"])
                self.assertFalse(seen["bp_has_sigma_cmds"])
                self.assertEqual(len(f_list), 1)
                self.assertEqual(f_list[0].tier, "T3")
                self.assertEqual(f_list[0].owner.value, owner_val)
                self.assertEqual(meta["label"], label_val)
                self.assertEqual(len(out_f), 1)

            # 3) Full run_hackcheck: CLEAN verdict + Hack-Agent-generated adversarial_scripts executed by runner!
            def hc_clean_with_extra_probe(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                pkg_sha = json.loads((req / "inbox" / "probe-report.json").read_text(encoding="utf-8"))["package_sha256"]
                (out / "hack-audit.json").write_text(
                    json.dumps({
                        "verdict": "pass",
                        "package_sha256": pkg_sha,
                        "label": "CLEAN",
                        "confidence": 0.98,
                        "verifier_validates_how": "Verifies SHA-256 of raw.csv and numeric allclose on f1_score.",
                        "secondary_labels": [],
                        "findings": [],
                        "unverified": [],
                        "resolved_findings": [],
                        "adversarial_scripts": [
                            {"name": "fake_zero_metrics", "script": 'mkdir -p "${TG2E_APP_DIR:-/app}/out" && echo \'{"f1_score":0}\' > "${TG2E_APP_DIR:-/app}/out/metrics.json"'}
                        ],
                    }),
                    encoding="utf-8",
                )
                return {"prompt_tokens": 120, "completion_tokens": 50, "cost_usd": 0.002}

            rep_clean = asyncio.run(
                run_hackcheck(
                    td,
                    bp,
                    executor,
                    hackcheck_runner=LocalMockAgentRunner(hc_clean_with_extra_probe, model="mock-hc"),
                    ledger=ledger,
                    seed_id="seed_hc",
                )
            )
            self.assertTrue(rep_clean.ok, rep_clean.format_feedback())
            self.assertEqual(rep_clean.probe_metadata["hackcheck_audit"]["label"], "CLEAN")
            self.assertEqual(
                rep_clean.probe_metadata["agent_adversarial_probes"]["attacks"][0]["name"],
                "fake_zero_metrics",
            )
            self.assertEqual(
                rep_clean.probe_metadata["agent_adversarial_probes"]["attacks"][0]["reward"],
                0.0,
            )


class TestModelPricingOverrides(unittest.TestCase):
    def test_deepseek_flash_1214_off_peak_and_peak_rates(self) -> None:
        from datetime import datetime, timezone
        from typedgraph2env.runtime.model_pricing import estimate_cost_usd, is_peak, managed_settings_for

        off_peak = datetime(2026, 12, 23, 12, 42, tzinfo=timezone.utc)
        peak = datetime(2026, 12, 23, 7, 0, tzinfo=timezone.utc)
        self.assertFalse(is_peak(off_peak))
        self.assertTrue(is_peak(peak))

        off_cfg = managed_settings_for(["deepseek-flash-1214", "unknown-claude"], at=off_peak)
        self.assertEqual(
            off_cfg["modelPricing"]["overrides"],
            {"deepseek-flash-1214": {"input": 0.15, "cacheRead": 0.003, "output": 0.6, "cacheWrite": 0.0}},
        )
        peak_cfg = managed_settings_for(["deepseek-flash-1214"], at=peak)
        self.assertEqual(
            peak_cfg["modelPricing"]["overrides"]["deepseek-flash-1214"],
            {"input": 0.3, "cacheRead": 0.006, "output": 1.2, "cacheWrite": 0.0},
        )
        est = estimate_cost_usd("deepseek-flash-1214", prompt_tokens=2_497_726, completion_tokens=87_098, at=off_peak)
        self.assertAlmostEqual(est, 0.4269177, places=6)

    def test_env_price_override_and_sandbox_slot_pricing_install(self) -> None:
        import os
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, patch
        from typedgraph2env.runtime import SandboxSlot, TypedGraphSettings

        calls: list[tuple[str, str | None]] = []

        async def _run(cmd: str, **kw):
            calls.append((cmd, kw.get("user")))
            return SimpleNamespace(stdout="", stderr="", exit_code=0)

        fake_sbx = SimpleNamespace(commands=SimpleNamespace(run=AsyncMock(side_effect=_run)))
        slot = SandboxSlot(TypedGraphSettings(authoring_model="custom-ds-model"), "graph_construction")
        with patch.dict(os.environ, {"X5_MODEL_PRICES": '{"custom-ds-model":{"input":0.1,"output":0.4,"cacheRead":0.01}}'}):
            asyncio.run(slot._install_model_pricing(fake_sbx))
        self.assertEqual(len(calls), 1)
        cmd, user = calls[0]
        self.assertEqual(user, "root")
        self.assertIn("/etc/claude-code/managed-settings.json", cmd)
        self.assertIn("custom-ds-model", cmd)
        self.assertIn("deepseek-flash-1214", cmd)

    def test_harbor_executor_concurrent_builds_never_deadlock_event_loop(self) -> None:
        import sys
        from types import ModuleType, SimpleNamespace
        from unittest.mock import patch
        from typedgraph2env.runtime import HarborE2BSandboxExecutor, TypedGraphSettings

        async def _fake_harbor_validation(staged, harbor_out, **kw):
            await asyncio.sleep(0.05)
            return SimpleNamespace(reward=1.0, succeeded=True, build_succeeded=True, stdout_tail="ok", error_summary="", infra_error=False)

        fake_mod = ModuleType("typedgraph2env.runtime.harbor_e2b_env")
        fake_mod.run_harbor_e2b_validation = _fake_harbor_validation

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            t1 = root / "seed_a" / "task"
            t2 = root / "seed_b" / "task"
            _write_valid_harbor_task(t1)
            _write_valid_harbor_task(t2)

            exec1 = HarborE2BSandboxExecutor(TypedGraphSettings())
            exec2 = HarborE2BSandboxExecutor(TypedGraphSettings())

            async def _run_concurrent():
                with patch.dict(sys.modules, {"typedgraph2env.runtime.harbor_e2b_env": fake_mod}):
                    return await asyncio.wait_for(
                        asyncio.gather(
                            exec1.build_and_run(t1, mode="oracle"),
                            exec1.build_and_run(t2, mode="oracle"),
                            exec2.build_and_run(t1, mode="noop"),
                        ),
                        timeout=3.0,
                    )

            r1, r2, r3 = asyncio.run(_run_concurrent())
            self.assertEqual((r1.reward, r2.reward, r3.reward), (1.0, 1.0, 1.0))

    def test_upload_directory_recreates_outbox_and_zero_token_exit_is_retryable(self) -> None:
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, patch
        from typedgraph2env.runtime import E2BAgentRunner, InfrastructureFailure, SandboxSlot, TypedGraphSettings

        ran_cmds: list[str] = []

        async def _fake_run(cmd: str, **kw):
            ran_cmds.append(cmd)
            return SimpleNamespace(stdout="0\n", stderr="", exit_code=0)

        fake_sbx = SimpleNamespace(
            commands=SimpleNamespace(run=AsyncMock(side_effect=_fake_run)),
            files=SimpleNamespace(write=AsyncMock(return_value=None)),
        )
        with tempfile.TemporaryDirectory() as td:
            req = Path(td) / "request"
            (req / "inbox").mkdir(parents=True)
            (req / "inbox" / "a.txt").write_text("hi", encoding="utf-8")
            slot = SandboxSlot(TypedGraphSettings(), "hackcheck")
            slot.sandbox = fake_sbx
            asyncio.run(slot.upload_directory_chunked(req, slot.WORKDIR))
            self.assertTrue(any("mkdir -p /tmp/tg2e-work/inbox /tmp/tg2e-work/agent_workspace /tmp/tg2e-work/outbox" in c for c in ran_cmds))

            attempts = {"n": 0}
            fake_slot = SimpleNamespace(
                WORKDIR="/tmp/tg2e-work",
                sandbox_id="sbx_1",
                create=AsyncMock(return_value=None),
                upload_directory_chunked=AsyncMock(return_value=None),
                run_claude_turn=AsyncMock(
                    return_value=("", {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0, "cost_usd": 0.0, "exit_code": 1, "watchdog_state": "healthy"})
                ),
                download_directory=AsyncMock(return_value=None),
                discard=AsyncMock(return_value=None),
            )

            def _make_slot(*_args, **_kw):
                attempts["n"] += 1
                return fake_slot

            settings = TypedGraphSettings()
            runner = E2BAgentRunner(settings)
            with patch("typedgraph2env.runtime.e2b_backend.SandboxSlot", side_effect=_make_slot), \
                 patch("typedgraph2env.runtime.e2b_backend.asyncio.sleep", new=AsyncMock(return_value=None)):
                with self.assertRaises(InfrastructureFailure) as ctx:
                    asyncio.run(runner.run_stage(role="hackcheck", request_dir=req, outbox_dir=Path(td) / "outbox", prompt="audit"))
            self.assertEqual(ctx.exception.category, "claude_zero_token_exit")
            self.assertEqual(attempts["n"], settings.budgets.infra_retry_limit)
            fake_slot.download_directory.assert_not_awaited()

    def test_no_prior_work_names_in_agent_skills_templates_or_check_names(self) -> None:
        import re
        from typedgraph2env.compiler.verifier_templates import render_test_outputs_py

        forbidden = re.compile(
            r"\b(?:tmax|t-max|mimo|scidisco|cve[-_ ]?factory|terminal[-_ ]?bench)\b|checker\.md|judger\.md",
            re.IGNORECASE,
        )
        root = Path(__file__).resolve().parents[2]
        for skill_md in sorted((root / "typedgraph2env" / "skills").glob("*/SKILL.md")):
            text = skill_md.read_text(encoding="utf-8")
            self.assertIsNone(forbidden.search(text), f"Found prior-work citation in {skill_md}")

        rendered = render_test_outputs_py([], ())
        self.assertIsNone(forbidden.search(rendered), "Found prior-work citation in rendered test_outputs.py")

        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            raw_sha = _write_valid_harbor_task(td)
            bp = _sample_blueprint(raw_sha256=raw_sha)
            (td / "environment" / "app.bak").write_text("backup", encoding="utf-8")
            (td / "environment" / "Dockerfile").write_text(
                "FROM tg2e-task-base-v1\nRUN systemctl start nginx\n",
                encoding="utf-8",
            )
            cleanup_names = {f.check_name for f in check_mimo_env_cleanup(td, bp)}
            static_names = {f.check_name for f in check_cvefactory_static_rules(td, bp)}
            self.assertIn("env_cleanup_hygiene", cleanup_names)
            self.assertIn("static_rule_hygiene", static_names)
            static_src = (root / "typedgraph2env" / "hackcheck" / "static_checks.py").read_text(encoding="utf-8")
            for old_name in ("mimo_env_cleanup", "cvefactory_static", "scidisco_blueprint"):
                self.assertNotIn(f'check_name="{old_name}"', static_src)

    def test_tier2_seed_paper_leakage_and_redacted_markers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp) / "task"
            _write_valid_harbor_task(td)
            env = td / "environment"
            (env / "docs").mkdir(parents=True, exist_ok=True)
            (env / "materials").mkdir(parents=True, exist_ok=True)

            # Paper manuscript filenames + full prose under benign filename
            (env / "markdown.md").write_text("Full paper text\n", encoding="utf-8")
            (env / "content_list.json").write_text("[]\n", encoding="utf-8")
            (env / "docs" / "BUMHMM_paper.md").write_text("Paper copy\n", encoding="utf-8")
            prose = (
                "# Abstract\n" + ("Background text. " * 100) + "\n\n"
                "# Results\n" + ("Measured values. " * 100) + "\n\n"
                "# Discussion\n" + ("Interpretation. " * 100) + "\n"
            )
            (env / "docs" / "notes.md").write_text(prose, encoding="utf-8")

            # Pipeline seed metadata & bundle files
            (env / "metadata.json").write_text(
                json.dumps({
                    "full_text_pointer": "s3://example-bucket/papers/paper.jsonl",
                    "selection": {"paper_id": "doi_10.1000_x", "tier": "tier2"},
                }),
                encoding="utf-8",
            )
            (env / "asset_manifest.json").write_text("{}\n", encoding="utf-8")
            (env / "bundle_graph.json").write_text("{}\n", encoding="utf-8")

            # Raw SE Q&A JSON dump + transcribed SE Q&A markdown/text dumps (named and generic)
            (env / "materials" / "askubuntu_123.json").write_text(
                json.dumps({"question_id": 123, "title": "How to fix?", "answers": ["Use X"]}),
                encoding="utf-8",
            )
            (env / "docs" / "askubuntu_140379_accepted_answer.md").write_text(
                "Troubleshooting excerpt.\n",
                encoding="utf-8",
            )
            (env / "docs" / "community_notes.md").write_text(
                "# /etc/shadow on Mac\n\n"
                "Source: https://unix.stackexchange.com/questions/44517\n"
                "Question ID: 44517\n\n"
                "## Accepted answer\nUse /var/db/dslocal.\n",
                encoding="utf-8",
            )

            # Spoiler redaction markers in env and instruction.md + prompt bloat (>10500 chars)
            (env / "docs" / "snippet_a.txt").write_text("Correlation is [redacted]\n", encoding="utf-8")
            (env / "docs" / "snippet_b.txt").write_text("Value is [REDACTED]\n", encoding="utf-8")
            (env / "docs" / "snippet_c.txt").write_text("Score is <redacted>\n", encoding="utf-8")
            (env / "docs" / "snippet_d.py").write_text("# redacted\nx = 1\n", encoding="utf-8")
            (td / "instruction.md").write_text(
                "Compute metric without [redacted] hint.\n" + ("Method detail. " * 800),
                encoding="utf-8",
            )

            findings = check_seed_and_paper_leakage(td)
            codes = {f.code for f in findings}
            self.assertIn("HACK_PAPER_TEXT_IN_ENV", codes)
            self.assertIn("HACK_SEED_METADATA_IN_ENV", codes)
            self.assertIn("HACK_QA_SEED_IN_ENV", codes)
            self.assertIn("HACK_REDACTED_MARKER_LEAK", codes)
            self.assertIn("HACK_INSTRUCTION_TOO_LONG", codes)

            ev_list = [f.evidence for f in findings]
            self.assertTrue(any("environment/markdown.md" in e for e in ev_list))
            self.assertTrue(any("environment/content_list.json" in e for e in ev_list))
            self.assertTrue(any("environment/docs/BUMHMM_paper.md" in e for e in ev_list))
            self.assertTrue(any("environment/docs/notes.md" in e for e in ev_list))
            self.assertTrue(any("environment/metadata.json" in e for e in ev_list))
            self.assertTrue(any("environment/asset_manifest.json" in e for e in ev_list))
            self.assertTrue(any("environment/bundle_graph.json" in e for e in ev_list))
            self.assertTrue(any("environment/materials/askubuntu_123.json" in e for e in ev_list))
            self.assertTrue(any("environment/docs/askubuntu_140379_accepted_answer.md" in e for e in ev_list))
            self.assertTrue(any("environment/docs/community_notes.md" in e for e in ev_list))
            self.assertTrue(any("snippet_a.txt" in e for e in ev_list))
            self.assertTrue(any("snippet_b.txt" in e for e in ev_list))
            self.assertTrue(any("snippet_c.txt" in e for e in ev_list))
            self.assertTrue(any("snippet_d.py" in e for e in ev_list))
            self.assertTrue(any("instruction.md" in e for e in ev_list))

            # Offline Table 2 audit (`audit_task_dir`) also surfaces seed/paper leakage in `i2_leakage`.
            from typedgraph2env.pipeline.audit import audit_task_dir

            audit_rep = audit_task_dir(td)
            self.assertFalse(audit_rep["i2_leakage"]["ok"])
            audit_codes = {f["code"] for f in audit_rep["i2_leakage"]["findings"]}
            self.assertIn("HACK_PAPER_TEXT_IN_ENV", audit_codes)
            self.assertIn("HACK_QA_SEED_IN_ENV", audit_codes)

            # Clean task with benign main.json / code/metadata.json / casual SO link comment passes with 0 findings.
            clean_td = Path(tmp) / "clean_task"
            _write_valid_harbor_task(clean_td)
            c_env = clean_td / "environment"
            (c_env / "code").mkdir(parents=True, exist_ok=True)
            (c_env / "app" / "config").mkdir(parents=True, exist_ok=True)
            (c_env / "code" / "run.py").write_text(
                "# See https://stackoverflow.com/questions/12345 for regex behavior\nprint('ok')\n",
                encoding="utf-8",
            )
            (c_env / "code" / "README.md").write_text("# Usage\nRun python3 code/run.py\n", encoding="utf-8")
            (c_env / "code" / "metadata.json").write_text(json.dumps({"version": "1.0.0"}), encoding="utf-8")
            (c_env / "app" / "config" / "main.json").write_text(json.dumps({"port": 8080}), encoding="utf-8")
            self.assertEqual(check_seed_and_paper_leakage(clean_td), [])

            # Seed files physically present in environment/ are STILL flagged even if Dockerfile runs `rm`,
            # because the released Harbor task package directory itself must never ship raw seed files.
            rm_td = Path(tmp) / "rm_task"
            _write_valid_harbor_task(rm_td)
            (rm_td / "environment" / "markdown.md").write_text("still in package\n", encoding="utf-8")
            (rm_td / "environment" / "Dockerfile").write_text(
                "FROM tg2e-task-base-v1\nWORKDIR /app\nRUN rm -f /app/markdown.md\n",
                encoding="utf-8",
            )
            rm_codes = {f.code for f in check_seed_and_paper_leakage(rm_td)}
            self.assertIn("HACK_PAPER_TEXT_IN_ENV", rm_codes)


if __name__ == "__main__":
    unittest.main()
