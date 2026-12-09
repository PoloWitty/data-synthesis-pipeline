import asyncio
import importlib.util
import json
import os
import tempfile
import types
import unittest
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.observability.dashboard import create_app, managed_root, run_stages, snapshots
from pipeline_runner.backends.e2b import AgentWatchdog, E2BStage
from pipeline_runner.observability.harbor_archive import _stage_workflow_transcripts, archive
from pipeline_runner.observability.observe import RunObserver, now
from pipeline_runner.pipeline import AUDIT, BLIND_SOLVE, BUILD, QUALIFY, RECONCILE, VERIFY, Pipeline
from pipeline_runner.runtime.sandbox import BUILD_SANDBOX, HACK_CHECK_SANDBOX
from pipeline_runner.runtime.failures import InfrastructureFailure, report_issue

from pipeline_runner.tests.test_pipeline import FakeBackend, GATES, use_test_skills


class DashboardRootTest(unittest.TestCase):
    def test_managed_batch_root_uses_workspace_layout(self):
        with tempfile.TemporaryDirectory() as td:
            workspace = Path(td) / "agent_workspace"
            observability = workspace / "intermediates" / "batch-1" / "observability"
            observability.mkdir(parents=True)
            self.assertEqual(managed_root(workspace, "batch-1"), observability)
            with self.assertRaisesRegex(ValueError, "no observability directory"):
                managed_root(workspace, "batch-2")
            with self.assertRaisesRegex(ValueError, "Invalid batch name"):
                managed_root(workspace, "../batch-1")


class RunStagesTest(unittest.TestCase):
    def test_stage_log_includes_calibration_with_mean(self):
        with tempfile.TemporaryDirectory() as td:
            batch = Path(td)
            private = batch / "paper-1-x5-1" / "private"
            private.mkdir(parents=True)
            (private / "events.json").write_text(json.dumps({"events": [
                {"stage": "data-qualification", "state": "accept", "outer": None,
                 "inner": None, "calibration_round": None, "sandbox": "vm-1"},
                {"stage": "difficulty-calibration", "state": "fail", "outer": None,
                 "inner": None, "calibration_round": 1},
            ]}), encoding="utf-8")
            calibration = private / "calibration"
            calibration.mkdir()
            (calibration / "report.json").write_text(json.dumps({
                "verdict": "fail", "reason": "mean_above_band", "mean_reward": 1.0,
                "rewards": [1.0, 1.0, 1.0, 1.0, 1.0],
                "job": {"seconds": 812.3},
                "trials": [
                    {"index": index, "reward": 1.0, "valid": True, "exception_type": None,
                     "trace": {"steps": 8}, "answer": [{"path": "app/answer.json", "content": "x" * 10000}]}
                    for index in range(1, 6)
                ],
            }), encoding="utf-8")
            rows = run_stages(batch, {"paper_id": "paper-1", "capability": "x5-1"})
            self.assertEqual([row["stage"] for row in rows],
                             ["data-qualification", "difficulty-calibration"])
            self.assertEqual(rows[1]["mean_reward"], 1.0)
            self.assertEqual(rows[1]["reason"], "mean_above_band")
            self.assertEqual(rows[0]["sandbox"], "vm-1")
            self.assertIsNone(rows[1]["sandbox"])
            self.assertEqual(rows[1]["rewards"], [1.0] * 5)
            self.assertEqual(rows[1]["duration_sec"], 812.3)
            self.assertEqual(rows[1]["trials"], [
                {"index": index, "reward": 1.0, "valid": True, "exception_type": None}
                for index in range(1, 6)
            ])
            self.assertNotIn("trace", json.dumps(rows[1]))
            self.assertNotIn("answer", json.dumps(rows[1]))
            self.assertEqual(run_stages(batch, {"paper_id": "missing", "capability": "x5-1"}), [])

    def test_stage_log_keeps_checkpoint_origin_for_reused_rows(self):
        with tempfile.TemporaryDirectory() as td:
            batch = Path(td)
            private = batch / "paper-1-x5-1" / "private"
            private.mkdir(parents=True)
            (private / "events.json").write_text(json.dumps({"events": [{
                "stage": "task-construction", "state": "ready", "outer": 1, "inner": 1,
                "calibration_round": 1, "sandbox": "build-vm",
                "origin_run_id": "a" * 32, "origin_execution": "02-task-construction",
                "origin_trial": "02-task-construction", "trace_status": "available",
                "duration_sec": 1800.5,
            }]}), encoding="utf-8")
            [row] = run_stages(batch, {"paper_id": "paper-1", "capability": "x5-1"})
            self.assertEqual(row["sandbox"], "build-vm")
            self.assertEqual(row["origin_run_id"], "a" * 32)
            self.assertEqual(row["origin_execution"], "02-task-construction")
            self.assertEqual(row["origin_trial"], "02-task-construction")
            self.assertEqual(row["trace_status"], "available")
            self.assertEqual(row["duration_sec"], 1800.5)

    def test_later_calibration_report_is_read_from_nested_directory(self):
        with tempfile.TemporaryDirectory() as td:
            batch = Path(td)
            private = batch / "paper-1-x5-1" / "private"
            (private / "calibration-2" / "calibration").mkdir(parents=True)
            (private / "events.json").write_text(json.dumps({"events": [
                {"stage": "difficulty-calibration", "state": "pass", "outer": None,
                 "inner": None, "calibration_round": 2},
            ]}), encoding="utf-8")
            (private / "calibration-2" / "calibration" / "report.json").write_text(json.dumps({
                "verdict": "pass", "reason": "calibration_passed", "mean_reward": 0.75,
                "rewards": [0.7, 0.8, 0.75, 0.75, 0.75],
                "trials": [{"index": index, "reward": 0.75, "valid": True} for index in range(1, 6)],
            }), encoding="utf-8")
            [row] = run_stages(batch, {"paper_id": "paper-1", "capability": "x5-1"})
            self.assertEqual(row["mean_reward"], 0.75)
            self.assertEqual(row["rewards"], [0.7, 0.8, 0.75, 0.75, 0.75])
            self.assertEqual(len(row["trials"]), 5)


class SegmentSnapshotTest(unittest.TestCase):
    def test_resume_segments_are_indexed_and_linked_to_reused_stages(self):
        with tempfile.TemporaryDirectory() as td:
            batch = Path(td)
            state = batch / "observability" / "state"
            state.mkdir(parents=True)
            private = batch / "paper-1-x5-1" / "private"
            private.mkdir(parents=True)
            first, second = "a" * 32, "b" * 32
            common = {"paper_id": "paper-1", "capability": "x5-1", "events": []}
            (state / f"{first}.json").write_text(json.dumps({
                **common, "run_id": first, "status": "error",
                "started_at": "2026-11-30T01:00:00+00:00",
                "heartbeat_at": "2026-11-30T01:10:00+00:00",
            }), encoding="utf-8")
            (state / f"{second}.json").write_text(json.dumps({
                **common, "run_id": second, "status": "running",
                "started_at": "2026-11-30T02:00:00+00:00",
                "heartbeat_at": datetime.now(UTC).isoformat(),
            }), encoding="utf-8")
            (private / "events.json").write_text(json.dumps({"events": [{
                "stage": "data-qualification", "state": "accept", "outer": None,
                "inner": None, "calibration_round": None, "sandbox": "vm-0",
                "origin_run_id": first, "origin_execution": "01-data-qualification",
                "duration_sec": 60.0,
            }]}), encoding="utf-8")

            runs = {run["run_id"]: run for run in snapshots(batch / "observability")}

            self.assertEqual(runs[first]["segment_index"], 1)
            self.assertEqual(runs[second]["segment_index"], 2)
            self.assertEqual(runs[first]["stages"][0]["origin_segment"], 1)
            self.assertEqual(runs[second]["stages"][0]["origin_segment"], 1)


class HarborArchiveTest(unittest.TestCase):
    def test_staged_copies_are_removed_after_conversion_error(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            subagents = root / "sessions/projects/-work/session/subagents"
            source = subagents / "workflows/review/agent-check.jsonl"
            source.parent.mkdir(parents=True)
            source.write_bytes(b"native bytes\n")
            with self.assertRaisesRegex(ValueError, "conversion error"):
                with _stage_workflow_transcripts(root):
                    self.assertEqual([p.read_bytes() for p in subagents.glob("*.jsonl")],
                                     [b"native bytes\n"])
                    raise ValueError("conversion error")
            self.assertEqual(list(subagents.glob("*.jsonl")), [])
            self.assertEqual(source.read_bytes(), b"native bytes\n")


class JournalTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        use_test_skills(self)

    async def test_cleanup_warning_does_not_replace_qualification_verdict(self):
        class Backend(FakeBackend):
            @asynccontextmanager
            async def authoring_session(self, private):
                async with super().authoring_session(private) as authoring:
                    yield authoring
                    report_issue("sandbox_cleanup_failed", InfrastructureFailure.wrap(
                        "sandbox.kill", ConnectionError("provider details"), sandbox=authoring.id,
                    ))

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = root / "paper"
            paper.mkdir()
            (paper / "fixture.txt").write_text("Harmless fixture.")
            backend = Backend(self, decision="reject")
            backend.assertions = dict.fromkeys(backend.assertions, lambda _: None)
            runner = Pipeline(backend, AsyncMock(), **GATES)
            result = await runner.run(capability="x5-1", paper=paper, paper_id="fixture", run_dir=root / "run")
            self.assertEqual(result["reason"], "qualification_reject")
            [warning] = result["infrastructure_warnings"]
            self.assertEqual(warning["operation"], "sandbox.kill")
            self.assertNotIn("provider details", json.dumps(result))

    async def test_loki_spool_uses_allowlist_and_preserves_private_local_journal(self):
        with tempfile.TemporaryDirectory() as td:
            obs = RunObserver(Path(td), "x5-1", "private paper identifier")
            obs.event("rpc_failed", operation="sandbox.set_timeout", component="e2b",
                      error_type="RemoteProtocolError", request_id="req-123",
                      headers={"Authorization": "sensitive"}, detail="private fault description",
                      paper_id="private paper identifier")
            spool = obs.root / "loki" / f"{obs.id}.jsonl"
            self.assertEqual(spool.stat().st_mode & 0o777, 0o600)
            text = spool.read_text()
            self.assertNotIn("private", text)
            self.assertNotIn("sensitive", text)
            row = json.loads(text.splitlines()[-1])
            self.assertEqual(row["operation"], "sandbox.set_timeout")
            self.assertEqual(row["request_id"], "req-123")
            self.assertEqual(row["run_id"], obs.id)
            self.assertIn("private fault description", obs.journal.read_text())

    async def test_loki_spool_failure_does_not_block_local_result(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "loki").touch()
            obs = RunObserver(root, "x5-1", "fixture")
            obs.finish("failed", "qualification_reject")
            self.assertEqual(snapshots(root)[0]["reason"], "qualification_reject")

    async def test_pipeline_deadline_persists_timeout_and_closes_context(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = root / "paper"
            paper.mkdir()
            (paper / "paper.txt").write_text("Harmless test data.")
            backend = FakeBackend(self)

            async def slow_stage(*args, **kwargs):
                await asyncio.Event().wait()

            runner = Pipeline(backend, AsyncMock(), observability=root / "obs", run_timeout=0.1, **GATES)
            with patch.object(runner, "_execute_stage", side_effect=slow_stage):
                result = await runner.run(capability="x5-1", paper=paper, paper_id="test", run_dir=root / "run")
            self.assertEqual(result["reason"], "run_timeout")
            [run] = snapshots(root / "obs")
            self.assertEqual(run["run_id"], result["run_id"])
            self.assertEqual(run["status"], "error")
            self.assertEqual(run["executions"][0]["status"], "cancelled")
            self.assertFalse((root / "run/task").exists())
            self.assertCountEqual(backend.opened, backend.closed)
            journal = root / "obs/state" / f"{run['run_id']}.jsonl"
            events = [json.loads(line)["event"] for line in journal.read_text().splitlines()]
            self.assertEqual(events[0], "run_started")
            self.assertIn("execution_started", events)
            self.assertEqual(events[-1], "run_finished")

    async def test_deadline_during_final_teardown_does_not_publish_audited_task(self):
        class Backend(FakeBackend):
            @asynccontextmanager
            async def authoring_session(self, private):
                async with super().authoring_session(private) as authoring:
                    yield authoring
                    await asyncio.Event().wait()

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = root / "paper"
            paper.mkdir()
            (paper / "fixture.txt").write_text("Harmless fixture.")
            backend = Backend(self)
            runner = Pipeline(backend, AsyncMock(), run_timeout=0.5, **GATES)
            result = await runner.run(capability="x5-1", paper=paper, paper_id="fixture", run_dir=root / "run")
            self.assertEqual(result["reason"], "run_timeout")
            self.assertIn("reward-hack-audit", [call[0] for call in backend.calls])
            self.assertFalse((root / "run/task").exists())
            self.assertCountEqual(backend.opened, backend.closed)

    async def test_sandbox_lifecycle_names_do_not_replace_business_stage_ids(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = root / "paper"
            paper.mkdir()
            (paper / "fixture.txt").write_text("Harmless fixture.")
            backend = FakeBackend(self)
            runner = Pipeline(backend, AsyncMock(), observability=root / "obs", **GATES)
            result = await runner.run(capability="x5-1", paper=paper, paper_id="fixture", run_dir=root / "run")
            self.assertEqual(result["status"], "passed")
            journal = root / "obs/state" / f"{result['run_id']}.jsonl"
            events = [json.loads(line) for line in journal.read_text().splitlines()]
            self.assertEqual(
                {event["stage"] for event in events if event["event"] == "sandbox_starting"},
                {BUILD_SANDBOX, HACK_CHECK_SANDBOX},
            )
            self.assertEqual(
                {event["stage"] for event in events if event["event"] == "execution_started"},
                {QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT},
            )

    async def test_stale_controller_only_if_running(self):
        with tempfile.TemporaryDirectory() as td:
            obs = RunObserver(Path(td), "x5-2", "test")
            old = (datetime.now(UTC) - timedelta(minutes=2)).isoformat()
            obs.state["heartbeat_at"] = old
            obs.snapshot.write_text(json.dumps(obs.state))
            self.assertEqual(snapshots(obs.root)[0]["status"], "runner_stale")
            obs.finish("passed", "audit_passed")
            obs.state["heartbeat_at"] = old
            obs.snapshot.write_text(json.dumps(obs.state))
            self.assertEqual(snapshots(obs.root)[0]["status"], "passed")

    async def test_load_existing_run_for_resume(self):
        with tempfile.TemporaryDirectory() as td:
            obs = RunObserver(Path(td), "x5-1", "paper")
            obs.finish("failed", "stage_timeout")
            loaded = RunObserver.load(Path(td), obs.id)
            self.assertEqual(loaded.id, obs.id)
            self.assertEqual(loaded.state["status"], "failed")
            loaded.finish("passed", "audit_passed")
            self.assertEqual(snapshots(loaded.root)[0]["status"], "passed")

    async def test_agent_idle_probe_and_recovery_do_not_export_content(self):
        env = types.SimpleNamespace(sandbox=types.SimpleNamespace(commands=types.SimpleNamespace(
            list=AsyncMock(return_value=[
                types.SimpleNamespace(cwd="/work", args=["claude --output-format=stream-json"]),
            ]),
        )))
        seen = []
        probed = asyncio.Event()

        def publish(event, **values):
            seen.append((event, values))
            if event == "watchdog_probe":
                probed.set()

        execution = {}
        watcher = AgentWatchdog(env, "/work", 0.01, publish, execution)
        task = asyncio.create_task(watcher.monitor())
        try:
            await asyncio.wait_for(probed.wait(), 2)
            self.assertIn(("agent_idle", {"watchdog": "suspected_stall"}), seen)
            self.assertIn(("watchdog_probe", {"probe": "command_running"}), seen)
            watcher.feed('{"type":"assis')
            watcher.feed('tant","message":"private fixture text"}\n')
            self.assertEqual(execution["last_signal"], "assistant")
            self.assertEqual(seen[-1], ("agent_progress", {"watchdog": "healthy", "probe": None}))
            self.assertNotIn("private fixture text", repr(seen) + repr(execution))
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_stage_timeout_attempts_partial_export(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            obs = RunObserver(root, "x5-1", "fixture")
            item = obs.start("data-qualification", "fixture-vm", None, None)
            stage = E2BStage(
                types.SimpleNamespace(
                    sandbox=types.SimpleNamespace(sandbox_id="fixture-vm"),
                    exec=AsyncMock(return_value=types.SimpleNamespace(return_code=0)),
                ),
                object(), object, "/work", 0.01,
            )

            async def stall(*args):
                item["agent_started_at"] = now()
                await asyncio.Event().wait()

            with patch.object(stage, "_run", side_effect=stall), patch.object(stage, "_archive", return_value=True) as save:
                with self.assertRaises(TimeoutError):
                    await stage.run(root, root / "response", "", observer=obs, execution=item)
            save.assert_awaited_once()
            self.assertEqual(save.await_args.args[-1], "TimeoutError")
            self.assertEqual(item["trace_status"], "partial")
            self.assertEqual(item["trial"], item["id"])


@unittest.skipUnless(importlib.util.find_spec("harbor"), "Harbor not installed in this Python")
class HarborViewerTest(unittest.TestCase):
    def test_real_converter_and_viewer_routes(self):
        from fastapi.testclient import TestClient
        from harbor.agents.installed.claude_code import ClaudeCode
        from harbor.models.agent.context import AgentContext
        from harbor.models.trajectories import Trajectory
        from harbor.viewer.scanner import JobScanner

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            obs = RunObserver(root, "x5-1", "fixture")
            execution = obs.start("data-qualification", "fixture-vm", None, None)
            execution.update(finished_at=now(), input_sha256="1" * 64,
                             skills=[".claude/skills/x5-1-data-qualification"])
            native = root / "native"
            project = native / "sessions/projects/-app"
            project.mkdir(parents=True)
            records = [
                {"type": "user", "message": {"role": "user", "content": "Compute an ordinary mean."}},
                {"type": "assistant", "message": {
                    "id": "fixture-message", "role": "assistant", "model": "claude-sonnet-5",
                    "content": [{"type": "text", "text": "A local fixture: not-a-real-token-123."}],
                    "usage": {"input_tokens": 12, "output_tokens": 8},
                }},
            ]
            (project / "fixture.jsonl").write_text("".join(
                json.dumps({"uuid": str(n), "sessionId": "fixture-session", "timestamp": now(),
                            "version": "2.1.200", **record}) + "\n"
                for n, record in enumerate(records)
            ))
            subagents = project / "fixture/subagents"
            for relative, agent_id in (
                ("agent-reused.jsonl", "ordinary"),
                ("workflows/first/agent-reused.jsonl", "workflow-first"),
                ("workflows/second/agent-reused.jsonl", "workflow-second"),
            ):
                transcript = subagents / relative
                transcript.parent.mkdir(parents=True, exist_ok=True)
                transcript.write_text(json.dumps({
                    "uuid": agent_id, "sessionId": "fixture-session", "timestamp": now(),
                    "version": "2.1.330", "type": "assistant", "agentId": agent_id, "isSidechain": True,
                    "message": {
                        "id": agent_id, "role": "assistant", "model": "claude-sonnet-5",
                        "content": [{"type": "text", "text": f"{agent_id}: not-a-real-token-123."}],
                    },
                }) + "\n")
            raw_files = {p.relative_to(native): p.read_bytes() for p in native.rglob("*.jsonl")}
            agent = ClaudeCode(logs_dir=native, model_name="anthropic/claude-sonnet-5", skip_install=True)
            with patch.dict(os.environ, {"ANTHROPIC_API_KEY": "not-a-real-token-123",
                                         "LITELLM_LOCAL_MODEL_COST_MAP": "True"}):
                self.assertTrue(archive(obs, execution, agent, AgentContext(), native, None))
            self.assertEqual({p.relative_to(native): p.read_bytes() for p in native.rglob("*.jsonl")}, raw_files)
            config = json.loads((root / "jobs" / obs.id / execution["id"] / "config.json").read_text())
            self.assertEqual(config["agent"]["skills"], [".claude/skills/x5-1-data-qualification"])
            obs.update(execution, "execution_finished", status="completed", trial=execution["id"])
            with TestClient(create_app(root), base_url="http://localhost") as client:
                self.assertEqual(client.get("/").url.path, "/x5")
                data = client.get("/api/x5/runs").json()
                self.assertEqual(data["runs"][0]["executions"][0]["trial"], execution["id"])
                path = f"/jobs/{obs.id}/trials/{execution['id']}"
                self.assertEqual(client.get(path).status_code, 200)
                self.assertEqual(client.get(f"/api{path}").status_code, 200)
                atif = client.get(f"/api{path}/trajectory")
                self.assertEqual(atif.status_code, 200)
                self.assertNotIn("not-a-real-token-123", atif.text)
                trajectory = Trajectory.model_validate(atif.json())
                self.assertRegex(trajectory.schema_version, r"^ATIF-v")
                self.assertEqual(len(trajectory.steps), 5)
                self.assertEqual({step.extra["agent_id"] for step in trajectory.steps
                                  if step.extra and step.extra.get("is_sidechain")},
                                 {"ordinary", "workflow-first", "workflow-second"})
                self.assertEqual(client.delete(f"/api/jobs/{obs.id}").status_code, 405)
                self.assertEqual(client.get("/api/x5/runs", headers={"host": "other.example"}).status_code, 400)
            with (project / "fixture.jsonl").open("a") as stream:
                stream.write(json.dumps({
                    "uuid": "repair", "sessionId": "fixture-session", "timestamp": now(),
                    "version": "2.1.200", "type": "user",
                    "message": {"role": "user", "content": "Correct the JSON handoff."},
                }) + "\n")
            with patch.dict(os.environ, {"LITELLM_LOCAL_MODEL_COST_MAP": "True"}):
                self.assertTrue(archive(obs, execution, agent, AgentContext(), native, None, update=True))
            job = root / "jobs" / obs.id
            self.assertEqual(json.loads((job / "result.json").read_text())["n_total_trials"], 1)
            self.assertIn("Correct the JSON handoff.", (job / execution["id"] / "agent/trajectory.json").read_text())
            self.assertEqual(JobScanner(root / "jobs").list_trials(obs.id), [execution["id"]])
