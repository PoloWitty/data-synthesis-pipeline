"""Comprehensive offline tests for zero-long-HTTP polling, AgentWatchdog, control plane, trace sync, and dashboard."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from typedgraph2env.compiler import (
    CapabilityHyperedge,
    CarrierSpan,
    DirectedLockKeyHypergraph,
    EntityNode,
    OutputContract,
    ReadonlyInputSpec,
    TestCondition,
    VerifierSpec,
)
from typedgraph2env.control import (
    BatchController,
    ControlError,
    control_resources,
)
from typedgraph2env.observability import (
    DEFAULT_MAX_BYTES,
    LocalTraceReader,
    PipelineRunTracker,
    archive_execution_trace,
    build_runs_payload,
    create_app,
    normalize_jobs_root_for_harbor,
    is_allowed_trace_path,
    load_run_snapshots,
    parse_find_output,
    run_trace_sync_loop,
    sync_traces_once,
)
from typedgraph2env.pipeline import (
    AblationMode,
    TypedGraphOrchestrator,
    attach_bundle_to_seed,
    load_manifest,
    load_seed,
    stage_seed_for_agent,
)
from typedgraph2env.runtime import (
    SEED_PLAN_FILENAME,
    TERMINAL_BENCH_CANARY_GUID,
    AgentTurnTimeoutError,
    AgentWatchdog,
    InfrastructureFailure,
    LocalMockAgentRunner,
    LocalSubprocessSandboxExecutor,
    MountedNFSHandoff,
    SandboxSlot,
    StageResult,
    TypedGraphSettings,
    build_worker_nfs_seed_pull_script,
    sync_seed_pool_to_e2b_nfs,
)
from typedgraph2env.runtime.nfs_storage import _HANDOFF_COPY_GUEST, _HANDOFF_READ_GUEST, _WORKER_SEED_COPY_GUEST

TEST_NFS_SOURCE = "192.0.2.10:/exports/tg2e-test"


class _FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> None:
        self.t += dt


class _FakeHandle:
    def __init__(self, pid: int = 12345) -> None:
        self.pid = pid
        self.wait_called = False

    async def wait(self):
        self.wait_called = True
        raise AssertionError("handle.wait() must NEVER be called in poll_mode=True")


class _FakePollingSandbox:
    def __init__(self, responses: list[str | Exception], *, probe_out: str = "command_running") -> None:
        self._responses = list(responses)
        self._probe_out = probe_out
        self.calls: list[str] = []
        self.killed_pid = False
        self.files = self

    async def write(self, path: str, data: bytes, **kwargs) -> None:
        return None

    async def read(self, path: str, **kwargs) -> bytes:
        return b""

    @property
    def commands(self):
        return self

    async def run(self, cmd: str, **kwargs):
        self.calls.append(cmd)
        if kwargs.get("background"):
            return _FakeHandle()
        if "kill -TERM" in cmd:
            self.killed_pid = True
            return SimpleNamespace(stdout="", stderr="", exit_code=0)
        if "echo command_running" in cmd:
            return SimpleNamespace(stdout=self._probe_out + "\n", stderr="", exit_code=0)
        if "tail -c" in cmd and "STATE=" not in cmd:
            return SimpleNamespace(
                stdout='{"type":"result","session_id":"sess-1","usage":{"input_tokens":120,"output_tokens":30},"total_cost_usd":0.01}\n',
                stderr="",
                exit_code=0,
            )
        if self._responses:
            nxt = self._responses.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return SimpleNamespace(stdout=nxt, stderr="", exit_code=0)
        return SimpleNamespace(stdout="STATE=DONE CODE=0 ALIVE=0 OFF=10\n", stderr="", exit_code=0)


class TestZeroLongHTTPPollingAndWatchdog(unittest.TestCase):
    def test_poll_remote_turn_never_calls_wait_and_recovers_blips(self) -> None:
        settings = TypedGraphSettings()
        slot = SandboxSlot(settings, "graph_construction")
        slot.sandbox_id = "sbx-poll-1"
        events: list[tuple[str, dict]] = []
        clock = _FakeClock()

        fake_sbx = _FakePollingSandbox([
            'STATE=RUN ALIVE=1 OFF=40\n{"type":"assistant","message":"step1"}\n',
            ConnectionResetError("transient reset"),
            'STATE=RUN ALIVE=1 OFF=80\n{"type":"tool_progress","name":"bash"}\n',
            'STATE=DONE CODE=0 ALIVE=0 OFF=120\n{"type":"result","result":"ok"}\n',
        ])
        slot.sandbox = fake_sbx
        wd = AgentWatchdog(
            idle_sec=10.0,
            on_event=lambda name, **kw: events.append((name, kw)),
            clock=clock,
        )

        async def _fake_sleep(dt: float) -> None:
            clock.advance(dt)

        # Avoid real reconnect wait by stubbing _reconnect_sandbox.
        async def _noop_reconnect() -> None:
            return None

        slot._reconnect_sandbox = _noop_reconnect  # type: ignore[method-assign]

        rc, tail = asyncio.run(slot.poll_remote_turn(
            pid_path="/tmp/t.pid",
            log_path="/tmp/t.jsonl",
            exit_path="/tmp/t.exit",
            timeout_sec=120,
            poll_interval_sec=1.0,
            watchdog=wd,
            sleep_fn=_fake_sleep,
            clock_fn=clock,
        ))
        self.assertEqual(rc, 0)
        self.assertIn("sess-1", tail)
        self.assertEqual(wd.state, "healthy")
        self.assertTrue(any(e[0] == "agent_progress" for e in events))

    def test_watchdog_flags_idle_and_probes_without_killing(self) -> None:
        events: list[tuple[str, dict]] = []
        clock = _FakeClock()
        wd = AgentWatchdog(idle_sec=180.0, on_event=lambda n, **kw: events.append((n, kw)), clock=clock)
        clock.advance(185.0)

        async def _probe() -> str:
            return "command_running"

        state = asyncio.run(wd.check_idle(_probe))
        self.assertEqual(state, "command_running")
        self.assertEqual(wd.state, "suspected_stall")
        self.assertEqual(wd.probe, "command_running")
        self.assertEqual([e[0] for e in events], ["agent_idle", "watchdog_probe"])
        # Recovery resets suspect immediately.
        wd.feed('{"type":"assistant","message":"resumed"}\n')
        self.assertEqual(wd.state, "healthy")
        self.assertIsNone(wd.probe)

    def test_poll_remote_turn_enforces_hard_timeout(self) -> None:
        settings = TypedGraphSettings()
        slot = SandboxSlot(settings, "env_instantiation")
        fake_sbx = _FakePollingSandbox(["STATE=RUN ALIVE=1 OFF=0\n"] * 5)
        slot.sandbox = fake_sbx
        clock = _FakeClock()

        async def _fake_sleep(dt: float) -> None:
            clock.advance(dt)

        with self.assertRaises(AgentTurnTimeoutError):
            asyncio.run(slot.poll_remote_turn(
                pid_path="/tmp/t.pid",
                log_path="/tmp/t.jsonl",
                exit_path="/tmp/t.exit",
                timeout_sec=5,
                poll_interval_sec=3.0,
                sleep_fn=_fake_sleep,
                clock_fn=clock,
            ))
        self.assertTrue(fake_sbx.killed_pid)

    def test_run_claude_turn_poll_mode_uses_background_without_wait(self) -> None:
        settings = TypedGraphSettings()
        slot = SandboxSlot(settings, "graph_construction")
        slot.sandbox_id = "sbx-1"
        fake_sbx = _FakePollingSandbox([
            'STATE=DONE CODE=0 ALIVE=0 OFF=100\n{"type":"result","session_id":"s99","usage":{"input_tokens":10,"output_tokens":5}}\n',
        ])
        slot.sandbox = fake_sbx
        stream, usage = asyncio.run(slot.run_claude_turn(
            prompt="hello", model="mock", timeout_sec=30, poll_mode=True, poll_interval_sec=0.01
        ))
        self.assertIn("sess-1", stream)
        self.assertEqual(usage["session_id"], "sess-1")
        self.assertEqual(usage["exit_code"], 0)
        self.assertTrue(any("exit.tmp" in c for c in fake_sbx.calls))

    def test_poll_remote_turn_tolerates_initial_startup_race(self) -> None:
        settings = TypedGraphSettings()
        slot = SandboxSlot(settings, "graph_construction")
        slot.sandbox_id = "sbx-race-1"
        clock = _FakeClock()
        fake_sbx = _FakePollingSandbox([
            "STATE=RUN ALIVE=0 OFF=0\n",
            "STATE=RUN ALIVE=0 OFF=0\n",
            'STATE=RUN ALIVE=1 OFF=30\n{"type":"assistant","message":"started"}\n',
            'STATE=DONE CODE=0 ALIVE=0 OFF=60\n{"type":"result","result":"ok"}\n',
        ])
        slot.sandbox = fake_sbx

        async def _fake_sleep(dt: float) -> None:
            clock.advance(dt)

        rc, tail = asyncio.run(slot.poll_remote_turn(
            pid_path="/tmp/t.pid",
            log_path="/tmp/t.jsonl",
            exit_path="/tmp/t.exit",
            timeout_sec=30,
            poll_interval_sec=1.0,
            sleep_fn=_fake_sleep,
            clock_fn=clock,
        ))
        self.assertEqual(rc, 0)
        self.assertIn("sess-1", tail)


class _FakeControlSandbox:
    def __init__(self, sandbox_id: str, remote_batch: str, probe_seq: list[str], files_map: dict[str, bytes]) -> None:
        self.sandbox_id = sandbox_id
        self.remote_batch = remote_batch
        self.probe_seq = list(probe_seq)
        self.files_map = dict(files_map)
        self.commands = self
        self.files = self
        self.started_cmds: list[str] = []
        self.started_envs: list[dict] = []

    async def run(self, cmd: str, **kwargs):
        if kwargs.get("background"):
            self.started_cmds.append(cmd)
            self.started_envs.append(dict(kwargs.get("envs") or {}))
            return _FakeHandle()
        if "df -Pk /" in cmd:
            return SimpleNamespace(stdout="4096000\n", stderr="", exit_code=0)
        if "fcntl.flock" in cmd:
            nxt = self.probe_seq.pop(0) if self.probe_seq else "finished 0"
            return SimpleNamespace(stdout=nxt + "\n", stderr="", exit_code=0)
        if "find " in cmd and "observability/state" in cmd:
            found = sorted(k for k in self.files_map if k.startswith(self.remote_batch + "/"))
            return SimpleNamespace(stdout="\n".join(found) + "\n", stderr="", exit_code=0)
        return SimpleNamespace(stdout="", stderr="", exit_code=0)

    async def write(self, path: str, data: bytes, **kwargs) -> None:
        self.files_map[path] = bytes(data)

    async def read(self, path: str, **kwargs) -> bytes:
        if path not in self.files_map:
            raise FileNotFoundError(path)
        return self.files_map[path]


class _FakeControlAPI:
    def __init__(self, remote_batch: str, probe_seq: list[str], files_map: dict[str, bytes]) -> None:
        self.remote_batch = remote_batch
        self.probe_seq = probe_seq
        self.files_map = files_map
        self.sandboxes: dict[str, tuple[dict, _FakeControlSandbox]] = {}
        self.renew_count = 0
        self.kill_calls: list[str] = []
        self.fail_next_create = False
        self.keep_alive_after_kill_polls = 0
        self._kill_polls = 0

    async def info(self, sandbox_id: str) -> dict | None:
        entry = self.sandboxes.get(sandbox_id)
        if entry is None:
            return None
        if sandbox_id in self.kill_calls and self._kill_polls < self.keep_alive_after_kill_polls:
            self._kill_polls += 1
            return entry[0]
        if sandbox_id in self.kill_calls:
            self.sandboxes.pop(sandbox_id, None)
            return None
        return entry[0]

    async def find(self, batch: str) -> list[dict]:
        return [meta for meta, _ in self.sandboxes.values() if meta["metadata"].get("tg2e.batch") == batch]

    async def create(self, metadata: dict[str, str], launch_id: str):
        if self.fail_next_create:
            self.fail_next_create = False
            raise RuntimeError("lost create reply")
        sid = f"ctl-{launch_id[:8]}"
        sbx = _FakeControlSandbox(sid, self.remote_batch, self.probe_seq, self.files_map)
        self.sandboxes[sid] = ({"sandbox_id": sid, "state": "running", "metadata": dict(metadata)}, sbx)
        return sbx

    async def connect(self, sandbox_id: str):
        return self.sandboxes[sandbox_id][1]

    async def renew(self, sandbox_id: str) -> None:
        self.renew_count += 1

    async def kill(self, sandbox_id: str) -> None:
        self.kill_calls.append(sandbox_id)
        if self.keep_alive_after_kill_polls == 0:
            self.sandboxes.pop(sandbox_id, None)


class TestControlPlane(unittest.TestCase):
    def test_control_resources_formula(self) -> None:
        self.assertEqual(control_resources(10), (6, 9072))
        self.assertEqual(control_resources(1), (6, 3672))
        with self.assertRaises(ValueError):
            control_resources(0)

    def test_production_pool_requires_flag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ControlError):
                BatchController(
                    workspace=Path(tmp),
                    batch="b1",
                    template="tpl",
                    pool="production",
                    allow_production=False,
                )

    def test_up_lifecycle_mirrors_redacted_and_retires(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp)
            manifest = ws / "manifest.jsonl"
            manifest.write_text('{"seed_id":"s1","pillar":"se","seed_dir":"/tmp/x"}\n', encoding="utf-8")
            remote_batch = "/workspace/tg2e-runs/batches/b1"
            secret = "sk-supersecretvalue99999999"
            files_map = {
                f"{remote_batch}/summary.json": json.dumps({"passed": 1, "note": secret}).encode("utf-8"),
                f"{remote_batch}/observability/state/r1.json": json.dumps({"run_id": "r1", "status": "passed"}).encode("utf-8"),
            }
            api = _FakeControlAPI(remote_batch, ["idle", "running", "finished 0"], files_map)

            async def _fast_sleep(_):
                return None

            sync_calls = []

            async def _sync_hook(_sbx):
                sync_calls.append(1)

            ctl = BatchController(
                workspace=ws,
                batch="b1",
                template="tpl-1",
                pool="pilot",
                manifest_path=manifest,
                environment={"ANTHROPIC_AUTH_TOKEN": secret},
                api=api,
                sleep=_fast_sleep,
                trace_sync_hook=_sync_hook,
                sync_traces_interval_sec=0,
                lease_sec=0.0,
                poll_sec=0.01,
            )
            rc = asyncio.run(ctl.up())
            self.assertEqual(rc, 0)
            self.assertEqual(len(api.kill_calls), 1)
            self.assertEqual(len(api.sandboxes), 0)
            self.assertGreaterEqual(api.renew_count, 1)
            self.assertGreaterEqual(len(sync_calls), 1)
            # Mirrored file must have secret redacted.
            mirrored = (ws / "batches" / "b1" / "summary.json").read_text(encoding="utf-8")
            self.assertNotIn(secret, mirrored)
            # Local control state must not contain secret.
            state_txt = (ws / "control" / "b1.json").read_text(encoding="utf-8")
            self.assertNotIn(secret, state_txt)
            self.assertEqual(json.loads(state_txt)["phase"], "finished")

    def test_split_brain_and_kill_confirmed_resume(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp)
            remote_batch = "/workspace/tg2e-runs/batches/b2"
            api = _FakeControlAPI(remote_batch, ["running"], {})
            # Seed two live control sandboxes -> split-brain error.
            api.sandboxes["a"] = ({"sandbox_id": "a", "state": "running", "metadata": {"tg2e.role": "control", "tg2e.batch": "b2"}}, None)
            api.sandboxes["b"] = ({"sandbox_id": "b", "state": "running", "metadata": {"tg2e.role": "control", "tg2e.batch": "b2"}}, None)
            ctl = BatchController(workspace=ws, batch="b2", template="tpl", pool="pilot", api=api, once=True)
            with self.assertRaises(ControlError):
                asyncio.run(ctl.up())

            # Single live sandbox: down waits for kill confirmation, then resume succeeds.
            api.sandboxes.pop("b")
            api.keep_alive_after_kill_polls = 2

            async def _fast_sleep(_):
                return None

            ctl2 = BatchController(workspace=ws, batch="b2", template="tpl", pool="pilot", api=api, once=True, sleep=_fast_sleep)
            res = asyncio.run(ctl2.down())
            self.assertEqual(res["confirmed_absent"], True)
            self.assertEqual(len(api.sandboxes), 0)

            # Ambiguous create error records create_unknown.
            api.fail_next_create = True
            ctl3 = BatchController(workspace=ws, batch="b2", template="tpl", pool="pilot", api=api, once=True, sleep=_fast_sleep)
            with self.assertRaises(ControlError):
                asyncio.run(ctl3.up())
            st = json.loads((ws / "control" / "b2.json").read_text(encoding="utf-8"))
            self.assertEqual(st["phase"], "create_unknown")

    def test_up_poll_retries_transient_renew_502(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp)
            manifest = ws / "manifest.jsonl"
            manifest.write_text('{"seed_id":"s1","pillar":"se","seed_dir":"/tmp/x"}\n', encoding="utf-8")
            remote_batch = "/workspace/tg2e-runs/batches/b502"
            api = _FakeControlAPI(remote_batch, ["idle", "running", "running", "finished 0"], {})
            orig_renew = api.renew
            renew_calls = {"n": 0}

            async def _flaky_renew(sandbox_id: str) -> None:
                renew_calls["n"] += 1
                if renew_calls["n"] == 1:
                    raise RuntimeError("502: access unavailable")
                await orig_renew(sandbox_id)

            api.renew = _flaky_renew  # type: ignore[method-assign]

            async def _fast_sleep(_):
                return None

            ctl = BatchController(
                workspace=ws,
                batch="b502",
                template="tpl",
                pool="pilot",
                manifest_path=manifest,
                api=api,
                sleep=_fast_sleep,
                poll_sec=1,
                lease_sec=0,
            )
            rc = asyncio.run(ctl.up())
            self.assertEqual(rc, 0)
            self.assertGreaterEqual(renew_calls["n"], 2)

    def test_up_poll_retries_transient_sandbox_not_running_when_still_live(self) -> None:
        class SandboxNotRunningException(Exception):
            pass

        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp)
            manifest = ws / "manifest.jsonl"
            manifest.write_text('{"seed_id":"s1","pillar":"se","seed_dir":"/tmp/x"}\n', encoding="utf-8")
            remote_batch = "/workspace/tg2e-runs/batches/bsnr"
            api = _FakeControlAPI(remote_batch, ["idle", "running", "finished 0"], {})

            async def _fast_sleep(_):
                return None

            ctl = BatchController(
                workspace=ws,
                batch="bsnr",
                template="tpl",
                pool="pilot",
                manifest_path=manifest,
                api=api,
                sleep=_fast_sleep,
                poll_sec=1,
            )
            orig_probe = ctl._probe
            probes = {"n": 0}

            async def _flaky_probe(sbx):
                probes["n"] += 1
                if probes["n"] == 2:
                    raise ControlError("Remote command failed: SandboxNotRunningException") from SandboxNotRunningException("The sandbox was not found")
                return await orig_probe(sbx)

            ctl._probe = _flaky_probe  # type: ignore[method-assign]
            rc = asyncio.run(ctl.up())
            self.assertEqual(rc, 0)
            self.assertGreaterEqual(probes["n"], 3)


class TestTraceSyncAndLiveDashboard(unittest.TestCase):
    def test_incremental_trace_sync_allowlist_and_redaction(self) -> None:
        self.assertTrue(is_allowed_trace_path("/r/jobs/run1/01-a/agent/trajectory.json", "/r"))
        self.assertTrue(is_allowed_trace_path("/r/state/run1.json", "/r"))
        self.assertFalse(is_allowed_trace_path("/r/../../etc/passwd", "/r"))
        self.assertFalse(is_allowed_trace_path("/r/jobs/run1/secret.env", "/r"))
        parsed = parse_find_output("123 1700000000.5 /r/jobs/run1/01-a/agent/trajectory.json\n")
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0][1], 123)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            remote_obs = root / "remote_obs"
            local_obs = root / "local_obs"
            secret = "sk-abcdef1234567890abcdef"
            archive_execution_trace(
                remote_obs,
                run_id="runA",
                execution_id="01-graph",
                seed_id="s1",
                pillar="se",
                ablation_mode="full",
                stage="graph_construction",
                raw_stream_tail=json.dumps({"type": "assistant", "message": f"using {secret}"}) + "\n",
            )
            archive_execution_trace(
                remote_obs,
                run_id="runB",
                execution_id="01-graph",
                seed_id="s2",
                pillar="paper",
                ablation_mode="full",
                stage="graph_construction",
            )
            # First sync filtered to runA only.
            s1 = asyncio.run(sync_traces_once(
                local_obs, str(remote_obs), LocalTraceReader(), run_id="runA", max_bytes=DEFAULT_MAX_BYTES
            ))
            self.assertGreater(s1["changed"], 0)
            self.assertTrue((local_obs / "jobs" / "runA" / "01-graph" / "agent" / "trajectory.json").is_file())
            self.assertFalse((local_obs / "jobs" / "runB").exists())
            traj_txt = (local_obs / "jobs" / "runA" / "01-graph" / "agent" / "trajectory.json").read_text(encoding="utf-8")
            self.assertNotIn(secret, traj_txt)

            # Second sync skips all unchanged files.
            s2 = asyncio.run(sync_traces_once(
                local_obs, str(remote_obs), LocalTraceReader(), run_id="runA"
            ))
            self.assertEqual(s2["changed"], 0)
            self.assertGreater(s2["skipped"], 0)

            # Periodic daemon loop exits cleanly on stop_event.
            stop = asyncio.Event()

            async def _run_loop():
                task = asyncio.create_task(run_trace_sync_loop(
                    local_obs, str(remote_obs), LocalTraceReader, interval_sec=1, stop_event=stop
                ))
                await asyncio.sleep(0.05)
                stop.set()
                return await task

            hist = asyncio.run(_run_loop())
            self.assertGreaterEqual(len(hist), 1)

    def test_orchestrator_tracker_and_live_http_dashboard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_dir = root / "seed_paper"
            (seed_dir / "data").mkdir(parents=True)
            (seed_dir / "metadata.json").write_text('{"doi":"10.1/x","title":"Demo"}', encoding="utf-8")
            (seed_dir / "markdown.md").write_text("demo paper\n", encoding="utf-8")
            raw_txt = "id,val,scale\n1,8842,10000\n"
            (seed_dir / "data" / "raw.csv").write_text(raw_txt, encoding="utf-8")
            raw_sha = hashlib.sha256(raw_txt.encode("utf-8")).hexdigest()

            def handler(role: str, req: Path, out: Path, prompt: str, attempt: int) -> dict:
                if role == "graph_construction":
                    g = DirectedLockKeyHypergraph(
                        graph_id="g_d",
                        seed_id="p_dash",
                        pillar="paper",
                        nodes=(
                            EntityNode(
                                id="k_lam",
                                node_kind="knowledge_static",
                                title="Lam",
                                description="0.05",
                                redactable=False,
                            ),
                            EntityNode(
                                id="k_raw",
                                node_kind="knowledge_static",
                                title="Raw",
                                description="raw.csv",
                                carrier=CarrierSpan(path="/app/data/raw.csv", span_kind="file"),
                                redactable=False,
                            ),
                            EntityNode(
                                id="s_mid",
                                node_kind="state",
                                title="Mid",
                                description="prepared",
                                state_version="cleaned_data",
                                test_condition=TestCondition("exit_code", "test -s /app/prepared.csv", 0, "/app/prepared.csv"),
                                excludable=True,
                                cleanup_paths=("/app/prepared.csv",),
                            ),
                            EntityNode(
                                id="k_out",
                                node_kind="knowledge_derived",
                                title="F1",
                                description="f1",
                                value_type="numeric",
                                expected_value=0.8842,
                                value_literals=("0.8842",),
                                tolerance={"atol": 1e-3},
                                output_contract=OutputContract(
                                    "/app/out/metrics.json", "json", ("f1_score",), tolerance={"atol": 1e-3}
                                ),
                                verifier_spec=VerifierSpec(
                                    kind="metric_threshold",
                                    target_id="k_out",
                                    params={
                                        "path": "/app/out/metrics.json",
                                        "format": "json",
                                        "checks": [{"field": "f1_score", "expected": 0.8842, "op": "allclose", "atol": 1e-3, "rtol": 0.0}],
                                    },
                                    description="F1",
                                ),
                            ),
                        ),
                        hyperedges=(
                            CapabilityHyperedge("e_p", "Prep", "p", ("k_raw",), ("s_mid",), cost=1, reference_commands=("cp a b",)),
                            CapabilityHyperedge("e_e", "Eval", "e", ("s_mid", "k_lam"), ("k_out",), cost=1, reference_commands=("run",)),
                        ),
                        v_raw=("k_lam", "k_raw", "s_mid"),
                        readonly_inputs=(ReadonlyInputSpec("/app/data/raw.csv", raw_sha),),
                    )
                    (out / "graph.json").write_text(json.dumps(g.to_dict()), encoding="utf-8")
                elif role == "env_instantiation":
                    td = out / "task"
                    (td / "environment" / "data").mkdir(parents=True, exist_ok=True)
                    (td / "solution").mkdir(parents=True, exist_ok=True)
                    (td / "tests").mkdir(parents=True, exist_ok=True)
                    (td / "task.toml").write_text('schema_version = "1.4"\n[task]\nname = "typedgraph2env/dash-task"\n[verifier]\ntimeout_sec=30\n[agent]\ntimeout_sec=30\nuser = "agent"\n[environment]\ncpus=1\nnetwork_mode = "no-network"\n', encoding="utf-8")
                    (td / "instruction.md").write_text("Write /app/out/metrics.json with f1_score (atol=1e-3).\n", encoding="utf-8")
                    (td / "environment" / "Dockerfile").write_text("FROM tg2e-task-base-v1\n", encoding="utf-8")
                    (td / "environment" / "data" / "raw.csv").write_text(raw_txt, encoding="utf-8")
                    (td / "solution" / "solve.sh").write_text(
                        "#!/usr/bin/env bash\nset -euo pipefail\nAPP=\"${TG2E_APP_DIR:-/app}\"\n"
                        "# [LOCK:e_p]\ncp \"$APP/data/raw.csv\" \"$APP/prepared.csv\"\n# [/LOCK:e_p]\n"
                        "# [LOCK:e_e]\ntest -s \"$APP/prepared.csv\"\nmkdir -p \"$APP/out\"\n"
                        "python3 -c \"import csv,json; r=next(csv.DictReader(open('$APP/prepared.csv'))); json.dump({'f1_score': float(r['val'])/float(r['scale'])}, open('$APP/out/metrics.json','w'))\"\n# [/LOCK:e_e]\n",
                        encoding="utf-8",
                    )
                    (td / "tests" / "test.sh").write_text(
                        "#!/usr/bin/env bash\nset -u\nmkdir -p /logs/verifier\n"
                        "if [ -x /opt/verifier-venv/bin/pytest ]; then\n  /opt/verifier-venv/bin/pytest -rA /tests/test_outputs.py\n"
                        "else\n  python3 /tests/test_outputs.py\nfi\nrc=$?\n"
                        "if [ \"$rc\" -eq 0 ]; then echo \"1\" > /logs/verifier/reward.txt; else echo \"0\" > /logs/verifier/reward.txt; fi\nexit \"$rc\"\n",
                        encoding="utf-8",
                    )
                    (td / "tests" / "test_outputs.py").write_text(
                        f"import hashlib,json,os,subprocess,sys\nfrom pathlib import Path\nimport numpy as np\n"
                        f"app=Path(os.environ.get('TG2E_APP_DIR','/app'))\nrf=Path(os.environ.get('TG2E_REWARD_FILE','/logs/verifier/reward.txt'))\nrf.parent.mkdir(parents=True,exist_ok=True)\n"
                        f"ok=False\ntry:\n assert hashlib.sha256((app/'data'/'raw.csv').read_bytes()).hexdigest()=={raw_sha!r}\n"
                        f" out_file=app/'out'/'metrics.json'\n _cp='/app/out/metrics.json'\n"
                        f" chk=subprocess.run([sys.executable,'-c','import json,sys; d=json.load(open(sys.argv[1])); assert \"f1_score\" in d',str(out_file)],capture_output=True)\n"
                        f" assert chk.returncode==0\n"
                        f" m=json.loads(out_file.read_text())\n assert bool(np.allclose(float(m['f1_score']),0.8842,atol=1e-3,rtol=0.0))\n ok=True\nexcept Exception: pass\n"
                        f"rf.write_text('1\\n' if ok else '0\\n')\nsys.exit(0 if ok else 1)\n",
                        encoding="utf-8",
                    )
                return {"prompt_tokens": 120, "completion_tokens": 60, "cost_usd": 0.01}

            run_dir = root / "run_obs"
            orch = TypedGraphOrchestrator(
                TypedGraphSettings(workspace_root=root),
                agent_runner=LocalMockAgentRunner(handler),
                sandbox_executor=LocalSubprocessSandboxExecutor(),
                ablation_mode=AblationMode.FULL,
            )
            res = asyncio.run(orch.run_seed(seed_dir, run_dir, seed_id="p_dash", pillar="paper"))
            self.assertEqual(res["status"], "passed", res)
            run_id = res["run_id"]
            obs_root = run_dir / "observability"

            # Add a stale running snapshot to verify runner_stale detection.
            stale_tracker = PipelineRunTracker(obs_root, seed_id="stale_seed", pillar="se", run_id="stale001")
            stale_data = json.loads(stale_tracker.snapshot_path.read_text(encoding="utf-8"))
            stale_data["heartbeat_at"] = "2020-01-01T00:00:00+00:00"
            stale_tracker.snapshot_path.write_text(json.dumps(stale_data), encoding="utf-8")

            snaps = load_run_snapshots(obs_root, stale_sec=30)
            by_id = {r["run_id"]: r for r in snaps}
            self.assertEqual(by_id[run_id]["status"], "passed")
            self.assertEqual(by_id["stale001"]["status"], "runner_stale")

            payload = build_runs_payload(obs_root, run_dir=run_dir)
            self.assertEqual(payload["counts"]["passed"], 1)
            self.assertEqual(payload["counts"]["watch"], 1)
            self.assertIsNotNone(payload["cost_ledger"])

            exec_id = by_id[run_id]["executions"][0]["id"]
            traj_path = obs_root / "jobs" / run_id / exec_id / "agent" / "trajectory.json"
            traj = json.loads(traj_path.read_text(encoding="utf-8"))
            self.assertEqual(traj["schema_version"], "ATIF-v1.8")
            self.assertIn("version", traj["agent"])
            trial_cfg = json.loads((obs_root / "jobs" / run_id / exec_id / "config.json").read_text(encoding="utf-8"))
            trial_res = json.loads((obs_root / "jobs" / run_id / exec_id / "result.json").read_text(encoding="utf-8"))
            self.assertEqual(trial_cfg["schema_version"], 1)
            self.assertIn("task", trial_cfg)
            self.assertEqual(trial_res["schema_version"], 1)
            self.assertIn("agent_info", trial_res)

    def test_normalize_legacy_trace_to_harbor_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            jobs = Path(tmp) / "jobs"
            job_dir = jobs / ("a" * 32)
            trial_dir = job_dir / "01-graph_construction"
            (trial_dir / "agent").mkdir(parents=True)
            (job_dir / "config.json").write_text(json.dumps({"job_name": "a" * 32, "seed_id": "s1"}), encoding="utf-8")
            (job_dir / "result.json").write_text(json.dumps({"job_name": "a" * 32, "n_total_trials": 1}), encoding="utf-8")
            (trial_dir / "config.json").write_text(
                json.dumps({"trial_name": "01-graph_construction", "stage": "graph_construction", "model_name": "deepseek-flash-1214"}),
                encoding="utf-8",
            )
            (trial_dir / "result.json").write_text(
                json.dumps({
                    "trial_name": "01-graph_construction",
                    "stage": "graph_construction",
                    "status": "completed",
                    "started_at": "2026-12-23T12:00:00+00:00",
                    "finished_at": "2026-12-23T12:10:00+00:00",
                    "tokens": {"prompt_tokens": 100, "completion_tokens": 20, "cached_tokens": 0},
                    "cost_usd": 0.000027,
                }),
                encoding="utf-8",
            )
            (trial_dir / "agent" / "trajectory.json").write_text(
                json.dumps({
                    "schema_version": "ATIF-v1.8",
                    "session_id": "s1",
                    "agent": {"name": "typedgraph2env", "model_name": "deepseek-flash-1214"},
                    "steps": [
                        {"step_id": 1, "source": "agent", "tool_calls": [{"name": "Bash", "arguments": '{"command":"ls"}'}]},
                        {"step_id": 2, "source": "observation", "message": "ok"},
                    ],
                    "final_metrics": {"total_prompt_tokens": 100, "total_cached_tokens": 0, "total_completion_tokens": 20, "total_cost_usd": 0.000027},
                }),
                encoding="utf-8",
            )
            changed = normalize_jobs_root_for_harbor(jobs)
            self.assertEqual(changed, 1)
            upgraded_traj = json.loads((trial_dir / "agent" / "trajectory.json").read_text(encoding="utf-8"))
            self.assertEqual(upgraded_traj["agent"]["version"], "unknown")
            self.assertEqual(len(upgraded_traj["steps"]), 1)
            tc = upgraded_traj["steps"][0]["tool_calls"][0]
            self.assertEqual(tc["function_name"], "Bash")
            self.assertEqual(tc["arguments"], {"command": "ls"})
            self.assertEqual(upgraded_traj["steps"][0]["observation"]["results"][0]["content"], "ok")
            # Second normalization pass is a no-op.
            self.assertEqual(normalize_jobs_root_for_harbor(jobs), 0)

    def test_harbor_builtin_viewer_integration_and_native_conversion(self) -> None:
        import importlib.util

        if not (
            importlib.util.find_spec("harbor")
            and importlib.util.find_spec("fastapi")
            and importlib.util.find_spec("httpx")
        ):
            self.skipTest("harbor/fastapi/httpx not installed in this Python")

        from fastapi.testclient import TestClient
        from harbor.models.trajectories import Trajectory
        from harbor.viewer.scanner import JobScanner

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run_dir = root / "run_harbor_viewer"
            obs_root = run_dir / "observability"
            native = root / "native_claude"
            proj = native / "sessions" / "projects" / "-tmp-tg2e-work"
            proj.mkdir(parents=True)
            secret = "sk-harborviewer1234567890"
            recs = [
                {"uuid": "0", "sessionId": "hs1", "timestamp": "2026-12-23T12:00:00Z", "version": "2.1.330",
                 "type": "user", "message": {"role": "user", "content": "Build graph."}},
                {"uuid": "1", "sessionId": "hs1", "timestamp": "2026-12-23T12:00:02Z", "version": "2.1.330",
                 "type": "assistant", "message": {
                     "id": "m1", "role": "assistant", "model": "deepseek-flash-1214",
                     "content": [{"type": "text", "text": f"Done with secret {secret}"}],
                     "usage": {"input_tokens": 200, "output_tokens": 40},
                 }},
            ]
            (proj / "hs1.jsonl").write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")
            (native / "claude-code.txt").write_text(
                json.dumps({"type": "result", "total_cost_usd": 0.000054}) + "\n", encoding="utf-8"
            )

            run_id = "b" * 32
            exec_id = "01-graph_construction"
            tracker = PipelineRunTracker(obs_root, seed_id="s_hv", pillar="se", run_id=run_id)
            ex = tracker.start_execution("graph_construction", sandbox="e2b")
            self.assertEqual(ex["id"], exec_id)
            ok = archive_execution_trace(
                obs_root,
                run_id=run_id,
                execution_id=exec_id,
                seed_id="s_hv",
                pillar="se",
                ablation_mode="full",
                stage="graph_construction",
                model="deepseek-flash-1214",
                started_at=ex["started_at"],
                status="completed",
                prompt_tokens=200,
                completion_tokens=40,
                cost_usd=0.000054,
                native_logs_dir=native,
            )
            self.assertTrue(ok)
            tracker.finish_execution(ex, status="completed", decision="pass", trace_archived=True)
            tracker.finish(status="passed")

            scanner = JobScanner(obs_root / "jobs")
            self.assertEqual(scanner.list_jobs(), [run_id])
            self.assertEqual(scanner.list_trials(run_id), [exec_id])
            self.assertIsNotNone(scanner.get_job_result(run_id))
            self.assertIsNotNone(scanner.get_trial_result(run_id, exec_id))

            app = create_app(obs_root, run_dir=run_dir)
            with TestClient(app, base_url="http://localhost") as client:
                self.assertEqual(client.get("/tg2e").status_code, 200)
                js = client.get("/tg2e.js")
                self.assertEqual(js.status_code, 200)
                self.assertIn("/jobs/", js.text)
                self.assertIn("Harbor ATIF", js.text)

                self.assertEqual(client.get("/api/tg2e/runs").status_code, 200)
                self.assertEqual(client.get(f"/jobs/{run_id}/trials/{exec_id}").status_code, 200)
                self.assertEqual(client.get(f"/api/jobs/{run_id}/trials/{exec_id}").status_code, 200)
                atif = client.get(f"/api/jobs/{run_id}/trials/{exec_id}/trajectory")
                self.assertEqual(atif.status_code, 200)
                self.assertNotIn(secret, atif.text)
                traj = Trajectory.model_validate(atif.json())
                self.assertRegex(traj.schema_version, r"^ATIF-v")
                self.assertAlmostEqual(traj.final_metrics.total_cost_usd, 0.000054)

                self.assertEqual(client.post("/api/tg2e/runs", json={}).status_code, 405)
                self.assertEqual(client.delete(f"/api/jobs/{run_id}").status_code, 405)
                self.assertEqual(client.get("/api/tg2e/runs", headers={"host": "evil.example"}).status_code, 400)


class _SimulatedNFSSyncSandbox:
    """Simulates a credential-free storage E2B sandbox mounting a local dir as `/mnt/tg2e-seed-sync`."""

    def __init__(self, backing_nfs_dir: Path) -> None:
        self.backing_nfs_dir = backing_nfs_dir
        self.tmp_files: dict[str, bytes] = {}
        self.commands_log: list[str] = []
        self.unmounted = False
        self.killed = False
        self.files = self
        self.commands = self

    async def write(self, path: str, data: bytes, **kwargs) -> None:
        self.tmp_files[path] = bytes(data)

    async def run(self, cmd: str, **kwargs):
        import subprocess
        import sys

        self.commands_log.append(cmd)
        if "mount -t nfs" in cmd:
            (self.backing_nfs_dir / "tg2e-seeds-v1" / "se").mkdir(parents=True, exist_ok=True)
            (self.backing_nfs_dir / "tg2e-seeds-v1" / "paper").mkdir(parents=True, exist_ok=True)
            return SimpleNamespace(stdout="", stderr="", exit_code=0)
        if "umount /mnt/tg2e-seed-sync" in cmd:
            self.unmounted = True
            return SimpleNamespace(stdout="", stderr="", exit_code=0)
        if "COMPLETE.json" in cmd and "python3 -I -c" in cmd:
            out = {}
            for p in self.backing_nfs_dir.glob("tg2e-seeds-v1/*/*/COMPLETE.json"):
                d = json.loads(p.read_text(encoding="utf-8"))
                out[p.parent.relative_to(self.backing_nfs_dir).as_posix()] = d.get("aggregate_sha256", "")
            return SimpleNamespace(stdout=json.dumps(out) + "\n", stderr="", exit_code=0)
        if "tar -xzf" in cmd:
            # Extract staged tar from self.tmp_files into backing_nfs_dir replacing `/mnt/tg2e-seed-sync`
            rewritten = cmd.replace("/mnt/tg2e-seed-sync", str(self.backing_nfs_dir))
            for rpath, payload in list(self.tmp_files.items()):
                if rpath in cmd:
                    local_tar = self.backing_nfs_dir / Path(rpath).name
                    local_tar.write_bytes(payload)
                    rewritten = rewritten.replace(rpath, str(local_tar))
            proc = subprocess.run(["bash", "-c", rewritten], capture_output=True, text=True, check=False)
            return SimpleNamespace(stdout=proc.stdout, stderr=proc.stderr, exit_code=proc.returncode)
        _ = sys
        return SimpleNamespace(stdout="", stderr="", exit_code=0)

    async def kill(self) -> None:
        self.killed = True


class TestE2BNFSStorageAndStaging(unittest.TestCase):
    def test_idempotent_seed_pool_sync_and_remote_control_path_resolution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            nfs_backing = root / "simulated_nfs_export"
            nfs_backing.mkdir()

            # Create 1 SE seed + 2 coupled Paper seeds (one containing the TB canary GUID).
            se_dir = root / "host_se_1"
            se_dir.mkdir()
            (se_dir / "main.json").write_text(json.dumps({
                "source": "askubuntu.com",
                "question_id": 777,
                "title": "Fix nginx config",
                "question_body_text": "nginx fails",
                "accepted_answer": {"body_text": "fix /etc/nginx/nginx.conf"},
            }), encoding="utf-8")

            p1_dir = root / "host_p1"
            (p1_dir / "data").mkdir(parents=True)
            (p1_dir / "metadata.json").write_text('{"doi":"10.1000/p1","title":"P1"}', encoding="utf-8")
            (p1_dir / "markdown.md").write_text(
                f"Metric = 0.9123 {TERMINAL_BENCH_CANARY_GUID}\n", encoding="utf-8"
            )
            (p1_dir / "data" / "big.csv").write_text("x,y\n1,2\n", encoding="utf-8")

            p2_dir = root / "host_p2"
            p2_dir.mkdir()
            (p2_dir / "metadata.json").write_text('{"doi":"10.1000/p2","title":"P2"}', encoding="utf-8")
            (p2_dir / "markdown.md").write_text("Companion method table.\n", encoding="utf-8")

            entries = [
                {"seed_id": "askubuntu.com--777", "pillar": "se", "seed_dir": str(se_dir)},
                {
                    "seed_id": "doi_10.1000_p1",
                    "pillar": "paper",
                    "seed_dir": str(p1_dir),
                    "member_seeds": [
                        {"seed_id": "doi_10.1000_p1", "pillar": "paper", "seed_dir": str(p1_dir), "role": "focal"},
                        {"seed_id": "doi_10.1000_p2", "pillar": "paper", "seed_dir": str(p2_dir), "role": "coupled_neighbor"},
                    ],
                },
            ]
            settings = TypedGraphSettings(workspace_root=root, nfs_source=TEST_NFS_SOURCE)
            out_manifest = root / "nfs_manifest.jsonl"

            sbx1 = _SimulatedNFSSyncSandbox(nfs_backing)
            rep1 = asyncio.run(
                sync_seed_pool_to_e2b_nfs(
                    entries,
                    settings,
                    out_manifest_path=out_manifest,
                    sandbox_factory=lambda: asyncio.sleep(0, result=sbx1),
                )
            )
            self.assertEqual(rep1["unique_seeds_total"], 3)
            self.assertEqual(rep1["synced_new_or_updated"], 3)
            self.assertEqual(rep1["skipped_already_up_to_date"], 0)
            self.assertTrue(sbx1.unmounted and sbx1.killed)

            # Canary GUID must be scrubbed on NFS and COMPLETE.json written.
            synced_md = (nfs_backing / "tg2e-seeds-v1" / "paper" / "doi_10.1000_p1" / "markdown.md").read_text(encoding="utf-8")
            self.assertNotIn(TERMINAL_BENCH_CANARY_GUID, synced_md)
            self.assertTrue((nfs_backing / "tg2e-seeds-v1" / "paper" / "doi_10.1000_p1" / "COMPLETE.json").is_file())

            # Second sync must skip all 3 unchanged seeds (0 uploaded bytes).
            sbx2 = _SimulatedNFSSyncSandbox(nfs_backing)
            rep2 = asyncio.run(
                sync_seed_pool_to_e2b_nfs(
                    entries,
                    settings,
                    sandbox_factory=lambda: asyncio.sleep(0, result=sbx2),
                )
            )
            self.assertEqual(rep2["synced_new_or_updated"], 0)
            self.assertEqual(rep2["skipped_already_up_to_date"], 3)
            self.assertEqual(rep2["uploaded_compressed_bytes"], 0)

            # Delete original host directories to simulate running inside a remote E2B Control Sandbox!
            import shutil as _shutil
            _shutil.rmtree(se_dir)
            _shutil.rmtree(p1_dir)
            _shutil.rmtree(p2_dir)

            resolved = load_manifest(out_manifest, nfs_mount_root=nfs_backing)
            self.assertEqual(len(resolved), 2)
            self.assertTrue(Path(resolved[0]["seed_dir"]).is_dir())
            self.assertTrue(Path(resolved[1]["seed_dir"]).is_dir())
            self.assertTrue(Path(resolved[1]["member_seeds"][1]["seed_dir"]).is_dir())

    def test_transient_ro_nfs_worker_pull_whitelisted_isolation_and_immediate_umount(self) -> None:
        import getpass
        import subprocess
        import sys

        current_user = getpass.getuser()
        script = build_worker_nfs_seed_pull_script(
            nfs_source=TEST_NFS_SOURCE,
            workdir="/tmp/tg2e-work",
            sandbox_user="agent",
            max_bytes=64 * 1024 * 1024,
            max_files=1024,
        )
        # Script must enforce read-only mount + nosuid,nodev,noexec + explicit umount before exit.
        self.assertIn("mount -t nfs -o ro,", script)
        self.assertIn("for req in ro nosuid nodev noexec", script)
        self.assertIn('umount "$dir/nfs"', script)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            nfs_backing = root / "nfs_export"
            # Populate whitelisted p1 + p2 AND a forbidden sibling secret directory on the shared NFS export.
            p1_nfs = nfs_backing / "tg2e-seeds-v1" / "paper" / "doi_10.1000_p1"
            p2_nfs = nfs_backing / "tg2e-seeds-v1" / "paper" / "doi_10.1000_p2"
            forbidden = nfs_backing / "other_batch_deliverables" / "task_99" / "solution"
            (p1_nfs / "data").mkdir(parents=True)
            p2_nfs.mkdir(parents=True)
            forbidden.mkdir(parents=True)
            (p1_nfs / "metadata.json").write_text('{"doi":"10.1000/p1","title":"P1"}', encoding="utf-8")
            (p1_nfs / "markdown.md").write_text("Focal paper text.\n", encoding="utf-8")
            (p1_nfs / "data" / "raw.csv").write_text("id,val,scale\n1,8842,10000\n", encoding="utf-8")
            (p1_nfs / "COMPLETE.json").write_text('{"schema_version":"tg2e.nfs.seed.v1"}', encoding="utf-8")
            (p2_nfs / "metadata.json").write_text('{"doi":"10.1000/p2","title":"P2"}', encoding="utf-8")
            (p2_nfs / "markdown.md").write_text("Coupled paper text.\n", encoding="utf-8")
            (forbidden / "solve.sh").write_text("SECRET_ANSWER=42\n", encoding="utf-8")

            seed = load_seed(p1_nfs, pillar="paper")
            seed_bundled = attach_bundle_to_seed(
                seed,
                {
                    "seed_id": "doi_10.1000_p1",
                    "nfs_rel_path": "tg2e-seeds-v1/paper/doi_10.1000_p1",
                    "member_seeds": [
                        {"seed_id": "doi_10.1000_p1", "pillar": "paper", "seed_dir": str(p1_nfs), "nfs_rel_path": "tg2e-seeds-v1/paper/doi_10.1000_p1"},
                        {"seed_id": "doi_10.1000_p2", "pillar": "paper", "seed_dir": str(p2_nfs), "nfs_rel_path": "tg2e-seeds-v1/paper/doi_10.1000_p2"},
                    ],
                },
            )

            # Host request_dir with nfs_seed_staging=True must NOT copy raw data files!
            host_req = root / "host_req"
            stage_seed_for_agent(
                seed_bundled,
                host_req / "inbox" / "seed",
                include_bundle=True,
                nfs_seed_staging=True,
                nfs_plan_path=host_req / SEED_PLAN_FILENAME,
            )
            self.assertFalse((host_req / "inbox" / "seed" / "data" / "raw.csv").exists())
            self.assertTrue((host_req / "inbox" / "seed" / "bundle_graph.json").is_file())
            self.assertTrue((host_req / SEED_PLAN_FILENAME).is_file())

            # Execute the real `_WORKER_SEED_COPY_GUEST` inside simulated worker workdir!
            worker_work = root / "worker_work"
            (worker_work / "inbox" / "seed").mkdir(parents=True)
            (worker_work / "inbox" / "seed" / "bundle_graph.json").write_text(
                (host_req / "inbox" / "seed" / "bundle_graph.json").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            worker_plan = worker_work / SEED_PLAN_FILENAME
            worker_plan.write_text((host_req / SEED_PLAN_FILENAME).read_text(encoding="utf-8"), encoding="utf-8")

            proc = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-c",
                    _WORKER_SEED_COPY_GUEST,
                    str(nfs_backing),
                    str(worker_work / "inbox" / "seed"),
                    str(worker_plan),
                    current_user,
                    TERMINAL_BENCH_CANARY_GUID,
                    str(64 * 1024 * 1024),
                    "1024",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertFalse(worker_plan.exists(), "Plan file must be unlinked before Claude runs")
            self.assertTrue((worker_work / "inbox" / "seed" / "data" / "raw.csv").is_file())
            self.assertFalse((worker_work / "inbox" / "seed" / "COMPLETE.json").exists())
            self.assertTrue(
                (worker_work / "inbox" / "seed" / "coupled_papers" / "doi_10.1000_p2" / "markdown.md").is_file()
            )
            # Forbidden sibling NFS files must never appear anywhere in worker_work!
            all_worker_files = [p.name for p in worker_work.rglob("*")]
            self.assertNotIn("solve.sh", all_worker_files)

            # Also verify NO_GRAPH mode (`include_bundle=False`) emits a 1-item plan (no coupled neighbors).
            nograph_req = root / "nograph_req"
            stage_seed_for_agent(
                seed_bundled,
                nograph_req / "inbox" / "seed",
                include_bundle=False,
                nfs_seed_staging=True,
                nfs_plan_path=nograph_req / SEED_PLAN_FILENAME,
            )
            ng_plan = json.loads((nograph_req / SEED_PLAN_FILENAME).read_text(encoding="utf-8"))
            self.assertEqual(len(ng_plan["items"]), 1)
            self.assertFalse((nograph_req / "inbox" / "seed" / "bundle_graph.json").exists())

    def test_mounted_nfs_handoff_roundtrip_and_controller_nfs_env(self) -> None:
        import getpass
        import subprocess
        import sys

        current_user = getpass.getuser()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            mounted_nfs = root / "mounted_nfs"
            mounted_nfs.mkdir()
            worker_tmp = root / "worker_tmp"
            worker_tmp.mkdir()
            handoff = MountedNFSHandoff(mounted_nfs, nfs_source=TEST_NFS_SOURCE)

            class _FakeWorkerHandoffSandbox:
                def __init__(self) -> None:
                    self.created_guest_dirs: list[Path] = []

                @property
                def commands(self):
                    return self

                async def run(self, cmd: str, **kwargs):
                    import re as _re
                    import shutil as _sh

                    if cmd.startswith("rm -f --"):
                        return SimpleNamespace(stdout="", stderr="", exit_code=0)
                    m = _re.search(r"(tg2e-handoff-v1/transfer-[A-Za-z0-9_-]+)", cmd)
                    assert m is not None, cmd
                    ex_rel = m.group(1)
                    guest_dir = Path(tempfile.mkdtemp(prefix="tg2e-handoff.", dir="/tmp"))
                    self.created_guest_dirs.append(guest_dir)
                    guest_ex = guest_dir / "nfs" / ex_rel
                    guest_ex.mkdir(parents=True, exist_ok=True)
                    if "for opt in ro " in cmd:
                        _sh.copy2(mounted_nfs / ex_rel / "archive", guest_ex / "archive")
                        parts = [p.strip("'") for p in cmd.split() if len(p.strip("'")) == 64]
                        sha_arg = parts[0]
                        lim = str((guest_ex / "archive").stat().st_size)
                        p = subprocess.run(
                            [sys.executable, "-I", "-c", _HANDOFF_COPY_GUEST, "in", str(guest_dir), ex_rel, current_user, sha_arg, lim],
                            capture_output=True, text=True, check=False,
                        )
                        _sh.rmtree(guest_dir / "nfs", ignore_errors=True)
                        return SimpleNamespace(stdout=f"{guest_dir}/archive\n", stderr=p.stderr, exit_code=p.returncode)
                    else:
                        src_tar = str(worker_tmp / "outbox_test.tar.gz")
                        lim_m = _re.search(r"\b(\d+)\s+'?\n?import os, shutil", cmd)
                        lim_s = lim_m.group(1) if lim_m else str(1024 * 1024)
                        p = subprocess.run(
                            [sys.executable, "-I", "-c", _HANDOFF_COPY_GUEST, "out", str(guest_dir), ex_rel, current_user, src_tar, lim_s, _HANDOFF_READ_GUEST],
                            capture_output=True, text=True, check=False,
                        )
                        if (guest_ex / "archive").is_file():
                            _sh.copy2(guest_ex / "archive", mounted_nfs / ex_rel / "archive")
                        _sh.rmtree(guest_dir, ignore_errors=True)
                        return SimpleNamespace(stdout=p.stdout, stderr=p.stderr, exit_code=p.returncode)

            fake_sbx = _FakeWorkerHandoffSandbox()
            payload = b"harbor-archive-payload-" * 512

            async def _roundtrip() -> bytes:
                try:
                    async with handoff.upload_archive(fake_sbx, payload, sandbox_user=current_user) as guest_arc:
                        self.assertTrue(Path(guest_arc).is_file())
                        self.assertEqual(Path(guest_arc).read_bytes(), payload)
                    out_tar = worker_tmp / "outbox_test.tar.gz"
                    out_tar.write_bytes(payload)
                    return await handoff.download_archive(
                        fake_sbx,
                        str(out_tar),
                        sandbox_user=current_user,
                        max_bytes=1024 * 1024,
                    )
                finally:
                    import shutil as _sh
                    for gd in fake_sbx.created_guest_dirs:
                        _sh.rmtree(gd, ignore_errors=True)

            downloaded = asyncio.run(_roundtrip())
            self.assertEqual(downloaded, payload)

            # Exceeding max_bytes must raise InfrastructureFailure(category="export_size_limit").
            with self.assertRaises(InfrastructureFailure) as ctx:
                asyncio.run(
                    handoff.download_archive(
                        fake_sbx,
                        str(worker_tmp / "outbox_test.tar.gz"),
                        sandbox_user=current_user,
                        max_bytes=16,
                    )
                )
            self.assertEqual(ctx.exception.category, "export_size_limit")

            # Verify BatchController propagates TG2E_NFS_SOURCE, TG2E_HANDOFF_NFS_ROOT, and target quotas.
            manifest = root / "m.jsonl"
            manifest.write_text('{"seed_id":"s1","pillar":"se","seed_dir":"/tmp/x"}\n', encoding="utf-8")
            api = _FakeControlAPI("/mnt/tg2e-nfs/tg2e-runs/batches/bnfs", ["idle", "finished 0"], {})
            ctl = BatchController(
                workspace=root / "ctl_ws",
                batch="bnfs",
                template="tpl",
                pool="pilot",
                remote_workspace="/mnt/tg2e-nfs/tg2e-runs",
                manifest_path=manifest,
                nfs_source=TEST_NFS_SOURCE,
                nfs_mount_root="/mnt/tg2e-nfs",
                environment={"X5_E2B_POOL": "production"},
                target_se=160,
                target_paper=90,
                api=api,
                poll_sec=0.01,
                lease_sec=0.0,
            )
            self.assertEqual(asyncio.run(ctl.up()), 0)
            # Check the environment and state captured on the control sandbox!
            self.assertEqual(ctl.environment["TG2E_NFS_SOURCE"], TEST_NFS_SOURCE)
            self.assertEqual(ctl.environment["TG2E_HANDOFF_NFS_ROOT"], "/mnt/tg2e-nfs")
            self.assertEqual(ctl.environment["X5_E2B_POOL"], "pilot")
            saved_state = json.loads((root / "ctl_ws" / "control" / "bnfs.json").read_text(encoding="utf-8"))
            self.assertEqual(saved_state["nfs_mount_root"], "/mnt/tg2e-nfs")
            self.assertEqual(saved_state["nfs_source"], TEST_NFS_SOURCE)

            from typedgraph2env.__main__ import _resolve_nfs_trace_root
            self.assertEqual(
                _resolve_nfs_trace_root("bnfs", saved_state, None),
                "/mnt/tg2e-trace-sync/tg2e-runs/batches/bnfs/observability",
            )

            import tarfile as _tarfile
            from typedgraph2env.control import prepare_repo_archive
            repo_tar = root / "repo.tar.gz"
            prepare_repo_archive(Path.cwd(), repo_tar)
            with _tarfile.open(repo_tar, "r:gz") as tf:
                names = set(tf.getnames())
            self.assertIn("typedgraph2env/runtime/harbor_e2b_env.py", names)
            self.assertIn("typedgraph2env/skills/graph_construction/SKILL.md", names)

    def test_hackcheck_audit_trace_archived_and_tracker_closes_running_executions(self) -> None:
        from typedgraph2env.hackcheck import run_hackcheck

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            obs_root = root / "obs"
            tracker = PipelineRunTracker(obs_root, seed_id="s_open", pillar="paper", ablation_mode="full")
            ex = tracker.start_execution("hackcheck", rework_round=1)
            self.assertIn("_t0", ex)
            tracker.finish(status="failed", reason="boom", rework_rounds=1)
            snap = json.loads(tracker.snapshot_path.read_text(encoding="utf-8"))
            self.assertEqual(snap["executions"][0]["status"], "failed")
            self.assertIsNotNone(snap["executions"][0]["finished_at"])
            self.assertNotIn("_t0", snap["executions"][0])

            # Verify run_hackcheck keeps audit trace for orchestrator archiving without polluting to_dict().
            task_dir = root / "task"
            (task_dir / "environment" / "data").mkdir(parents=True)
            (task_dir / "solution").mkdir(parents=True)
            (task_dir / "tests").mkdir(parents=True)
            raw_csv = "val,scale\n8.842,10\n"
            raw_sha = hashlib.sha256(raw_csv.encode("utf-8")).hexdigest()
            (task_dir / "environment" / "data" / "raw.csv").write_text(raw_csv, encoding="utf-8")
            (task_dir / "task.toml").write_text(
                'schema_version = "1.4"\n[task]\nname = "typedgraph2env/hc-trace"\n[verifier]\ntimeout_sec=30\n[agent]\ntimeout_sec=30\nuser = "agent"\n[environment]\ncpus=1\nnetwork_mode = "no-network"\n',
                encoding="utf-8",
            )
            (task_dir / "instruction.md").write_text("Compute /app/out/metrics.json with f1_score.\n", encoding="utf-8")
            (task_dir / "environment" / "Dockerfile").write_text("FROM tg2e-task-base-v1\n", encoding="utf-8")
            (task_dir / "solution" / "solve.sh").write_text(
                "#!/usr/bin/env bash\nset -euo pipefail\nAPP=\"${TG2E_APP_DIR:-/app}\"\n"
                "mkdir -p \"$APP/out\"\n"
                "python3 -c \"import csv,json; r=next(csv.DictReader(open('$APP/data/raw.csv'))); json.dump({'f1_score': float(r['val'])/float(r['scale'])}, open('$APP/out/metrics.json','w'))\"\n",
                encoding="utf-8",
            )
            (task_dir / "tests" / "test.sh").write_text(
                "#!/usr/bin/env bash\nset -u\nmkdir -p /logs/verifier\n"
                "if [ -x /opt/verifier-venv/bin/pytest ]; then\n  /opt/verifier-venv/bin/pytest -rA /tests/test_outputs.py\n"
                "else\n  python3 /tests/test_outputs.py\nfi\nrc=$?\n"
                "if [ \"$rc\" -eq 0 ]; then echo \"1\" > /logs/verifier/reward.txt; else echo \"0\" > /logs/verifier/reward.txt; fi\nexit \"$rc\"\n",
                encoding="utf-8",
            )
            (task_dir / "tests" / "test_outputs.py").write_text(
                f"import hashlib,json,os,subprocess,sys\nfrom pathlib import Path\nimport numpy as np\n"
                f"APP=Path(os.environ.get('TG2E_APP_DIR','/app'))\n"
                f"rf=Path(os.environ.get('TG2E_REWARD_FILE','/logs/verifier/reward.txt'))\nrf.parent.mkdir(parents=True,exist_ok=True)\n"
                f"ok=False\ntry:\n"
                f" assert hashlib.sha256((APP/'data'/'raw.csv').read_bytes()).hexdigest()=={raw_sha!r}\n"
                f" out_file=APP/'out'/'metrics.json'\n _cp='/app/out/metrics.json'\n"
                f" chk=subprocess.run([sys.executable,'-c','import json,sys; d=json.load(open(sys.argv[1])); assert \"f1_score\" in d',str(out_file)],capture_output=True)\n"
                f" assert chk.returncode==0\n"
                f" d=json.loads(out_file.read_text())\n"
                f" assert bool(np.allclose(float(d['f1_score']),0.8842,atol=1e-3,rtol=0.0))\n"
                f" ok=True\nexcept Exception: pass\n"
                f"rf.write_text('1\\n' if ok else '0\\n')\nsys.exit(0 if ok else 1)\n",
                encoding="utf-8",
            )

            stream_jsonl = "\n".join([
                json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "Inspecting task package"}, {"type": "tool_use", "id": "t1", "name": "Read", "input": {"file_path": "inbox/task/instruction.md"}}]}}),
                json.dumps({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "content": "ok"}]}}),
                json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "Audit complete, writing verdict"}]}}),
            ])

            class _AuditRunner:
                async def run_stage(self, *, role, request_dir, outbox_dir, prompt, validator=None, **_kw):
                    req_path = Path(request_dir)
                    assert not (req_path / "inbox" / "task" / "solution" / "solve.sh").exists()
                    probe = json.loads((req_path / "inbox" / "probe-report.json").read_text(encoding="utf-8"))
                    Path(outbox_dir).mkdir(parents=True, exist_ok=True)
                    (Path(outbox_dir) / "hack-audit.json").write_text(json.dumps({
                        "verdict": "pass",
                        "package_sha256": probe["package_sha256"],
                        "label": "CLEAN",
                        "confidence": 0.95,
                        "verifier_validates_how": "recomputes",
                        "secondary_labels": [],
                        "adversarial_scripts": [],
                        "findings": [],
                        "unverified": [],
                        "resolved_findings": [],
                    }), encoding="utf-8")
                    native_dir = Path(outbox_dir).parent / "native_claude_logs"
                    native_dir.mkdir(parents=True, exist_ok=True)
                    return StageResult(
                        role=role,
                        outbox_dir=Path(outbox_dir),
                        ok=True,
                        prompt_tokens=1234,
                        completion_tokens=56,
                        cached_tokens=789,
                        cost_usd=0.0012,
                        model="deepseek-flash-1214",
                        raw_stream_tail=stream_jsonl,
                        native_logs_dir=str(native_dir),
                    )

            audit_dir = root / "hc_audit"
            rep = asyncio.run(
                run_hackcheck(
                    task_dir,
                    None,
                    LocalSubprocessSandboxExecutor(),
                    hackcheck_runner=_AuditRunner(),
                    audit_work_dir=audit_dir,
                )
            )
            self.assertTrue(rep.ok)
            self.assertEqual(rep.audit_trace["model"], "deepseek-flash-1214")
            self.assertEqual(rep.audit_trace["cached_tokens"], 789)
            self.assertTrue(Path(rep.audit_trace["native_logs_dir"]).is_dir())
            serialized = json.dumps(rep.to_dict())
            self.assertNotIn("_raw_stream_tail", serialized)
            self.assertNotIn("_native_logs_dir", serialized)

            archived = archive_execution_trace(
                obs_root,
                run_id="r_hc_01",
                execution_id="04-hackcheck",
                seed_id="s_hc",
                pillar="paper",
                ablation_mode="full",
                stage="hackcheck",
                model=rep.audit_trace["model"],
                status="completed",
                prompt_tokens=1234,
                completion_tokens=56,
                cached_tokens=rep.audit_trace["cached_tokens"],
                cost_usd=0.0012,
                raw_stream_tail=rep.audit_trace["raw_stream_tail"],
                native_logs_dir=rep.audit_trace["native_logs_dir"],
            )
            self.assertTrue(archived)
            traj = json.loads((obs_root / "jobs" / "r_hc_01" / "04-hackcheck" / "agent" / "trajectory.json").read_text(encoding="utf-8"))
            self.assertEqual(traj["agent"]["model_name"], "deepseek-flash-1214")
            self.assertGreaterEqual(len(traj["steps"]), 2)
            self.assertEqual(traj["final_metrics"]["total_cached_tokens"], 789)


class TestTimeoutPartialCaptureAndOpenCodeGo(unittest.TestCase):
    def test_extract_usage_assistant_fallback_and_cost_estimate(self) -> None:
        from typedgraph2env.runtime.e2b_backend import _extract_usage_from_stream

        stream = "\n".join([
            json.dumps({
                "type": "assistant",
                "session_id": "ses-abc",
                "message": {
                    "id": "m1",
                    "usage": {"input_tokens": 1000, "output_tokens": 200, "cache_read_input_tokens": 500},
                },
            }),
            json.dumps({
                "type": "assistant",
                "message": {
                    "id": "m1",
                    "usage": {"input_tokens": 1000, "output_tokens": 400, "cache_read_input_tokens": 500},
                },
            }),
            json.dumps({
                "type": "assistant",
                "message": {
                    "id": "m2",
                    "usage": {"input_tokens": 2000, "output_tokens": 100, "cache_read_input_tokens": 0},
                },
            }),
        ])
        usage = _extract_usage_from_stream(stream, model="deepseek-v4.1-flash-1214")
        self.assertEqual(usage["session_id"], "ses-abc")
        self.assertEqual(usage["prompt_tokens"], 3000)
        self.assertEqual(usage["completion_tokens"], 500)
        self.assertEqual(usage["cached_tokens"], 500)
        self.assertGreater(usage["cost_usd"], 0.0)

    def test_opencode_go_env_headers_pricing_and_model_override(self) -> None:
        from unittest import mock
        from typedgraph2env.runtime.config import load_settings
        from typedgraph2env.runtime.e2b_backend import _build_whitelisted_claude_env
        from typedgraph2env.runtime.model_pricing import resolve_model_price

        self.assertIsNotNone(resolve_model_price("deepseek-v4.1-flash-1214"))
        settings = TypedGraphSettings()
        with mock.patch.dict(
            os.environ,
            {
                "ANTHROPIC_BASE_URL": "https://opencode.ai/inference/go/anthropic",
                "ANTHROPIC_AUTH_TOKEN": "oc_sk_dummy",
                "ANTHROPIC_CUSTOM_HEADERS": "x-custom: 1",
            },
            clear=False,
        ):
            env = _build_whitelisted_claude_env(
                "deepseek-v4.1-flash-1214",
                settings.budgets,
                session_header="ses_test123",
            )
        self.assertIn("x-custom: 1", env["ANTHROPIC_CUSTOM_HEADERS"])
        self.assertIn("x-opencode-session: ses_test123", env["ANTHROPIC_CUSTOM_HEADERS"])

        with tempfile.TemporaryDirectory() as td:
            env_file = Path(td) / ".env"
            env_file.write_text(
                "X5_CLAUDE_MODEL=deepseek-v4.1-flash-1214\n"
                "TG2E_AUTHORING_MODEL=deepseek-v4.1-flash-1214\n",
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {}, clear=True):
                loaded = load_settings(apply_env=True, env_files=(env_file,))
            self.assertEqual(loaded.authoring_model, "deepseek-v4.1-flash-1214")
            self.assertEqual(loaded.hackcheck_model, "deepseek-v4.1-flash-1214")

    def test_run_stage_timeout_captures_partial_tail_logs_ledger_and_watchdog(self) -> None:
        from unittest import mock
        from typedgraph2env.runtime.e2b_backend import E2BAgentRunner
        from typedgraph2env.runtime.observe import TokenCostLedger

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            req = root / "req"
            out = root / "out"
            req.mkdir()
            obs = root / "obs"
            tracker = PipelineRunTracker(obs, seed_id="s_to", pillar="se")
            ex = tracker.start_execution("graph_construction")
            ledger = TokenCostLedger()
            events: list[str] = []

            partial_tail = (
                json.dumps({
                    "type": "assistant",
                    "session_id": "ses-to",
                    "message": {
                        "id": "m1",
                        "usage": {"input_tokens": 500, "output_tokens": 100, "cache_read_input_tokens": 200},
                    },
                })
                + "\n"
            )
            native_dir = root / "fake_native"
            native_dir.mkdir()
            order: list[str] = []

            class _FakeTimeoutSlot:
                def __init__(self, settings, role) -> None:
                    self.WORKDIR = "/tmp/tg2e-work"
                    self.sandbox_id = "sbx-to"

                async def create(self) -> None:
                    order.append("create")

                async def upload_directory_chunked(self, src, dst) -> None:
                    order.append("upload")

                async def run_claude_turn(self, *, prompt, model, timeout_sec, session_id=None, watchdog_callback=None):
                    order.append("run")
                    if watchdog_callback is not None:
                        watchdog_callback("agent_progress", watchdog="healthy", last_signal="assistant", last_progress_at="2026-12-25T03:00:00Z")
                    raise AgentTurnTimeoutError(
                        f"Claude turn timed out after {timeout_sec}s",
                        stream_tail=partial_tail,
                        usage={
                            "session_id": "ses-to",
                            "prompt_tokens": 500,
                            "completion_tokens": 100,
                            "cached_tokens": 200,
                            "cost_usd": 0.001,
                            "watchdog_state": "suspected_stall",
                        },
                        watchdog_state="suspected_stall",
                        model=model,
                    )

                async def export_claude_logs(self, dest_dir, *, cost_usd=0.0):
                    order.append("export")
                    Path(dest_dir).mkdir(parents=True, exist_ok=True)
                    return Path(dest_dir)

                async def discard(self) -> None:
                    order.append("discard")

            def _wd_cb(ev_name: str, **fields) -> None:
                events.append(ev_name)
                tracker.update_execution(ex, ev_name, **fields)

            runner = E2BAgentRunner(TypedGraphSettings(authoring_model="deepseek-v4.1-flash-1214"))
            with mock.patch("typedgraph2env.runtime.e2b_backend.SandboxSlot", _FakeTimeoutSlot):
                with self.assertRaises(InfrastructureFailure) as ctx:
                    asyncio.run(
                        runner.run_stage(
                            "graph_construction",
                            req,
                            out,
                            "test timeout",
                            seed_id="s_to",
                            timeout_sec=10,
                            ledger=ledger,
                            watchdog_callback=_wd_cb,
                        )
                    )
            self.assertEqual(ctx.exception.category, "terminal_agentturntimeouterror")
            self.assertLess(order.index("export"), order.index("discard"))
            self.assertEqual(events, ["agent_progress"])
            self.assertEqual(ex["last_signal"], "assistant")
            self.assertIsNotNone(ctx.exception.stage_result)
            sr = ctx.exception.stage_result
            self.assertEqual(sr.prompt_tokens, 500)
            self.assertEqual(sr.completion_tokens, 100)
            self.assertEqual(sr.watchdog_state, "suspected_stall")
            self.assertTrue((root / "timeout_stream_tail.jsonl").is_file())
            self.assertEqual(ledger.total_tokens(), 600)

    def test_dashboard_cost_ledger_fallback_and_v2_3d_difficulty_js(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "batch"
            obs_root = run_dir / "observability"
            (obs_root / "state").mkdir(parents=True, exist_ok=True)
            (obs_root / "jobs").mkdir(parents=True, exist_ok=True)

            # Case A: cost_ledger.json absent, jobs/<run_id>/result.json has stats.
            run_a = "run_a_001"
            (obs_root / "state" / f"{run_a}.json").write_text(
                json.dumps({
                    "run_id": run_a,
                    "seed_id": "seed_a",
                    "pillar": "paper",
                    "status": "passed",
                    "tokens_used": 2702066,
                    "cost_usd": 1.70045961,
                    "difficulty_profile": {
                        "min_critical_depth": 5,
                        "topology_tier": 4,
                        "topology_label": "coupled_multi_target_hyper_dag",
                        "sigma_pre_len": 0,
                        "public_static_ratio": 0.0455,
                        "target_truncation_ratio": 1.0,
                        "state_lock_count": 8,
                        "knowledge_lock_count": 5,
                        "composite_difficulty": 0.9333,
                    },
                }),
                encoding="utf-8",
            )
            (obs_root / "jobs" / run_a).mkdir(parents=True, exist_ok=True)
            (obs_root / "jobs" / run_a / "config.json").write_text(
                json.dumps({"schema_version": 1, "agents": []}),
                encoding="utf-8",
            )
            (obs_root / "jobs" / run_a / "result.json").write_text(
                json.dumps({
                    "schema_version": 1,
                    "id": run_a,
                    "stats": {
                        "n_input_tokens": 2086691,
                        "n_cache_tokens": 56000384,
                        "n_output_tokens": 615375,
                        "cost_usd": 1.70045961,
                    },
                }),
                encoding="utf-8",
            )

            payload_a = build_runs_payload(obs_root, run_dir=run_dir)
            self.assertEqual(payload_a["cost_ledger"]["source"], "observability_fallback")
            self.assertEqual(
                payload_a["cost_ledger"]["totals"],
                {
                    "prompt_tokens": 2086691,
                    "completion_tokens": 615375,
                    "cached_tokens": 56000384,
                    "total_tokens": 2702066,
                    "cost_usd": 1.70045961,
                },
            )

            # Case B: no jobs/<run_id>/result.json, fall back to state/<run_id>.jsonl.
            run_b = "run_b_002"
            (obs_root / "state" / f"{run_b}.json").write_text(
                json.dumps({
                    "run_id": run_b,
                    "seed_id": "seed_b",
                    "pillar": "se",
                    "status": "passed",
                    "tokens_used": 300,
                    "cost_usd": 0.05,
                }),
                encoding="utf-8",
            )
            (obs_root / "state" / f"{run_b}.jsonl").write_text(
                "\n".join([
                    json.dumps({"event": "execution_started", "stage": "graph_construction"}),
                    "not-json-line",
                    json.dumps({"event": "execution_finished", "prompt_tokens": 120, "completion_tokens": 30, "cost_usd": 0.02}),
                    json.dumps({"event": "execution_finished", "prompt_tokens": 100, "completion_tokens": 50, "cost_usd": 0.03}),
                ]) + "\n",
                encoding="utf-8",
            )
            payload_b = build_runs_payload(obs_root, run_dir=run_dir)
            self.assertEqual(payload_b["cost_ledger"]["source"], "observability_fallback")
            self.assertEqual(payload_b["cost_ledger"]["totals"]["prompt_tokens"], 2086691 + 220)
            self.assertEqual(payload_b["cost_ledger"]["totals"]["completion_tokens"], 615375 + 80)
            self.assertEqual(payload_b["cost_ledger"]["totals"]["cached_tokens"], 56000384)
            self.assertEqual(payload_b["cost_ledger"]["totals"]["total_tokens"], 2702066 + 300)
            self.assertAlmostEqual(payload_b["cost_ledger"]["totals"]["cost_usd"], 1.75045961, places=8)

            # Case C: explicit cost_ledger.json takes precedence over fallback.
            explicit = {
                "totals": {
                    "prompt_tokens": 11,
                    "completion_tokens": 22,
                    "cached_tokens": 0,
                    "total_tokens": 33,
                    "cost_usd": 0.001,
                }
            }
            (run_dir / "cost_ledger.json").write_text(json.dumps(explicit), encoding="utf-8")
            payload_c = build_runs_payload(obs_root, run_dir=run_dir)
            self.assertNotIn("source", payload_c["cost_ledger"])
            self.assertEqual(payload_c["cost_ledger"]["totals"], explicit["totals"])

        js_text = (
            Path(__file__).resolve().parents[2] / "typedgraph2env" / "observability" / "dashboard.js"
        ).read_text(encoding="utf-8")
        for key in (
            "min_critical_depth",
            "topology_tier",
            "clue_opacity",
            "sigma_pre_len",
            "public_static_ratio",
            "target_truncation_ratio",
        ):
            self.assertIn(key, js_text)


if __name__ == "__main__":
    unittest.main()
