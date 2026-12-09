"""Offline regressions for the small E2B control-sandbox launcher."""

import asyncio
import json
import os
import tempfile
import types
import unittest
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from pipeline_runner.controller import (
    ControlBusy,
    ControlError,
    Controller,
    E2B,
    NFS_SOURCE,
    SANDBOX_TIMEOUT,
    _cleanup_workers,
    _down,
    _environment,
    _lock,
    _redact,
    cli,
)


class Result:
    def __init__(self, stdout="", exit_code=0, stderr=""):
        self.stdout, self.exit_code, self.stderr = stdout, exit_code, stderr


class FakeSandbox:
    def __init__(self, api, sandbox_id):
        self.api, self.sandbox_id = api, sandbox_id
        self.commands = types.SimpleNamespace(run=self.run)
        self.files = types.SimpleNamespace(read=self.read, write=self.write)

    async def run(self, command, **kwargs):
        self.api.commands.append((command, kwargs))
        if "install -d" in command or command.startswith("chown 1000"):
            self.api.prepared.append(command)
            return Result()
        if "df -Pk" in command:
            return Result("2097152\n")
        if "findmnt" in command:
            self.api.mount_users.append(kwargs.get("user"))
            return Result(f"{NFS_SOURCE} nfs rw,vers=3\n")
        if "id -u" in command:
            return Result()
        if "fcntl.flock" in command:
            state = self.api.driver_states[self.sandbox_id]
            return Result("finished 0\n" if state == "finished" else state + "\n")
        if "flock -n 9" in command:
            self.api.launch_env = dict(kwargs.get("envs") or {})
            self.api.launch_commands.append(command)
            self.api.driver_states[self.sandbox_id] = "running"
            return Result()
        if "find " in command:
            self.api.mirror_commands.append(command)
            return Result("\n".join(self.api.manifest) + "\n")
        raise AssertionError(f"unexpected remote command: {command}")

    async def read(self, path, **kwargs):
        if path not in self.api.remote_files:
            raise FileNotFoundError(path)
        return self.api.remote_files[path]

    async def write(self, path, data, **kwargs):
        self.api.remote_files[path] = data
        self.api.written.append((path, bytes(data)))


class FakeAPI:
    def __init__(self):
        self.infos, self.sandboxes, self.driver_states = {}, {}, {}
        self.created, self.killed, self.connected, self.renewed = [], [], [], []
        self.commands, self.launch_commands, self.mirror_commands = [], [], []
        self.prepared = []
        self.written = []
        self.mount_users = []
        self.manifest, self.remote_files = [], {}
        self.launch_env = {}
        self.fail_create = False

    def add(self, sandbox_id, *, state="running", metadata=None, driver="idle"):
        self.infos[sandbox_id] = {
            "sandbox_id": sandbox_id, "state": state,
            "metadata": dict(metadata or {}),
        }
        self.sandboxes[sandbox_id] = FakeSandbox(self, sandbox_id)
        self.driver_states[sandbox_id] = driver

    async def info(self, sandbox_id):
        return dict(self.infos[sandbox_id]) if sandbox_id in self.infos else None

    async def find(self, batch):
        return [dict(item) for item in self.infos.values()
                if item["metadata"].get("x5.batch") == batch]

    async def create(self, metadata, launch_id):
        sandbox_id = f"sbx-{len(self.created) + 1}"
        self.created.append((sandbox_id, dict(metadata), launch_id))
        self.add(sandbox_id, metadata=metadata)
        if self.fail_create:
            raise ControlError("lost create reply")
        return self.sandboxes[sandbox_id]

    async def connect(self, sandbox_id):
        self.connected.append(sandbox_id)
        return self.sandboxes[sandbox_id]

    async def renew(self, sandbox_id):
        self.renewed.append(sandbox_id)

    async def kill(self, sandbox_id):
        self.killed.append(sandbox_id)
        self.infos.pop(sandbox_id, None)
        self.sandboxes.pop(sandbox_id, None)
        self.driver_states.pop(sandbox_id, None)
        return True


async def no_sleep(_seconds):
    return None


class ControlEnvironmentTest(unittest.TestCase):
    def test_host_ssl_cert_file_is_not_forwarded_to_the_sandbox(self):
        with patch.dict(os.environ, {
            "SSL_CERT_FILE": "/host/ca.pem", "E2B_API_KEY": "test-key",
        }, clear=True):
            environment = _environment("/mnt/x5-nfs")

        self.assertNotIn("SSL_CERT_FILE", environment)
        self.assertEqual(environment["X5_HANDOFF_NFS_ROOT"], "/mnt/x5-nfs")


class ControlE2BTest(unittest.IsolatedAsyncioTestCase):
    async def test_template_tag_error_names_the_pool(self):
        error = RuntimeError(
            "404: tag 'pilot-ordinary-v1-default' does not exist for template 'template-x'"
        )
        with patch("e2b.AsyncSandbox.create", side_effect=error):
            with self.assertRaisesRegex(ControlError, "not available in the pilot pool"):
                await E2B(pool="pilot", template="template-x").create({}, "launch")


class WorkerCleanupTest(unittest.IsolatedAsyncioTestCase):
    class API:
        def __init__(self, pool):
            self.pool, self.killed = pool, []

        async def find_workers(self, batch, run_id=None):
            return [{"sandbox_id": "worker-1"}, {"sandbox_id": "worker-2"}]

        async def kill(self, sandbox_id):
            self.killed.append(sandbox_id)

    async def test_cleanup_workers_previews_by_default_and_apply_kills(self):
        with patch("pipeline_runner.controller.E2B", self.API):
            preview = await _cleanup_workers("batch-1", "production")
            self.assertTrue(preview["dry_run"])
            self.assertEqual(preview["workers"], ["worker-1", "worker-2"])
            self.assertEqual(preview["killed"], [])

            applied = await _cleanup_workers("batch-1", "production", apply=True)
            self.assertFalse(applied["dry_run"])
            self.assertEqual(applied["killed"], ["worker-1", "worker-2"])


class Fixture(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.workspace = self.tmp / "mirror"
        self.workspace.mkdir()
        self.api = FakeAPI()
        self.batch = "batch-1"
        self.remote_workspace = "/mnt/x5-nfs/agent_workspace"
        self.remote_batch = f"{self.remote_workspace}/batches/{self.batch}"
        self.secret = "secret-token-value-123"

    def controller(self, **overrides):
        options = dict(
            workspace=self.workspace, batch=self.batch, template="control-template",
            pool="pilot", remote_workspace=self.remote_workspace,
            remote_cwd="/workspace/analysis_pipeline",
            driver=f"{self.remote_batch}/run.py", driver_args=(),
            handoff_nfs_root="/mnt/x5-nfs", sandbox_user="user",
            remote_python="/opt/venv/bin/python",
            environment={"ANTHROPIC_AUTH_TOKEN": self.secret,
                         "E2B_API_KEY": "secret-e2b-key"},
            once=False, resume=False, api=self.api, sleep=no_sleep,
        )
        options.update(overrides)
        return Controller(**options)

    async def test_papers_catalog_is_published_and_mismatch_is_rejected(self):
        catalog = self.tmp / "papers.json"
        payload = b'{"papers": []}'
        catalog.write_bytes(payload)
        controller = self.controller(papers_catalog=catalog, once=True)
        self.assertEqual(await controller.up(), 0)
        remote = f"{self.remote_workspace}/papers/{self.batch}.json"
        self.assertEqual(self.api.remote_files[remote], payload)
        self.assertEqual(self.api.written, [(remote, payload)])

        self.api.remote_files[remote] = b'{"papers": ["different"]}'
        sandbox = self.api.sandboxes[controller.state["sandbox_id"]]
        with self.assertRaisesRegex(ControlError, "differs"):
            await controller._prepare(sandbox)

    async def test_launch_mounts_as_root_and_mirrors_minimal_files(self):
        state = f"{self.remote_workspace}/intermediates/{self.batch}/observability/state/a.json"
        events = f"{self.remote_workspace}/intermediates/{self.batch}/run/private/events.json"
        status = f"{self.remote_batch}/status.json"
        self.api.manifest = [state, events, status]
        self.api.remote_files = {
            state: b'{"phase":"running"}',
            events: f"token={self.secret}\n".encode(),
            status: b'{"total":1}',
        }
        controller = self.controller(once=True)
        self.assertEqual(await controller.up(), 0)
        self.assertEqual(len(self.api.created), 1)
        self.assertEqual(self.api.mount_users, ["root"])
        self.assertEqual(self.api.launch_env["X5_CONTROL_POOL"], "pilot")
        self.assertEqual(self.api.launch_env["X5_CONTROL_BATCH"], self.batch)
        self.assertEqual(self.api.launch_env["X5_CONTROL_WORKSPACE"],
                         self.remote_workspace)
        self.assertEqual(self.api.launch_env["ANTHROPIC_AUTH_TOKEN"], self.secret)
        self.assertNotIn(self.secret, self.api.launch_commands[0])
        self.assertIn("/opt/venv/bin/python", self.api.launch_commands[0])
        self.assertNotIn("--resume", self.api.launch_commands[0])
        self.assertEqual((self.workspace / "intermediates" / self.batch
                          / "observability" / "state" / "a.json").read_bytes(),
                         b'{"phase":"running"}')
        self.assertEqual((self.workspace / "batches" / self.batch
                          / "status.json").read_bytes(), b'{"total":1}')
        event_file = self.workspace / "intermediates" / self.batch / "run" / "private" / "events.json"
        self.assertIn(b"[redacted]", event_file.read_bytes())
        self.assertNotIn(self.secret.encode(), event_file.read_bytes())
        state_text = controller.state_path.read_text()
        self.assertNotIn(self.secret, state_text)
        self.assertEqual(controller.state_path.stat().st_mode & 0o077, 0)
        observability = self.workspace / "intermediates" / self.batch / "observability"
        control = self.workspace / "control"
        for directory in (observability, control):
            info = directory.stat()
            self.assertEqual(info.st_mode & 0o077, 0)
            self.assertEqual(info.st_uid, os.getuid())
            self.assertEqual(directory.resolve(), directory)
        self.assertEqual(controller.state["phase"], "running")

    async def test_lost_create_reply_reconciles_without_second_create(self):
        self.api.fail_create = True
        with self.assertRaises(ControlError):
            await self.controller(once=True).up()
        self.assertEqual(len(self.api.created), 1)
        state = json.loads(self.controller().state_path.read_text())
        self.assertEqual(state["phase"], "create_unknown")
        second = self.controller(once=True)
        await second.up()
        self.assertEqual(len(self.api.created), 1)
        self.assertEqual(second.state["phase"], "running")
        self.assertEqual(second.state["sandbox_id"], "sbx-1")

    async def test_resume_requires_dead_and_allocates_a_new_launch(self):
        first = self.controller(once=True)
        await first.up()
        old_launch = first.state["launch_id"]
        with self.assertRaises(ControlError):
            await self.controller(once=True, resume=True).up()
        self.api.infos.clear()
        self.api.sandboxes.clear()
        resumed = self.controller(once=True, resume=True)
        await resumed.up()
        self.assertEqual(len(self.api.created), 2)
        self.assertNotEqual(resumed.state["launch_id"], old_launch)
        self.assertIn("--resume", self.api.launch_commands[-1])
        self.assertFalse(resumed.state["resume_pending"])

    async def test_finish_keeps_terminal_state(self):
        first = self.controller(once=True)
        await first.up()
        self.api.driver_states[first.state["sandbox_id"]] = "finished"
        second = self.controller()
        self.assertEqual(await second.up(), 0)
        state = json.loads(second.state_path.read_text())
        self.assertEqual(state["phase"], "finished")
        self.assertIsNone(state["sandbox_id"])
        self.assertEqual(self.api.killed, [first.state["sandbox_id"]])
        # A plain rerun does not create a new sandbox.
        third = self.controller()
        self.assertEqual(await third.up(), 0)
        self.assertEqual(len(self.api.created), 1)

    async def test_metadata_mismatch_is_not_adopted(self):
        self.api.add("orphan", metadata={"x5.role": "build", "x5.batch": self.batch})
        with self.assertRaises(ControlError):
            await self.controller(once=True).up()
        self.assertEqual(self.api.created, [])
        self.assertEqual(self.api.connected, [])

    async def test_down_keeps_dead_state_for_resume(self):
        first = self.controller(once=True)
        await first.up()
        with patch("pipeline_runner.controller.E2B", return_value=self.api):
            result = await _down(self.workspace, self.batch, "pilot")
        self.assertEqual(result["stopped"], ["sbx-1"])
        state = json.loads(first.state_path.read_text())
        self.assertEqual(state["phase"], "dead")
        self.assertIsNone(state["sandbox_id"])
        self.assertIsNotNone(state["driver_started_at"])


class RedactionTest(unittest.TestCase):
    def test_bytes_and_text_redaction(self):
        self.assertEqual(_redact(b"a secret-token-value-123 b", ("secret-token-value-123",)),
                         b"a [redacted] b")
        self.assertEqual(_redact("a secret-token-value-123 b", ("secret-token-value-123",)),
                         "a [redacted] b")

    def test_sandbox_timeout_is_within_the_e2b_limit(self):
        self.assertEqual(SANDBOX_TIMEOUT, 3600)


class CliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.workspace = self.tmp / "mirror"

    def fail_cli(self, argv):
        stream = StringIO()
        with (patch.dict(os.environ, {}, clear=True),
              patch("pipeline_runner.controller.load_env_file"),
              redirect_stderr(stream), self.assertRaises(SystemExit) as raised):
            cli(argv)
        return raised.exception.code, stream.getvalue()

    def test_production_requires_opt_in(self):
        code, message = self.fail_cli([
            "up", "--workspace", str(self.workspace), "--batch", "b",
            "--template", "t", "--pool", "production",
            "--remote-workspace", "/mnt/x5-nfs/agent_workspace",
        ])
        self.assertEqual(code, 2)
        self.assertIn("--allow-production", message)

    def test_workspace_must_be_under_handoff_root(self):
        code, message = self.fail_cli([
            "up", "--workspace", str(self.workspace), "--batch", "b",
            "--template", "t", "--remote-workspace", "/mnt/other/workspace",
        ])
        self.assertEqual(code, 2)
        self.assertIn("below --handoff-nfs-root", message)

    def test_local_lock_is_exclusive(self):
        with _lock(self.workspace, "b"):
            with self.assertRaises(ControlBusy):
                with _lock(self.workspace, "b"):
                    pass


if __name__ == "__main__":
    unittest.main()
