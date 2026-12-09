import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.controller import ControlError, _atomic_write, _state_path
from pipeline_runner.observability.pull_trace import pull_trial


class ArchiveStream:
    async def __aenter__(self):
        return self.read()

    async def __aexit__(self, *exc):
        pass

    async def read(self):
        yield b'{"fixture":true}'


class PullTraceTest(unittest.IsolatedAsyncioTestCase):
    async def test_retired_controller_trace_uses_bounded_read_only_reader(self):
        workspace = Path(self.enterContext(tempfile.TemporaryDirectory()))
        batch, run_id, trial = "batch-one", "a" * 32, "02-task-construction"
        _atomic_write(_state_path(workspace, batch), json.dumps({
            "schema": 1, "launch_id": "b" * 32, "batch": batch, "sandbox_id": None,
            "template": "fixture", "pool": "pilot", "handoff_nfs_root": "/mnt/x5-nfs",
            "remote_workspace": "/mnt/x5-nfs/workspace", "sandbox_user": "user",
        }).encode())
        sandbox = AsyncMock()
        sandbox.files.read.side_effect = lambda *args, **kwargs: ArchiveStream()
        with patch("e2b.AsyncSandbox.create", return_value=sandbox) as create:
            self.assertEqual(
                await pull_trial(workspace, batch, run_id, trial),
                f"/jobs/{run_id}/trials/{trial}",
            )
            with self.assertRaises(ControlError):
                await pull_trial(workspace, batch, run_id, "../bad")
        self.assertEqual(create.await_count, 1)
        self.assertIn("-o ro,", sandbox.commands.run.await_args_list[0].args[0])
        self.assertEqual({call.kwargs["user"] for call in sandbox.files.read.await_args_list}, {"user"})
        sandbox.kill.assert_awaited_once()
        path = (workspace / "intermediates" / batch / "observability" / "jobs" /
                run_id / trial / "agent" / "trajectory.json")
        self.assertEqual(json.loads(path.read_bytes()), {"fixture": True})
