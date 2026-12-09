import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from pipeline_runner.batch_driver import run_batch


class BatchDriverTest(unittest.IsolatedAsyncioTestCase):
    async def test_pilot_dispatch_and_resume_use_managed_paths(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        batch = "pilot-nfs"
        batch_dir = root / "batches" / batch
        plan = root / "papers.json"
        plan.write_text(json.dumps({"papers": [{
            "paper_id": "paper-one", "paper_nfs": "x5-papers-v1/paper-one/" + "a" * 64,
            "paper_nfs_sha256": "a" * 64,
        }]}))
        args = SimpleNamespace(
            papers=plan, capability=["x5-2"], pool="pilot", concurrency=1, resume=False,
            stage_timeout=9000, run_timeout=43200,
        )
        environment = {
            "X5_CONTROL_WORKSPACE": str(root), "X5_CONTROL_BATCH": batch,
            "X5_CONTROL_BATCH_DIR": str(batch_dir),
        }
        commands = []

        async def start(*command, **_):
            commands.append(command)
            run_id = command[command.index("--run-id") + 1]
            run = root / "intermediates" / batch / run_id
            run.mkdir(parents=True, exist_ok=True)
            (run / "run.json").write_text("{}")
            (run / "result.json").write_text('{"status":"passed","reason":"fixture"}')

            async def wait():
                return 0

            return SimpleNamespace(wait=wait)

        with patch.dict("os.environ", environment), patch("asyncio.create_subprocess_exec", start):
            self.assertEqual(await run_batch(args), 0)
            args.resume = True
            self.assertEqual(await run_batch(args), 0)
            args.capability = ["x5-3"]
            with self.assertRaisesRegex(ValueError, "Resume requires"):
                await run_batch(args)
        self.assertNotIn("--resume", commands[0])
        self.assertEqual(commands[0][commands[0].index("--stage-timeout") + 1], "9000")
        self.assertEqual(commands[0][commands[0].index("--run-timeout") + 1], "43200")
        self.assertIn("--resume", commands[1])
        self.assertIn("--paper-nfs-sha256", commands[1])
        saved = json.loads((batch_dir / "status.json").read_text())
        self.assertEqual(saved["runs"]["paper-one-x5-2"]["status"], "passed")
