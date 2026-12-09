"""Offline checks for the authoring stage-timeout bound and propagation."""

import io
import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pipeline_runner import __main__ as runner_cli
from pipeline_runner import batch_driver
from pipeline_runner.batch_driver import run_batch


class StageTimeoutTest(unittest.TestCase):
    @staticmethod
    def cli_args(*extra):
        return [
            "pipeline_runner", "--capability", "x5-1",
            "--paper-dir", "/tmp/paper", "--paper-id", "paper",
            "--run-dir", "/tmp/run", "--template", "template",
            "--rollout-base-template", "base", "--approved-input",
            "--paper-local", "--no-reference-cases", *extra,
        ]

    def test_cli_default_reaches_the_authoring_backend(self):
        captured = {}

        def backend(**options):
            captured["backend"] = options
            return object()

        def pipeline(*args, **options):
            captured["pipeline"] = options
            return object()

        environment = {
            "E2B_API_KEY": "test-key",
            "ANTHROPIC_API_KEY": "test-key",
            "ANTHROPIC_BASE_URL": "https://gateway.example.test",
            "X5_CLAUDE_MODEL": "test-authoring-model",
            "X5_VERIFIER_BASE_URL": "primary",
        }
        with (
            patch.dict(os.environ, environment),
            patch.object(sys, "argv", self.cli_args()),
            patch.object(runner_cli, "load_env_file"),
            patch.object(runner_cli, "validate_skills"),
            patch.object(runner_cli, "E2BBackend", side_effect=backend),
            patch.object(runner_cli, "Pipeline", side_effect=pipeline),
            patch.object(
                runner_cli, "run_until_interrupted",
                AsyncMock(return_value={"status": "passed"}),
            ),
            redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(runner_cli.cli(), 0)
        self.assertEqual(captured["backend"]["timeout"], 9000)
        self.assertEqual(captured["backend"]["model"], "test-authoring-model")

    def test_cli_rejects_stage_timeout_above_max(self):
        environment = {"X5_CLAUDE_MODEL": "", "X5_VERIFIER_BASE_URL": "primary"}
        with (
            patch.dict(os.environ, environment),
            patch.object(sys, "argv", self.cli_args("--stage-timeout", "9001")),
            patch.object(runner_cli, "load_env_file"),
            redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as stopped:
                runner_cli.cli()
        self.assertEqual(stopped.exception.code, 2)

    def test_batch_cli_forwards_default_and_rejects_above_max(self):
        captured = {}

        async def fake_run(args):
            captured["args"] = args
            return 0

        with (
            patch.object(batch_driver, "run_batch", fake_run),
            patch.object(sys, "argv", [
                "batch_driver.py", "--papers", "papers.json", "--approved-input",
            ]),
        ):
            self.assertEqual(batch_driver.main(), 0)
        self.assertEqual(captured["args"].stage_timeout, 9000)

        with (
            patch.object(batch_driver, "run_batch", fake_run),
            patch.object(sys, "argv", [
                "batch_driver.py", "--papers", "papers.json", "--approved-input",
                "--stage-timeout", "9001",
            ]),
            redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as stopped:
                batch_driver.main()
        self.assertEqual(stopped.exception.code, 2)


class BatchRunTimeoutTest(unittest.IsolatedAsyncioTestCase):
    async def test_programmatic_batch_args_reject_timeout_above_max(self):
        with self.assertRaisesRegex(ValueError, "9000"):
            await run_batch(SimpleNamespace(stage_timeout=9001))


if __name__ == "__main__":
    unittest.main()
