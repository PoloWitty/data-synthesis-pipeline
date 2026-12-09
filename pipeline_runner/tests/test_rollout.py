"""Offline tests for post-audit Harbor rollout calibration."""

import json
import os
import shlex
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pipeline_runner.backends.rollout import (
    BAND_MAX,
    BAND_MIN,
    RolloutCalibrator,
    _TaskFailure,
    _build_error_detail,
    _materialize,
    _rewrite_run,
    build_harbor_command,
    compact_feedback,
    inspect_task,
    plan_template,
)
from pipeline_runner.packaging.artifacts import release_digest
from pipeline_runner.runtime.failures import InfrastructureFailure


CALIBRATION_MODEL = "test-calibration-model"

TASK_TOML = """\
schema_version = "1.4"
artifacts = ["/app/answer.json"]

[task]
name = "x5/calibration-test"

[metadata]
category = "{category}"
difficulty = "{difficulty}"

[environment]
cpus = 2
memory_mb = 2048
network_mode = "{network}"

[agent]
timeout_sec = 1800.0
user = "agent"

[verifier]
timeout_sec = 600.0
environment_mode = "separate"

[verifier.environment]
network_mode = "no-network"
"""

DOCKERFILE = """\
FROM ubuntu:22.04
RUN apt-get update && apt-get install -y --no-install-recommends jq python3 python3-pip && rm -rf /var/lib/apt/lists/*
RUN python3 -m pip install example-package
RUN id -u agent >/dev/null 2>&1 || useradd --create-home --shell /bin/bash agent
WORKDIR /app
COPY data/ /app/data/
RUN mkdir -p /app && chown -R agent:agent /app /home/agent && chmod -R a+rX /app/data
USER agent
WORKDIR /app
"""

CANONICAL_HEADER = (
    "FROM ubuntu:22.04\n"
    "RUN id -u agent >/dev/null 2>&1 || useradd --create-home --shell /bin/bash agent\n"
)
CANONICAL_TAIL = (
    "RUN mkdir -p /app && chown -R agent:agent /app /home/agent "
    "&& ([ ! -d /app/data ] || chmod -R a+rX /app/data)\n"
    "USER agent\n"
)


def make_task(root: Path, *, category="data-analysis", difficulty="medium",
              network="no-network", dockerfile=DOCKERFILE) -> Path:
    task = root / "task"
    (task / "environment" / "data").mkdir(parents=True)
    (task / "tests").mkdir()
    (task / "task.toml").write_text(TASK_TOML.format(
        category=category, difficulty=difficulty, network=network,
    ))
    (task / "instruction.md").write_text("Compute the benign answer.\n")
    (task / "environment" / "Dockerfile").write_text(dockerfile)
    (task / "environment" / "data" / "input.csv").write_text("a,b\n1,2\n")
    (task / "tests" / "test.sh").write_text("#!/bin/sh\nexit 0\n")
    return task


def iso(seconds=0):
    return f"2026-11-27T00:00:{seconds:02d}+00:00"


def write_job(job_dir: Path, candidate: Path, template_id: str, rewards,
              exceptions=None, reward_valid=None, model=CALIBRATION_MODEL,
              count=5, pass_fallback=False, reward_texts=None,
              missing_reward=None, reward_json=None, missing_artifact=False,
              trajectory=None, answers=None) -> None:
    job_dir.mkdir(parents=True)
    exceptions = exceptions or [None] * count
    reward_valid = reward_valid or [
        reward is not None and exception is None for reward, exception in zip(rewards, exceptions)
    ]
    missing_reward = missing_reward or [reward is None for reward in rewards]
    for index in range(count):
        trial = job_dir / f"task__{index:03d}"
        trial.mkdir()
        reward = rewards[index]
        exception = exceptions[index]
        trial_result = {
            "schema_version": 1,
            "task_name": "x5/calibration-test",
            "trial_name": trial.name,
            "trial_uri": trial.as_uri(),
            "task_id": {"path": str(candidate)},
            "task_checksum": "0" * 64,
            "config": {
                "task": {"path": str(candidate)},
                "agent": {"name": "claude-code", "model_name": model},
                "environment": {"kwargs": {"prebuilt_template_id": template_id}},
            },
            "verifier_result": (
                {"rewards": {"reward": reward}} if reward is not None else None
            ),
            "exception_info": (
                {"exception_type": exception, "exception_message": "ignored detail"}
                if exception else None
            ),
            "reward_valid": bool(reward_valid[index]),
            "started_at": iso(index),
            "finished_at": iso(index + 10),
            "verifier": {"started_at": iso(index + 8), "finished_at": iso(index + 10)},
        }
        (trial / "result.json").write_text(json.dumps(trial_result))
        (trial / "artifacts").mkdir()
        (trial / "artifacts" / "manifest.json").write_text(json.dumps(
            [] if missing_artifact else [{"source": "/app/answer.json", "status": "ok"}],
        ))
        if trajectory:
            (trial / "agent").mkdir()
            (trial / "agent" / "trajectory.json").write_text(json.dumps(trajectory(index)))
        if answers:
            (trial / "artifacts" / "app").mkdir(parents=True, exist_ok=True)
            (trial / "artifacts" / "app" / "answer.json").write_text(json.dumps(answers(index)))
        verifier = trial / "verifier"
        verifier.mkdir()
        if pass_fallback:
            (verifier / "reward.txt").write_text("reward=1.0\n")
            (verifier / "test-stdout.txt").write_text("PASS: all checks\n")
        elif not missing_reward[index]:
            if reward_json:
                (verifier / "reward.json").write_text(json.dumps(reward_json[index]))
            else:
                text = reward_texts[index] if reward_texts else f"{reward}\n"
                if text is not None:
                    (verifier / "reward.txt").write_text(text)
    job = {
        "schema_version": 1,
        "started_at": iso(0),
        "finished_at": iso(30),
        "n_total_trials": count,
        "stats": {
            "n_completed_trials": count,
            "n_errored_trials": 0,
            "cost_usd": 0.01,
            "n_input_tokens": 10,
            "n_cache_tokens": 2,
            "n_output_tokens": 3,
        },
    }
    (job_dir / "result.json").write_text(json.dumps(job))


class CalibrationCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.task = make_task(self.root)
        self.work = self.root / "work"
        self.template_id = "tpl-test"
        self.spec = {}
        self.commands = []
        self.envs = []

    def tearDown(self):
        self.temp.cleanup()

    async def fake_runner(self, command, log_path, env, timeout):
        self.commands.append(list(command))
        self.envs.append(dict(env))
        jobs = Path(command[command.index("-o") + 1])
        name = command[command.index("--job-name") + 1]
        spec = self.spec
        write_job(
            jobs / name, self.task, self.template_id,
            spec.get("rewards", [0.5] * 5),
            exceptions=spec.get("exceptions"),
            reward_valid=spec.get("reward_valid"),
            pass_fallback=spec.get("pass_fallback", False),
            reward_texts=spec.get("reward_texts"),
            missing_reward=spec.get("missing_reward"),
            reward_json=spec.get("reward_json"), missing_artifact=spec.get("missing_artifact", False),
            count=spec.get("count", 5), trajectory=spec.get("trajectory"),
            answers=spec.get("answers"),
        )
        log_path.write_text("fake harbor job\n")
        if spec.get("mutate"):
            (self.task / "instruction.md").write_text("changed\n")
        return spec.get("returncode", 0)

    def calibrator(self, **kwargs):
        env = {"E2B_API_KEY": "test-key", "ANTHROPIC_AUTH_TOKEN": "test-token"}
        return RolloutCalibrator(
            model=CALIBRATION_MODEL, template_id=self.template_id,
            allowed_hosts=("10.0.0.1",),
            harbor_runner=self.fake_runner, env=env, **kwargs,
        )

    async def run_calibration(self, **kwargs):
        return await self.calibrator(**kwargs)(self.task, self.work)

    def report(self):
        return json.loads((self.work / "report.json").read_text())

    async def test_harbor_installs_pricing_before_returning_the_sandbox(self):
        sandbox = SimpleNamespace(commands=SimpleNamespace(run=AsyncMock()), kill=AsyncMock())
        create = AsyncMock(return_value=sandbox)
        pricing = {CALIBRATION_MODEL: {"cache_hit": 1, "cache_miss": 2, "output": 3}}
        with patch.dict(os.environ, {"X5_MODEL_PRICES": json.dumps(pricing)}):
            command = build_harbor_command(
                self.root, "prebuilt-tpl", self.root / "jobs", "cal",
                model=f"anthropic/{CALIBRATION_MODEL}", allowed_hosts=(),
            )
        modules = {
            "e2b": SimpleNamespace(AsyncSandbox=type("Sandbox", (), {"create": create})),
            "harbor.cli.main": SimpleNamespace(app=lambda: None),
        }
        with patch.dict(sys.modules, modules), patch.dict(os.environ, {"X5_E2B_POOL": "pilot"}):
            exec(command[2], {})
            sdk = modules["e2b"].AsyncSandbox
            self.assertIs(await sdk.create(template="prebuilt-tpl"), sandbox)
            create.assert_awaited_once_with(template="prebuilt-tpl", api_headers={"X-E2B-Pool": "pilot"})
            args, options = sandbox.commands.run.await_args
            self.assertEqual(options["user"], "root")
            prices = json.loads(shlex.split(args[0])[-1])
            self.assertEqual(prices["modelPricing"]["overrides"][CALIBRATION_MODEL], {
                "input": 2.0, "cacheRead": 1.0, "output": 3.0, "cacheWrite": 0.0,
            })
            sandbox.commands.run.side_effect = RuntimeError("pricing write failed")
            with self.assertRaisesRegex(RuntimeError, "pricing write failed"):
                await sdk.create(template="prebuilt-tpl")
            sandbox.kill.assert_awaited_once()

    async def test_five_valid_rewards_in_band_pass(self):
        self.spec = {"rewards": [0.3, 0.4, 0.5, 0.6, 0.7]}
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "pass")
        self.assertEqual(report["reason"], "calibration_passed")
        self.assertEqual(report["valid_rewards"], 5)
        self.assertTrue(report["all_valid"])
        self.assertAlmostEqual(report["mean_reward"], 0.5)
        self.assertAlmostEqual(report["reward"], 0.5)
        self.assertAlmostEqual(report["max_reward"], 0.7)
        self.assertTrue(report["in_band"])
        self.assertEqual(report["band"], {"min": BAND_MIN, "max": BAND_MAX})
        self.assertEqual(report["findings"], [])
        self.assertEqual(report["package_sha256"], release_digest(self.task))
        self.assertEqual(self.report(), report)
        self.assertIn("Calibration passed", report["feedback"])
        self.assertIn("mean 0.5 in [0.3, 0.8]", report["feedback"])
        self.assertEqual(report["reward_spec"]["source"], "verifier/reward.txt")
        feedback = compact_feedback(report)
        self.assertEqual(feedback["kind"], "difficulty-calibration-feedback")
        self.assertEqual(feedback["mean_reward"], report["mean_reward"])
        self.assertEqual(feedback["max_reward"], report["max_reward"])
        self.assertTrue(feedback["all_valid"])
        self.assertTrue(feedback["in_band"])
        self.assertEqual(feedback["package_sha256"], report["package_sha256"])
        self.assertEqual(feedback["findings"], [])
        command = self.commands[0]
        self.assertIn("X-E2B-Pool", command[2])
        self.assertEqual(command[command.index("-k") + 1], "5")
        self.assertEqual(command[command.index("-n") + 1], "5")
        self.assertEqual(command[command.index("-r") + 1], "0")
        self.assertEqual(command[command.index("-m") + 1], CALIBRATION_MODEL)
        self.assertNotIn("--ve", command)
        self.assertEqual(self.envs[0]["X5_E2B_POOL"], "pilot")

    async def test_band_boundaries_are_inclusive(self):
        cases = {
            "lower": ([0.7, 0.2, 0.2, 0.2, 0.2], BAND_MIN),
            "upper": ([BAND_MAX] * 5, BAND_MAX),
            "upper_with_one_reward_above": ([0.81, 0.8, 0.8, 0.8, 0.79], BAND_MAX),
        }
        for name, (rewards, expected_mean) in cases.items():
            with self.subTest(boundary=name):
                self.spec = {"rewards": rewards}
                await self.run_calibration()
                report = self.report()
                self.assertEqual(report["verdict"], "pass", rewards)
                self.assertAlmostEqual(report["mean_reward"], expected_mean)
                self.assertTrue(report["in_band"])

    async def test_decimal_mean_gate_squeezes_both_band_endpoints(self):
        cases = {
            "below_lower": ([1.0] + [0.124999999875] * 4, False, "mean_below_band"),
            "above_lower": ([1.0] + [0.125000000125] * 4, True, "calibration_passed"),
            "below_upper": ([1.0] + [0.749999999875] * 4, True, "calibration_passed"),
            "above_upper": ([1.0] + [0.750000000125] * 4, False, "mean_above_band"),
        }
        for name, (rewards, expected_in_band, expected_reason) in cases.items():
            with self.subTest(case=name):
                self.spec = {"rewards": rewards}
                await self.run_calibration()
                report = self.report()
                self.assertEqual(report["in_band"], expected_in_band)
                self.assertEqual(report["reason"], expected_reason)
                self.assertEqual(report["verdict"], "pass" if expected_in_band else "fail")
                # The displayed mean keeps its nine-decimal rounding, which can
                # look exactly at the endpoint even when the exact gate rejects it.
                self.assertIn(report["mean_reward"], (BAND_MIN, BAND_MAX))

    async def test_mean_below_band_fails_even_with_a_perfect_reward(self):
        self.spec = {"rewards": [1.0, 0, 0, 0, 0]}
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "mean_below_band")
        self.assertEqual(report["findings"][0]["id"], "calibration-mean-below-band")

    async def test_all_five_rewards_must_be_valid(self):
        self.spec = {
            "rewards": [0.9, 0.9, None, 0.5, 0.5],
            "exceptions": [None, None, "RewardFileNotFoundError", None, None],
            "reward_valid": [True, True, False, True, True],
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "invalid_rewards")
        self.assertEqual(report["valid_rewards"], 4)
        self.assertFalse(report["all_valid"])
        self.assertIsNone(report["mean_reward"])
        self.assertAlmostEqual(report["max_reward"], 0.9)
        self.assertEqual(report["findings"][0]["id"], "calibration-invalid-rewards")

    async def test_above_band_is_too_easy(self):
        self.spec = {"rewards": [1, 1, 1, 1, 0.8]}
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "mean_above_band")
        self.assertEqual(report["failure_kind"], "task")
        self.assertEqual(report["findings"][0]["id"], "calibration-mean-above-band")
        self.assertIn("not challenged", report["findings"][0]["issue"])

    def test_compact_feedback_reads_a_legacy_report_without_reclassifying_it(self):
        legacy = {
            "schema_version": 1,
            "kind": "difficulty-calibration",
            "verdict": "pass",
            "reason": "calibration_passed",
            "band": {"min": 0.1, "max": 0.9},
            "rewards": [0.7, 0.8, 0.75, 0.75, 0.75],
            "mean_reward": 0.75,
            "trials": [],
        }
        feedback = compact_feedback(legacy)
        self.assertEqual(feedback["verdict"], "pass")
        self.assertEqual(feedback["band"], {"min": 0.1, "max": 0.9})
        self.assertIsNone(feedback["max_reward"])
        self.assertEqual(feedback["rewards"], legacy["rewards"])

    async def test_feedback_carries_solver_trace_and_answer(self):
        self.spec = {
            "rewards": [1.0] * 5,
            "trajectory": lambda index: {
                "steps": [
                    {"step_id": 1, "source": "user", "message": "solve the task"},
                    {"step_id": 2, "source": "agent", "reasoning_content": "compute it",
                     "tool_calls": [{"function_name": "Bash",
                                     "arguments": {"command": "python3 solve.py"}}]},
                ],
                "final_metrics": {"total_prompt_tokens": 10, "total_completion_tokens": 2,
                                  "total_cost_usd": 0.1},
            },
            "answers": lambda index: {"result": 1.0},
        }
        await self.run_calibration()
        feedback = compact_feedback(self.report())
        trial = feedback["trials"][0]
        self.assertEqual(trial["trace"]["steps"], 2)
        self.assertEqual(trial["trace"]["agent_steps"][0]["tools"][0]["tool"], "Bash")
        self.assertEqual(trial["trace"]["agent_steps"][0]["tools"][0]["input"], "python3 solve.py")
        self.assertEqual(trial["answer"][0]["path"], "app/answer.json")
        self.assertIn("result", trial["answer"][0]["content"])

    async def test_below_band_is_too_hard(self):
        self.spec = {"rewards": [0, 0, 0, 0.1, 0]}
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "mean_below_band")
        self.assertEqual(report["findings"][0]["id"], "calibration-mean-below-band")
        self.assertIn("too hard", report["findings"][0]["issue"])

    async def test_missing_reward_never_falls_back_to_pass_or_reward_txt(self):
        self.spec = {
            "rewards": [0.5, 0.5, None, 0.5, 0.5],
            "exceptions": [None, None, "RewardFileNotFoundError", None, None],
            "reward_valid": [True, True, False, True, True],
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "invalid_rewards")
        self.assertEqual(report["valid_rewards"], 4)
        self.assertIsNone(report["mean_reward"])
        self.assertIsNone(report["reward"])
        self.assertAlmostEqual(report["partial_mean_reward"], 0.5)
        self.assertEqual(report["findings"][0]["id"], "calibration-invalid-rewards")
        self.assertNotIn(1.0, report["rewards"])
        self.assertEqual(report["trials"][2]["reason"], "reward_file_missing")
        self.assertIn("do not add a PASS/FAIL", report["findings"][0]["action"])

    async def test_prefix_reward_txt_is_invalid_even_with_pass_stdout(self):
        self.spec = {
            "rewards": [1.0] * 5,
            "reward_valid": [True] * 5,
            "pass_fallback": True,
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "invalid_rewards")
        self.assertEqual(report["valid_rewards"], 0)
        self.assertEqual(
            report["trials"][0]["reason"], "reward_txt_not_single_finite_number"
        )
        self.assertEqual(report["trials"][0]["reward"], None)

    async def test_bare_numeric_json_is_not_a_reward_txt_fallback(self):
        self.spec = {
            "rewards": [0.4] * 5,
            "reward_valid": [True] * 5,
            "reward_json": [0.4] * 5,
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["trials"][0]["reason"], "reward_file_missing")

    async def test_reward_json_object_is_invalid(self):
        self.spec = {
            "rewards": [0.4] * 5,
            "reward_valid": [True] * 5,
            "reward_json": [{"reward": 0.4}] * 5,
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["valid_rewards"], 0)
        self.assertEqual(report["trials"][0]["reason"], "reward_file_missing")

    async def test_missing_artifact_with_a_reward_is_not_a_calibration_sample(self):
        self.spec = {"rewards": [0.5] * 5, "missing_artifact": True}
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["valid_rewards"], 0)
        self.assertEqual(report["trials"][0]["reason"], "missing_answer_artifact")

    async def test_reward_valid_false_is_not_authenticated(self):
        self.spec = {
            "rewards": [0.5] * 5,
            "reward_valid": [True, True, False, True, True],
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["valid_rewards"], 4)
        self.assertEqual(report["trials"][2]["reason"], "unauthenticated_reward")

    async def test_reward_out_of_range_is_invalid(self):
        self.spec = {"rewards": [0.5, 0.5, 1.5, 0.5, 0.5]}
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["trials"][2]["reason"], "reward_out_of_range")

    async def test_model_rate_limit_raises_infrastructure(self):
        self.spec = {
            "rewards": [0.5, 0.5, None, 0.5, 0.5],
            "exceptions": [None, None, "ApiRateLimitError", None, None],
            "reward_valid": [True, True, False, True, True],
        }
        with self.assertRaises(InfrastructureFailure) as caught:
            await self.run_calibration()
        failure = caught.exception
        self.assertEqual(failure.operation, "rollout.trial")
        self.assertEqual(failure.component, "model_gateway")
        self.assertEqual(failure.cause_type, "ApiRateLimitError")
        self.assertTrue(failure.retryable)
        self.assertTrue((self.work / "infrastructure.json").exists())
        self.assertFalse((self.work / "report.json").exists())

    async def test_environment_timeout_raises_infrastructure(self):
        self.spec = {
            "rewards": [None] * 5,
            "exceptions": ["EnvironmentStartTimeoutError"] * 5,
            "reward_valid": [False] * 5,
        }
        with self.assertRaises(InfrastructureFailure) as caught:
            await self.run_calibration()
        failure = caught.exception
        self.assertEqual(failure.component, "e2b")
        self.assertTrue(failure.retryable)

    async def test_auth_error_is_non_retryable_infrastructure(self):
        self.spec = {
            "rewards": [None] * 5,
            "exceptions": ["AgentAuthenticationError"] * 5,
            "reward_valid": [False] * 5,
        }
        with self.assertRaises(InfrastructureFailure) as caught:
            await self.run_calibration()
        self.assertFalse(caught.exception.retryable)

    async def test_verifier_timeout_is_task_failure(self):
        self.spec = {
            "rewards": [None] * 5,
            "exceptions": ["VerifierTimeoutError"] * 5,
            "reward_valid": [False] * 5,
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "invalid_rewards")
        self.assertEqual(report["trials"][0]["phase"], "verifier")
        self.assertTrue(report["trials"][0]["timeout"])
        self.assertIn("verifier", report["findings"][0]["action"].lower())

    async def test_agent_timeout_is_invalid_even_with_authenticated_reward(self):
        self.spec = {
            "rewards": [0.4] * 5,
            "exceptions": ["AgentTimeoutError"] * 5,
            "reward_valid": [True] * 5,
        }
        report = await self.run_calibration()
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "invalid_rewards")
        self.assertEqual(report["valid_rewards"], 0)
        self.assertTrue(all(row["timeout"] for row in report["trials"]))
        self.assertTrue(all(row["reward"] == 0.4 for row in report["trials"]))
        self.assertEqual(len(report["diagnostics"]["timeouts"]), 5)

    async def test_unexpected_trial_count_raises(self):
        self.spec = {"rewards": [0.5] * 4, "count": 4}
        with self.assertRaises(InfrastructureFailure) as caught:
            await self.run_calibration()
        self.assertEqual(caught.exception.cause_type, "UnexpectedTrialCount")

    async def test_candidate_changed_during_job_raises(self):
        self.spec = {"rewards": [0.5] * 5, "mutate": True}
        with self.assertRaises(InfrastructureFailure) as caught:
            await self.run_calibration()
        self.assertEqual(caught.exception.cause_type, "CandidateChanged")
        self.assertFalse(caught.exception.retryable)

    async def test_free_form_category_is_accepted(self):
        self.task = make_task(self.root / "other", category="network-intrusion")
        report = await self.calibrator()(self.task, self.work)
        self.assertEqual(report["verdict"], "pass")
        self.assertTrue(self.commands)

    async def test_agent_network_is_refused_by_default(self):
        self.task = make_task(self.root / "network", network="public")
        report = await self.calibrator()(self.task, self.work)
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "task_scope_refused")
        self.assertEqual(self.commands, [])

    async def test_template_builder_task_failure_returns_report(self):
        async def builder(plan, candidate, base_template, digest):
            raise _TaskFailure(
                "task_contract_error",
                [{"id": "calibration-template-material", "issue": "bad RUN",
                  "evidence": "RUN exited nonzero", "action": "fix the RUN step"}],
            )

        calibrator = RolloutCalibrator(
            model=CALIBRATION_MODEL, template_id=None, base_template="base-test",
            template_builder=builder, harbor_runner=self.fake_runner,
            allowed_hosts=("10.0.0.1",),
            env={"E2B_API_KEY": "test-key", "ANTHROPIC_AUTH_TOKEN": "test-token"},
        )
        report = await calibrator(self.task, self.work)
        self.assertEqual(report["verdict"], "fail")
        self.assertEqual(report["reason"], "task_contract_error")
        self.assertEqual(report["findings"][0]["id"], "calibration-template-material")
        self.assertEqual(self.commands, [])

    async def test_template_builder_timeout_is_infrastructure(self):
        async def builder(plan, candidate, base_template, digest):
            raise TimeoutError("build timed out")

        calibrator = RolloutCalibrator(
            model=CALIBRATION_MODEL, template_id=None, base_template="base-test",
            template_builder=builder, harbor_runner=self.fake_runner,
            allowed_hosts=("10.0.0.1",),
            env={"E2B_API_KEY": "test-key", "ANTHROPIC_AUTH_TOKEN": "test-token"},
        )
        with self.assertRaises(InfrastructureFailure) as caught:
            await calibrator(self.task, self.work)
        self.assertEqual(caught.exception.operation, "rollout.template.build")
        self.assertEqual(caught.exception.component, "e2b")
        self.assertTrue(caught.exception.retryable)

    async def test_native_template_requests_the_rollout_resources(self):
        config, shared = inspect_task(self.task)
        plan = plan_template(self.task, config, shared)
        calibrator = RolloutCalibrator(model=CALIBRATION_MODEL, base_template="base-test", pool="pilot")
        self.work.mkdir()
        with (
            patch.dict(os.environ, {"E2B_API_KEY": "test-key"}),
            patch("pipeline_runner.backends.rollout._template_builder"),
            patch("e2b.AsyncTemplate.build", new_callable=AsyncMock) as build,
        ):
            build.return_value = SimpleNamespace(template_id="built-template")
            info = await calibrator._template(self.task, plan, release_digest(self.task), self.work)

        options = build.await_args.kwargs
        self.assertEqual((options["cpu_count"], options["memory_mb"], options["min_free_disk_mb"]),
                         (2, 4096, 10240))
        self.assertEqual(info["storage_mb"], 10240)

    async def test_missing_credentials_is_infrastructure(self):
        calibrator = RolloutCalibrator(
            model=CALIBRATION_MODEL, template_id=self.template_id,
            harbor_runner=self.fake_runner, allowed_hosts=("10.0.0.1",),
            env={"E2B_API_KEY": "test-key"},
        )
        with self.assertRaises(InfrastructureFailure) as caught:
            await calibrator(self.task, self.work)
        self.assertEqual(caught.exception.cause_type, "MissingModelCredential")
        self.assertFalse(caught.exception.retryable)


class TemplatePlanCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def inspect(self, task):
        config, shared = inspect_task(task)
        return config, plan_template(task, config, shared)

    def test_easy_difficulty_uses_hard_only_calibration_hint(self):
        task = make_task(self.root, difficulty="easy")
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        self.assertEqual(
            caught.exception.findings[0]["action"],
            "Calibrate the selected candidate.",
        )

    def test_medium_difficulty_remains_directly_calibratable(self):
        task = make_task(self.root, difficulty="medium")
        config, plan = self.inspect(task)
        self.assertEqual(config["metadata"]["difficulty"], "medium")
        self.assertEqual(plan["user"], "agent")

    def test_resource_floor_preserves_larger_explicit_requests(self):
        task = make_task(self.root)
        config, shared = inspect_task(task)
        plan = plan_template(task, config, shared)
        self.assertEqual((plan["cpus"], plan["memory_mb"], plan["storage_mb"]), (2, 4096, 10240))
        config["environment"].update(cpus=4, memory_mb=8192, storage_mb=16384)
        plan = plan_template(task, config, shared)
        self.assertEqual((plan["cpus"], plan["memory_mb"], plan["storage_mb"]), (4, 8192, 16384))

    def test_replays_and_resolves_environment_sources(self):
        task = make_task(self.root)
        _, plan = self.inspect(task)
        copies = [step for step in plan["steps"] if step["kind"] == "copy"]
        self.assertEqual(len(copies), 1)
        self.assertEqual(copies[0]["items"][0]["source"], "data")
        self.assertEqual(copies[0]["items"][0]["dest"], "/app/data")
        self.assertTrue(copies[0]["items"][0]["is_dir"])
        self.assertEqual(plan["user"], "agent")
        self.assertEqual(plan["workdir"], "/app")
        runs = [step["cmd"] for step in plan["steps"] if step["kind"] == "run"]
        self.assertTrue(any("apt-get update" in cmd for cmd in runs))
        self.assertTrue(any("--break-system-packages" in cmd for cmd in runs))
        self.assertTrue(any("id -u agent" in cmd for cmd in runs))

    def test_missing_copy_source_is_task_failure(self):
        dockerfile = CANONICAL_HEADER + "COPY nope/ /app/nope/\n" + CANONICAL_TAIL
        task = make_task(self.root, dockerfile=dockerfile)
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        self.assertEqual(caught.exception.reason, "task_contract_error")
        self.assertIn("absent from environment", caught.exception.findings[0]["issue"].lower())

    def test_environment_prefixed_copy_gets_context_hint(self):
        dockerfile = CANONICAL_HEADER + "COPY environment/data/ /app/data/\n" + CANONICAL_TAIL
        task = make_task(self.root, dockerfile=dockerfile)
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        ids = {item["id"] for item in caught.exception.findings}
        self.assertIn("calibration-copy-context", ids)

    def test_copy_from_tests_outside_environment_is_rejected(self):
        dockerfile = CANONICAL_HEADER + "COPY tests/data/ /app/data/\n" + CANONICAL_TAIL
        task = make_task(self.root, dockerfile=dockerfile)
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        self.assertIn("absent from environment", caught.exception.findings[0]["issue"].lower())

    def test_materializes_only_exact_environment_sources(self):
        task = make_task(self.root)
        _, plan = self.inspect(task)
        with tempfile.TemporaryDirectory() as tmp:
            staging = Path(tmp)
            _materialize(plan, task, staging)
            files = sorted(path.relative_to(staging).as_posix() for path in staging.rglob("*") if path.is_file())
            self.assertEqual(files, ["step-0006/app/data/input.csv"])
            self.assertFalse(any("tests/" in name for name in files))

    def test_file_to_directory_copy_keeps_basename(self):
        dockerfile = CANONICAL_HEADER + "COPY data/input.csv /app/renamed/\n" + CANONICAL_TAIL
        task = make_task(self.root, dockerfile=dockerfile)
        _, plan = self.inspect(task)
        copy = [step for step in plan["steps"] if step["kind"] == "copy"][0]
        self.assertFalse(copy["items"][0]["is_dir"])
        self.assertEqual(copy["items"][0]["dest"], "/app/renamed/input.csv")

    def test_add_instruction_is_rejected_explicitly(self):
        dockerfile = CANONICAL_HEADER + "ADD data/input.csv /app/input.csv\n" + CANONICAL_TAIL
        task = make_task(self.root, dockerfile=dockerfile)
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        self.assertIn("ADD is not supported", caught.exception.findings[0]["issue"])

    def test_env_is_expanded_in_directive_order_without_final_value_leak(self):
        dockerfile = (
            CANONICAL_HEADER
            + 'ENV STAGE=first\nRUN echo "$STAGE" > /tmp/first\n'
            + 'ENV STAGE=second\nRUN echo "$STAGE" > /tmp/second\n'
            + "COPY data/ /app/data/\n"
            + CANONICAL_TAIL
        )
        task = make_task(self.root, dockerfile=dockerfile)
        _, plan = self.inspect(task)
        runs = [step["cmd"] for step in plan["steps"] if step["kind"] == "run"]
        self.assertIn('echo "first" > /tmp/first', runs)
        self.assertIn('echo "second" > /tmp/second', runs)
        self.assertEqual(plan["env"]["STAGE"], "second")

    def test_multi_stage_dockerfile_is_rejected(self):
        dockerfile = (
            "FROM ubuntu:22.04 AS build\n"
            + CANONICAL_HEADER
            + CANONICAL_TAIL
        )
        task = make_task(self.root, dockerfile=dockerfile)
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        self.assertIn("Multi-stage", caught.exception.findings[0]["issue"])

    def test_root_user_is_rejected(self):
        dockerfile = (
            CANONICAL_HEADER
            + "RUN mkdir -p /app && chown -R agent:agent /app /home/agent\n"
            + "USER root\n"
        )
        task = make_task(self.root, dockerfile=dockerfile)
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        self.assertIn("non-root", caught.exception.findings[0]["issue"])

    def test_top_level_solution_is_rejected(self):
        task = make_task(self.root)
        (task / "solution").mkdir()
        (task / "solution" / "solve.sh").write_text("exit 0\n")
        with self.assertRaises(_TaskFailure) as caught:
            self.inspect(task)
        self.assertIn("outside the audited task tree", caught.exception.findings[0]["issue"])

    def test_harbor_command_is_blind_five_concurrent_and_sage(self):
        task = make_task(self.root)
        command = build_harbor_command(
            task, "tpl", self.root / "jobs", "cal",
            model=CALIBRATION_MODEL,
            allowed_hosts=("10.0.0.1", "10.0.0.2"),
        )
        self.assertEqual(command[command.index("-p") + 1], str(task))
        self.assertEqual(command[command.index("-k") + 1], "5")
        self.assertEqual(command[command.index("-n") + 1], "5")
        self.assertEqual(command[command.index("-r") + 1], "0")
        self.assertEqual(command[command.index("-a") + 1], "claude-code")
        self.assertEqual(command[command.index("-m") + 1], CALIBRATION_MODEL)
        self.assertIn("prebuilt_template_id=tpl", command)
        self.assertIn("X-E2B-Pool", command[2])
        self.assertEqual(command.count("--allow-agent-host"), 2)
        self.assertNotIn("--ve", command)

    def test_compound_run_account_commands_are_idempotent(self):
        compound = _rewrite_run(
            "pip install --no-cache-dir numpy==1.26.4 && useradd --create-home --shell /bin/bash agent"
        )
        self.assertEqual(
            compound,
            "python3 -m pip install --break-system-packages --no-cache-dir numpy==1.26.4 "
            "&& (id -u agent >/dev/null 2>&1 || useradd --create-home --shell /bin/bash agent)",
        )
        chained = _rewrite_run(
            'groupadd -r agent && useradd -r -g agent -m agent && chown -R agent:agent /app && echo "useradd agent"'
        )
        self.assertEqual(
            chained,
            '(getent group agent >/dev/null 2>&1 || groupadd -r agent) '
            '&& (id -u agent >/dev/null 2>&1 || useradd -r -g agent -m agent) '
            '&& chown -R agent:agent /app && echo "useradd agent"',
        )
        already = _rewrite_run("id -u agent >/dev/null 2>&1 || useradd --create-home agent")
        self.assertEqual(already, "id -u agent >/dev/null 2>&1 || useradd --create-home agent")

    def test_build_error_detail_surfaces_stderr_and_redacts_secrets(self):
        lines = [
            "[info] [builder 4/12] [stderr]: ANTHROPIC_API_KEY=sk-ant-1234567890abcdef",
            "[info] [builder 4/12] [stderr]: useradd: user 'agent' already exists",
            "[error] Build failed: failed to run command: exit status 9",
        ]
        detail = _build_error_detail(lines, RuntimeError("exit status 9"))
        self.assertIn("useradd: user 'agent' already exists", detail)
        self.assertIn("exit status 9", detail)
        self.assertNotIn("sk-ant-1234567890abcdef", detail)
        self.assertIn("calibration/template.log", detail)


if __name__ == "__main__":
    unittest.main()
