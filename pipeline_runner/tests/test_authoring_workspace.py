"""Exercise shared workspace file lifetimes without running agents or E2B."""

import asyncio
import tempfile
import unittest
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pipeline_runner.backends.e2b import E2BBackend, E2BStage, VerifierModel
from pipeline_runner.backends.egress import RELAY_URL, ModelEndpoint


class LocalWorkspace:
    sandbox = SimpleNamespace(sandbox_id="local-fixture")
    unhealthy = False

    async def checked(self, command, *, cwd):
        proc = await asyncio.create_subprocess_exec(
            "bash", "-c", command, cwd=cwd,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await proc.communicate()
        if proc.returncode:
            raise AssertionError(stderr.decode())
        return stdout.decode()

    async def write_file(self, path, data):
        Path(path).write_bytes(data)


class LocalStage(E2BStage):
    async def _read_archive(self, path, limit, *, destination=None):
        data = Path(path).read_bytes()
        assert len(data) <= limit
        if destination is not None:
            destination.write(data)
            return None
        return data


class SharedWorkspaceTest(unittest.IsolatedAsyncioTestCase):
    async def test_pinned_harbor_sends_claude_to_the_relay_not_the_controller_url(self):
        from harbor.models.agent.context import AgentContext

        upstream = "https://api.example.test/anthropic"
        verifier = VerifierModel("vendor/test-verifier-model", ModelEndpoint.parse("https://verify.example.test"),
                                 "verifier-test-token")
        backend = E2BBackend(template="template", pool="pilot", model="test-model", timeout=60,
                             claude_user="agent", model_endpoint=ModelEndpoint.parse(upstream), max_turns=40,
                             verifier=verifier)
        sandbox = SimpleNamespace(sandbox_id="test-vm")
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {
            "ANTHROPIC_BASE_URL": upstream, "ANTHROPIC_AUTH_TOKEN": "test-token",
            "ANTHROPIC_API_KEY": "primary-key", "CLAUDE_CODE_OAUTH_TOKEN": "primary-oauth",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL": "primary-haiku",
            "LITELLM_LOCAL_MODEL_COST_MAP": "True",
        }, clear=True):
            async def agent_env(role):
                stage = backend.stage(SimpleNamespace(sandbox=sandbox), "/tmp/mock", Path(td), role)
                agent = stage.agent
                agent.environment_logs_dir = PurePosixPath("/tmp/mock/session")
                with patch.object(agent, "exec_as_agent", new_callable=AsyncMock) as execute:
                    await agent.run("Fixture prompt", object(), AgentContext())
                return next(call.kwargs["env"] for call in execute.await_args_list
                            if "--output-format=stream-json" in call.kwargs["command"])

            build_env = await agent_env("task-construction")
            self.assertEqual(build_env["ANTHROPIC_BASE_URL"], RELAY_URL)
            self.assertEqual(build_env["ANTHROPIC_API_KEY"], "primary-key")
            verify_env = await agent_env("verifier-authoring")
            self.assertEqual(verify_env["ANTHROPIC_BASE_URL"], RELAY_URL)
            self.assertEqual(verify_env["ANTHROPIC_AUTH_TOKEN"], "verifier-test-token")
            self.assertFalse(verify_env.get("ANTHROPIC_API_KEY"))
            self.assertFalse(verify_env.get("CLAUDE_CODE_OAUTH_TOKEN"))
            self.assertEqual(verify_env["ANTHROPIC_MODEL"], verifier.model)
            self.assertEqual(verify_env["ANTHROPIC_DEFAULT_HAIKU_MODEL"], verifier.model)

            backend.verifier = VerifierModel("deepseek-flash-1017", backend.model_endpoint, None)
            with patch.dict("os.environ", {"ANTHROPIC_API_KEY": "", "CLAUDE_CODE_OAUTH_TOKEN": ""}):
                primary_verify_env = await agent_env("verifier-authoring")
            self.assertEqual(primary_verify_env["ANTHROPIC_BASE_URL"], RELAY_URL)
            self.assertEqual(primary_verify_env["ANTHROPIC_AUTH_TOKEN"], "test-token")
            self.assertEqual(primary_verify_env["ANTHROPIC_MODEL"], "deepseek-flash-1017")

    async def test_pinned_harbor_uses_per_stage_config_and_does_not_resume(self):
        from harbor.agents.installed.claude_code import ClaudeCode
        from harbor.models.agent.context import AgentContext

        with tempfile.TemporaryDirectory() as td:
            logs = PurePosixPath("/fixture/workspace/.x5-logs/this-stage")
            agent = ClaudeCode(logs_dir=Path(td), skip_install=True)
            agent.environment_logs_dir = logs
            with patch.object(agent, "_resolve_auth_env", return_value={}), patch.object(
                agent, "exec_as_agent", new_callable=AsyncMock,
            ) as execute:
                await agent.run("Fixture prompt", object(), AgentContext())
            command = next(call.kwargs for call in execute.await_args_list
                           if "--output-format=stream-json" in call.kwargs["command"])
            self.assertEqual(command["env"]["CLAUDE_CONFIG_DIR"], str(logs / "sessions"))
            self.assertNotIn("--resume", command["command"])
            self.assertNotIn("--continue", command["command"])
            self.assertNotIn("--no-session-persistence", command["command"])

    async def test_uncapped_backend_omits_max_turns_from_claude_command(self):
        from harbor.models.agent.context import AgentContext

        upstream = "https://api.example.test"
        backend = E2BBackend(template="template", pool="pilot", model="test-model", timeout=60,
                             claude_user="agent", model_endpoint=ModelEndpoint.parse(upstream),
                             max_turns=None)
        environment = SimpleNamespace(sandbox=SimpleNamespace(sandbox_id="test-vm"))
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {
            "ANTHROPIC_BASE_URL": upstream, "ANTHROPIC_AUTH_TOKEN": "test-token",
            "LITELLM_LOCAL_MODEL_COST_MAP": "True",
        }, clear=True):
            agent = backend.stage(environment, "/tmp/mock", Path(td), "task-construction").agent
            agent.environment_logs_dir = PurePosixPath("/tmp/mock/session")
            with patch.object(agent, "exec_as_agent", new_callable=AsyncMock) as execute:
                await agent.run("Fixture prompt", object(), AgentContext())
            command = next(call.kwargs["command"] for call in execute.await_args_list
                           if "--output-format=stream-json" in call.kwargs["command"])
            self.assertNotIn("--max-turns", command)

    async def test_stage_preassigns_one_session_and_repair_command_only_resumes_it(self):
        from harbor.agents.installed.claude_code import ClaudeCode
        from harbor.models.agent.context import AgentContext

        upstream = "https://api.example.test/anthropic"
        session = "550e8400-e29b-41d4-a716-446655440000"
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {
            "ANTHROPIC_BASE_URL": upstream, "ANTHROPIC_AUTH_TOKEN": "test-token",
            "LITELLM_LOCAL_MODEL_COST_MAP": "True",
        }, clear=True):
            agent = ClaudeCode(
                logs_dir=Path(td), skip_install=True, disable_web_search=True,
                max_turns=40, permission_mode="bypassPermissions",
                disallowed_tools="Workflow,Agent",
            )
            agent.environment_logs_dir = PurePosixPath("/fixture/workspace/.x5-logs/stage")
            calls = []

            async def capture(environment, command, env=None, cwd=None, timeout_sec=None):
                calls.append((command, dict(env or {})))
                return None

            agent.exec_as_agent = capture
            stage = E2BStage(
                SimpleNamespace(sandbox=SimpleNamespace(sandbox_id="test-vm")),
                agent, object, "/tmp/mock", 60, history=[], role="task-construction",
            )
            stage._session_id = session
            await agent.run("Fixture prompt", object(), AgentContext())

            self.assertEqual(len(calls), 2)
            self.assertNotIn("--session-id", calls[0][0])
            command, env = calls[-1]
            self.assertIn(f"--session-id {session}", command)
            self.assertIn("--print 2>&1 | tee ", command)
            self.assertNotIn("--resume", command)
            self.assertNotIn("--continue", command)
            self.assertTrue(stage._session_injected)
            self.assertTrue(any(key.startswith("CLAUDE_CODE_INSTRUCTION_") for key in env))

            plan = stage._repair_plan("format feedback")
            self.assertIsNotNone(plan)
            self.assertIn(f"--resume {session}", plan.command)
            self.assertNotIn(f"--session-id {session}", plan.command)
            self.assertIn("| tee -a ", plan.command)
            key, = [key for key in plan.env if key.startswith("CLAUDE_CODE_INSTRUCTION_")]
            self.assertEqual(plan.env[key], "format feedback")

    async def test_retains_work_and_sessions_without_carrying_stale_deliverables(self):
        class FixtureAgent:
            def __init__(self, test, index):
                self.test, self.index = test, index

            async def run(self, prompt, env, _):
                work = Path(env.cwd)
                self.test.assertEqual((work / "inbox/marker").read_text(), str(self.index))
                self.test.assertEqual((work / ".claude/marker").read_text(), str(self.index))
                self.test.assertEqual(list((work / "outbox").iterdir()), [])
                auto_loaded = ("CLAUDE.md", "CLAUDE.local.md", ".mcp.json")
                for name in auto_loaded:
                    self.test.assertFalse((work / name).exists())
                if self.index:
                    self.test.assertEqual((work / "agent_workspace/notes").read_text(), "work file")
                    self.test.assertEqual((work / "work.txt").read_text(), "another work file")
                    role, pointer = history[-1]
                    self.test.assertIn(f"- {role}: {pointer}", prompt)
                    self.test.assertEqual((work / pointer / "fixture-session.jsonl").read_text(), "native fixture")
                    self.test.assertNotIn("native fixture", prompt)
                (work / "agent_workspace/notes").write_text("work file")
                (work / "work.txt").write_text("another work file")
                for name in auto_loaded:
                    (work / name).write_text("stale fixture config")
                (work / "outbox" / f"stage-{self.index}.json").write_text("{}")
                projects = Path(self.environment_logs_dir) / "sessions/projects"
                projects.mkdir(parents=True)
                (projects / "fixture-session.jsonl").write_text("native fixture")

        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            root = private / "vm"
            root.mkdir()
            env = LocalWorkspace()
            history = []
            for index, role in enumerate(("data-qualification", "task-construction", "verifier-authoring")):
                request, response = private / f"request-{index}", private / f"response-{index}"
                for directory in ("inbox", ".claude"):
                    target = request / directory
                    target.mkdir(parents=True)
                    (target / "marker").write_text(str(index))
                stage = LocalStage(env, FixtureAgent(self, index), object, root, 10, history=history, role=role)
                await stage.run(request, response, "Current fixture prompt")
                self.assertEqual([f.name for f in response.iterdir()], [f"stage-{index}.json"])
