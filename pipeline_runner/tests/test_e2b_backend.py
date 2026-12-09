import asyncio
import hashlib
import json
import os
import re
import shutil
import tempfile
import types
import unittest
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.backends.e2b import E2BBackend, HarborE2BEnvironment, VerifierModel
from pipeline_runner.backends.egress import RELAY_URL, ModelEndpoint
from pipeline_runner.backends.paper_nfs import (
    NFS_SERVER, PAPER_MOUNT_DIR, PaperNFS, write_paper_reference,
)
from pipeline_runner.packaging.artifacts import ArtifactError, pack, packed_archive, unpack
from pipeline_runner.runtime.failures import InfrastructureFailure, diagnostics
from pipeline_runner.runtime.sandbox import (
    BUILD_SANDBOX, HACK_CHECK_SANDBOX, SandboxSlot,
)

FAKE_ENVD_PORT = 49152
FAKE_CONNECTION_CONFIG = types.SimpleNamespace(
    ConnectionConfig=types.SimpleNamespace(envd_port=FAKE_ENVD_PORT),
)


class CommandExitException(Exception):
    def __init__(self, code):
        self.exit_code, self.stdout, self.stderr = code, "", "private command output"


def command_result(stdout="", exit_code=0, stderr=""):
    return types.SimpleNamespace(exit_code=exit_code, stdout=stdout, stderr=stderr)


def write_fixture(root, name, text="{}"):
    path = root / name
    path.mkdir()
    (path / "result.json").write_text(text)
    return path


class FakeSandbox:
    def __init__(self, response, sandbox_id="test-vm", sandbox_root="/tmp/x5-stage.01234567"):
        self.sandbox_id = sandbox_id
        self.sandbox_root = sandbox_root
        self.response = response
        self.paper_mounted = None
        self.paper_digest = None

        async def run(command, **kw):
            if "mktemp" in command:
                return command_result(stdout=sandbox_root)
            if "/relay.py --start" in command:
                return command_result(stdout="model-egress-ready")
            if "umount /opt/x5-paper" in command:
                self.paper_mounted = None
                return command_result()
            if "if mountpoint -q /opt/x5-paper" in command:
                return command_result(
                    stdout=f"{self.paper_mounted}\n" if self.paper_mounted else "UNMOUNTED\n",
                )
            if "mount -t nfs" in command:
                match = re.search(r"mount -t nfs -o \S+ (\S+) /opt/x5-paper", command)
                self.paper_mounted = match.group(1) if match else None
                return command_result()
            if "options=$(findmnt" in command:
                return command_result()
            if "# x5-paper-digest" in command:
                return command_result(stdout=f"{self.paper_digest}\n" if self.paper_digest else "")
            return command_result()

        async def read(*args, **kwargs):
            async def chunks():
                yield self.response
            return chunks()

        self.commands = types.SimpleNamespace(run=AsyncMock(side_effect=run))
        self.files = types.SimpleNamespace(write=AsyncMock(), read=AsyncMock(side_effect=read))
        self.kill = AsyncMock()
        self.set_timeout = AsyncMock()


class FakeClaudeCode:
    def __init__(self, **config):
        self.config = config

    async def run(self, prompt, env, context):
        return await env.exec("claude --print", env={"FROM_TEST": prompt})


class RecordingClaudeCode(FakeClaudeCode):
    def __init__(self, **config):
        super().__init__(**config)
        self.prompt = None

    async def run(self, prompt, env, context):
        self.prompt = prompt
        return await super().run(prompt, env, context)


class SessionClaudeCode:
    """Mimic Harbor's ClaudeCode.exec_as_agent call shape without a real VM."""

    def __init__(self, **config):
        self.config = config
        self.prompts = []
        self.commands = []
        self.envs = []
        self.result_session = None
        self.omit_session = False
        self.result_error = False
        self.fail_repair = False
        self.fail_run = False

    async def run(self, prompt, env, context):
        if self.fail_run:
            raise RuntimeError("fixture agent failed")
        self.prompts.append(prompt)
        await self.exec_as_agent(env, command="mkdir -p fixture", env={})
        command = (
            'export PATH="$HOME/.local/bin:$PATH"; '
            'claude_code_instruction_fixture="${CLAUDE_CODE_INSTRUCTION_ABCDEF}"; '
            'unset CLAUDE_CODE_INSTRUCTION_ABCDEF; '
            'printf "%s" "${claude_code_instruction_fixture}" | '
            "claude --verbose --output-format=stream-json "
            "--permission-mode bypassPermissions --print 2>&1 | "
            f"tee {self.environment_logs_dir}/claude-code.txt"
        )
        await self.exec_as_agent(env, command=command, env={
            "CLAUDE_CODE_INSTRUCTION_ABCDEF": prompt,
            "ANTHROPIC_BASE_URL": "https://relay.test",
        })

    async def exec_as_agent(self, environment, command, env=None, cwd=None, timeout_sec=None):
        if "claude --verbose" not in command:
            return types.SimpleNamespace(return_code=0, stdout="", stderr="")
        self.commands.append(command)
        self.envs.append(dict(env or {}))
        match = re.search(r"--(?:session-id|resume) ([0-9a-f-]{36})", command)
        session = self.result_session
        if session is None and match is not None:
            session = match.group(1)
        event = {
            "type": "result", "subtype": "success", "is_error": self.result_error,
            "total_cost_usd": 0.25,
        }
        if not self.omit_session:
            event["session_id"] = session
        repair = "--resume" in command
        if repair and self.fail_repair:
            return types.SimpleNamespace(return_code=1, stdout=json.dumps(event) + "\n", stderr="")
        return types.SimpleNamespace(return_code=0, stdout=json.dumps(event) + "\n", stderr="")


class BackendTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        dns = patch.object(ModelEndpoint, "addresses", new_callable=AsyncMock,
                           return_value=["10.20.30.40"])
        self.resolve_addresses = dns.start()
        self.addCleanup(dns.stop)

    def mock_session(self, response=b"", claude=FakeClaudeCode, **options):
        sandbox = FakeSandbox(response)
        create = AsyncMock(return_value=sandbox)
        modules = {
            "e2b": types.SimpleNamespace(AsyncSandbox=types.SimpleNamespace(create=create)),
            "e2b.connection_config": FAKE_CONNECTION_CONFIG,
            "e2b.sandbox.commands.command_handle": types.SimpleNamespace(CommandExitException=CommandExitException),
            "harbor.agents.installed.claude_code": types.SimpleNamespace(ClaudeCode=claude),
            "harbor.models.agent.context": types.SimpleNamespace(AgentContext=object),
            "harbor.environments.base": types.SimpleNamespace(ExecResult=types.SimpleNamespace),
        }
        backend = E2BBackend(template="template", pool="pilot", model="test-model", timeout=60,
                             claude_user="user", model_endpoint=ModelEndpoint.parse("https://api.example.test"),
                             max_turns=40, **options)
        return backend, sandbox, create, patch.dict("sys.modules", modules)

    async def test_input_tar_is_released_after_upload_before_remote_extraction(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = write_fixture(root, "request")
            response = pack(fixture)
            backend, sandbox, _, modules = self.mock_session(response)
            tar_view = None
            events = []

            @contextmanager
            def tracked_archive(request, **options):
                nonlocal tar_view
                with packed_archive(request, **options) as payload:
                    tar_view = payload
                    yield payload

            async def upload(path, data, *, user):
                self.assertTrue(path.endswith("/.x5-transfer/request.tar"))
                self.assertEqual(data, response)
                events.append("upload")

            run = sandbox.commands.run.side_effect

            async def command(cmd, **kwargs):
                if cmd.startswith("tar --no-same-owner"):
                    with self.assertRaises(ValueError):
                        len(tar_view)
                    events.append("extract")
                elif cmd == "claude --print":
                    with self.assertRaises(ValueError):
                        len(tar_view)
                    events.append("agent")
                return await run(cmd, **kwargs)

            sandbox.commands.run.side_effect = command
            execution = {}
            with modules, patch("pipeline_runner.backends.e2b.packed_archive", new=tracked_archive):
                async with backend.session("task-construction", root) as stage:
                    sandbox.files.write = upload
                    await stage.run(fixture, root / "response", "fixture prompt", execution=execution)
            self.assertEqual(events, ["upload", "extract", "agent"])
            self.assertEqual(execution["input_sha256"], hashlib.sha256(response).hexdigest())

    async def test_pool_agent_commands_and_transfer(self):
        e2b = types.SimpleNamespace(AsyncSandbox=types.SimpleNamespace())
        exit_exception = type("CommandExitException", (Exception,), {})
        modules = {
            "e2b": e2b,
            "e2b.connection_config": FAKE_CONNECTION_CONFIG,
            "e2b.sandbox.commands.command_handle": types.SimpleNamespace(CommandExitException=exit_exception),
            "harbor.agents.installed.claude_code": types.SimpleNamespace(ClaudeCode=FakeClaudeCode),
            "harbor.models.agent.context": types.SimpleNamespace(AgentContext=object),
            "harbor.environments.base": types.SimpleNamespace(ExecResult=types.SimpleNamespace),
        }
        backend = E2BBackend(template="template", pool="pilot", model="test-model", timeout=60,
                             claude_user="user", model_endpoint=ModelEndpoint.parse("https://api.example.test"),
                             max_turns=40)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = root / "fixture"
            fixture.mkdir()
            (fixture / "result.json").write_text("{}")
            sandbox = FakeSandbox(pack(fixture))
            e2b.AsyncSandbox.create = AsyncMock(return_value=sandbox)
            with patch.dict("sys.modules", modules):
                async with backend.session("task-construction", root) as stage:
                    await stage.run(fixture, root / "response", "audit prompt")
                    await stage.run(fixture, root / "response-2", "same VM")
                    self.assertEqual(stage.id, "test-vm")
                    self.assertIn("Workflow", stage.agent.config["disallowed_tools"])
                self.assertEqual((root / "response/result.json").read_text(), "{}")

            self.assertEqual(e2b.AsyncSandbox.create.await_count, 1)
            self.assertEqual(e2b.AsyncSandbox.create.call_args.kwargs["api_headers"], {"X-E2B-Pool": "pilot"})
            self.assertNotIn("allow_internet_access", e2b.AsyncSandbox.create.call_args.kwargs)
            sandbox.kill.assert_awaited_once()
            calls = [call for call in sandbox.commands.run.call_args_list if "claude --print" in call.args[0]]
            self.assertEqual(len({call.kwargs["cwd"] for call in calls}), 2)
            self.assertEqual([call.kwargs["user"] for call in calls], ["user", "user"])
            cleanups = [call for call in sandbox.commands.run.call_args_list if call.args[0].startswith("rm -rf")]
            self.assertEqual(len(cleanups), 2)
            self.assertTrue(all(call.kwargs["user"] == "root" for call in cleanups))
            with patch.dict("sys.modules", modules):
                async with backend.session("reward-hack-audit", root) as stage:
                    self.assertIsNone(stage.agent.config["disallowed_tools"])
                    await stage.run(fixture, root / "audit", "read-only")
            with patch.dict("sys.modules", modules):
                async with backend.session("verifier-authoring", root) as stage:
                    self.assertEqual(stage.agent.config["disallowed_tools"], "Workflow,Agent")
            locks = [call for call in sandbox.commands.run.call_args_list if "chown -R" in call.args[0]]
            self.assertEqual(len(locks), 1)
            self.assertEqual(locks[0].kwargs["user"], "root")

    async def test_authoring_stages_share_fixed_workspace_with_stage_local_logs(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = root / "fixture"
            fixture.mkdir()
            (fixture / "result.json").write_text("{}")
            (fixture / "transcript.jsonl").write_text('{"type":"result","marker":"TRANSCRIPT-ONLY"}\n')
            payload = pack(fixture)
            backend, sandbox, create, modules = self.mock_session(payload, claude=RecordingClaudeCode)
            sandbox_root = "/tmp/x5-stage.01234567"
            workspace = f"{sandbox_root}/workspace"

            with modules:
                async with backend.authoring_session(root) as authoring:
                    stages = []
                    for role, marker in (
                        ("data-qualification", "QUALIFY-PROMPT-ONLY"),
                        ("task-construction", "BUILD-PROMPT-ONLY"),
                        ("verifier-authoring", "VERIFY-PROMPT-ONLY"),
                    ):
                        stage = authoring.stage(role)
                        await stage.run(fixture, root / f"response-{role}", f"{role} prompt {marker}")
                        stages.append(stage)

                    self.assertTrue(authoring.healthy)
                    self.assertEqual({stage.id for stage in stages}, {"test-vm"})
                    self.assertEqual({stage.root for stage in stages}, {sandbox_root})
                    self.assertEqual(len({id(stage.agent) for stage in stages}), 3)
                    self.assertEqual(
                        len({stage.agent.config["logs_dir"] for stage in stages}), 3,
                    )

                    remote_logs = [str(stage.agent.environment_logs_dir) for stage in stages]
                    self.assertEqual(len(set(remote_logs)), 3)
                    for remote in remote_logs:
                        self.assertRegex(
                            remote, rf"^{re.escape(workspace)}/\.x5-logs/[0-9a-f]{{32}}$",
                        )

                    commands = sandbox.commands.run.call_args_list
                    claude_calls = [call for call in commands if call.args[0] == "claude --print"]
                    self.assertEqual(len(claude_calls), 3)
                    self.assertEqual({call.kwargs["cwd"] for call in claude_calls}, {workspace})

                    required = {
                        "inbox", "outbox", ".claude", "CLAUDE.md", "CLAUDE.local.md", ".mcp.json",
                    }
                    resets = [
                        call for call in commands
                        if "rm -rf --" in call.args[0] and "test ! -L .x5-logs" in call.args[0]
                    ]
                    self.assertEqual(len(resets), 3)
                    for call in resets:
                        command = call.args[0]
                        self.assertEqual(call.kwargs["cwd"], sandbox_root)
                        self.assertIn("umask 077", command)
                        self.assertIn("mkdir -p -- outbox agent_workspace .x5-logs", command)
                        removed = set(command.split("rm -rf --", 1)[1].split(";", 1)[0].split())
                        self.assertLessEqual(required, removed)
                        self.assertFalse(removed & {"agent_workspace", ".x5-logs", "workspace"})
                    # Shared authoring never removes the workspace, agent_workspace or prior stage logs.
                    self.assertEqual(
                        [call for call in commands if "rm -rf" in call.args[0]], resets,
                    )

                    log_names = [remote.rsplit("/", 1)[1] for remote in remote_logs]
                    reset_names = [
                        re.search(r"mkdir -- \.x5-logs/([0-9a-f]{32})", call.args[0]).group(1)
                        for call in resets
                    ]
                    self.assertEqual(reset_names, log_names)
                    self.assertFalse(any(call.args[0].startswith(f"rm -rf -- {workspace}") for call in commands))

                    first, second, third = [stage.agent.prompt for stage in stages]
                    self.assertNotIn("Optional prior Claude Code sessions", first)
                    self.assertIn("Optional prior Claude Code sessions", second)
                    self.assertIn("Optional prior Claude Code sessions", third)
                    self.assertIn(f"- data-qualification: .x5-logs/{log_names[0]}/sessions/projects", second)
                    self.assertNotIn(f"- task-construction: .x5-logs/{log_names[1]}/sessions/projects", second)
                    self.assertIn(f"- data-qualification: .x5-logs/{log_names[0]}/sessions/projects", third)
                    self.assertIn(f"- task-construction: .x5-logs/{log_names[1]}/sessions/projects", third)
                    self.assertNotIn(f"- verifier-authoring: .x5-logs/{log_names[2]}/sessions/projects", third)
                    # Pointers are relative workspace paths, never absolute VM paths.
                    self.assertNotIn(sandbox_root, second)
                    self.assertNotIn(sandbox_root, third)
                    self.assertNotIn("--resume", second)
                    self.assertNotIn("--continue", second)
                    self.assertNotIn("--resume", third)
                    self.assertNotIn("--continue", third)
                    # Prior prompts, retained files and native transcripts are not copied into prompts.
                    self.assertNotIn("QUALIFY-PROMPT-ONLY", second)
                    self.assertNotIn("TRANSCRIPT-ONLY", second)
                    self.assertNotIn("BUILD-PROMPT-ONLY", third)
                    self.assertNotIn("TRANSCRIPT-ONLY", third)

            create.assert_awaited_once()
            sandbox.kill.assert_awaited_once()

    async def test_audit_repair_keeps_its_turn_until_the_sandbox_scope_closes(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            initial = write_fixture(root, "initial", '{"verdict":"bad"}')
            repaired = write_fixture(root, "repaired", '{"verdict":"pass"}')
            backend, sandbox, _, modules = self.mock_session(pack(initial), claude=SessionClaudeCode)
            sandbox.response = pack(initial)
            with modules:
                async with backend.session("reward-hack-audit", root) as stage:
                    await stage.run(initial, root / "audit-initial", "audit prompt")
                    session = stage._session_id
                    self.assertTrue(stage.can_repair)
                    self.assertEqual(
                        (root / "audit-initial/result.json").read_text(), '{"verdict":"bad"}',
                    )
                    sandbox.response = pack(repaired)
                    await stage.repair(root / "audit-repair", "invalid hack-audit verdict")
                    self.assertTrue(stage.can_repair)
                    self.assertEqual(
                        (root / "audit-repair/result.json").read_text(), '{"verdict":"pass"}',
                    )
                    self.assertEqual(len(stage.agent.commands), 2)
                    self.assertIn(f"--session-id {session}", stage.agent.commands[0])
                    self.assertIn(f"--resume {session}", stage.agent.commands[1])
                    self.assertNotIn("--session-id", stage.agent.commands[1])
                    self.assertFalse(any(
                        call.args[0].startswith("rm -rf -- ")
                        for call in sandbox.commands.run.call_args_list
                    ))
                self.assertFalse(stage.can_repair)
                cleanups = [
                    call for call in sandbox.commands.run.call_args_list
                    if call.args[0].startswith("rm -rf -- ")
                ]
                self.assertEqual(len(cleanups), 1)
                self.assertEqual(cleanups[0].kwargs["user"], "root")
                self.assertIn(f"{sandbox.sandbox_root}/turn-", cleanups[0].args[0])
            self.assertFalse(stage._workspace_retained)

    async def test_audit_repair_updates_the_existing_observer_trial(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = write_fixture(root, "fixture")
            repaired = write_fixture(root, "repaired", '{"verdict":"pass"}')
            backend, sandbox, _, modules = self.mock_session(pack(fixture), claude=SessionClaudeCode)
            sandbox.response = pack(fixture)
            updates = []

            class Observer:
                def __init__(self):
                    self.root = root / "observability"
                    self.root.mkdir()

                def update(self, execution, event, **fields):
                    execution.update(fields)
                    updates.append((event, fields, execution["id"]))

            observer = Observer()
            execution = {
                "id": "05-reward-hack-audit", "stage": "reward-hack-audit", "outer": 1,
                "started_at": "2026-01-01T00:00:00+00:00", "input_sha256": "fixture-digest",
                "skills": [".claude/skills/x5-1-reward-hack-audit"],
            }
            with modules:
                async with backend.session("reward-hack-audit", root) as stage:
                    archive = AsyncMock(return_value=True)
                    with patch.object(stage, "_archive", archive):
                        await stage.run(
                            fixture, root / "initial", "audit prompt",
                            observer=observer, execution=execution,
                        )
                        sandbox.response = pack(repaired)
                        await stage.repair(
                            root / "repair", "invalid verdict",
                            observer=observer, execution=execution,
                        )
                    self.assertEqual(archive.await_count, 2)
                    self.assertIs(archive.await_args_list[0].args[0], observer)
                    self.assertIs(archive.await_args_list[1].args[0], observer)
                    self.assertTrue(archive.await_args_list[1].kwargs["update"])
                    self.assertEqual(archive.await_args_list[1].args[1]["id"], execution["id"])
                    saved = [
                        fields for event, fields, _ in updates
                        if event == "repair_trajectory_saved"
                    ]
                    self.assertEqual(saved[-1]["trial"], execution["id"])

    async def test_authoring_repair_adds_history_once_and_invalidates_old_roles(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            build_fixture = write_fixture(root, "build", "{}")
            repaired = write_fixture(root, "repaired", '{"status":"ready"}')
            backend, sandbox, _, modules = self.mock_session(pack(build_fixture), claude=SessionClaudeCode)
            sandbox.response = b"not a tar"
            with modules:
                async with backend.authoring_session(root) as authoring:
                    build = authoring.stage("task-construction")
                    with self.assertRaises(ArtifactError):
                        await build.run(build_fixture, root / "build-initial", "build prompt")
                    self.assertTrue(build.can_repair)
                    self.assertEqual(authoring._history, [])
                    session = build._session_id

                    sandbox.response = pack(repaired)
                    await build.repair(root / "build-repair", "invalid construction.json")
                    self.assertEqual(
                        (root / "build-repair/result.json").read_text(), '{"status":"ready"}',
                    )
                    self.assertEqual(
                        authoring._history,
                        [("task-construction", f"{build._log_dir}/sessions/projects")],
                    )
                    await build.repair(root / "build-repair-2", "still invalid")
                    self.assertEqual(len(authoring._history), 1)

                    verify = authoring.stage("verifier-authoring")
                    self.assertFalse(build.can_repair)
                    sandbox.response = pack(build_fixture)
                    await verify.run(build_fixture, root / "verify", "verify prompt")
                    self.assertNotEqual(verify._session_id, session)
                    self.assertIn(
                        f"- task-construction: {build._log_dir}/sessions/projects",
                        verify.agent.prompts[-1],
                    )
                    with self.assertRaises(ArtifactError):
                        await build.repair(root / "stale-repair", "stale role")
                    self.assertFalse((root / "stale-repair").exists())
                self.assertFalse(build.can_repair)
                self.assertFalse(verify.can_repair)

    async def test_can_repair_rejects_local_input_agent_failure_and_unhealthy_vm(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = write_fixture(root, "fixture")
            backend, sandbox, _, modules = self.mock_session(pack(fixture), claude=SessionClaudeCode)
            sandbox.response = pack(fixture)
            with modules:
                async with backend.authoring_session(root) as authoring:
                    failed = authoring.stage("data-qualification")
                    failed.agent.fail_run = True
                    with self.assertRaises(RuntimeError):
                        await failed.run(fixture, root / "failed", "prompt")
                    self.assertFalse(failed.can_repair)
                    with self.assertRaises(ArtifactError):
                        await failed.repair(root / "failed-repair", "feedback")

                    bad_request = root / "bad-request"
                    bad_request.mkdir()
                    (bad_request / "link").symlink_to(root)
                    local = authoring.stage("task-construction")
                    with self.assertRaises(ArtifactError):
                        await local.run(bad_request, root / "local", "prompt")
                    self.assertFalse(local.can_repair)

                    healthy = authoring.stage("verifier-authoring")
                    await healthy.run(fixture, root / "healthy", "prompt")
                    self.assertTrue(healthy.can_repair)
                    healthy.environment.unhealthy = True
                    self.assertFalse(healthy.can_repair)
                    with self.assertRaises(InfrastructureFailure):
                        await healthy.repair(root / "unhealthy-repair", "feedback")

    async def test_repair_rejects_wrong_session_error_result_and_exhausted_deadline(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = write_fixture(root, "fixture")
            backend, sandbox, _, modules = self.mock_session(pack(fixture), claude=SessionClaudeCode)
            sandbox.response = pack(fixture)
            with modules:
                async with backend.authoring_session(root) as authoring:
                    wrong = authoring.stage("task-construction")
                    await wrong.run(fixture, root / "wrong-initial", "prompt")
                    wrong.agent.result_session = "00000000-0000-4000-8000-000000000000"
                    with self.assertRaises(ArtifactError):
                        await wrong.repair(root / "wrong-repair", "feedback")
                    self.assertFalse(wrong.can_repair)
                    self.assertFalse((root / "wrong-repair").exists())

                    missing = authoring.stage("task-construction")
                    await missing.run(fixture, root / "missing-initial", "prompt")
                    missing.agent.omit_session = True
                    with self.assertRaises(ArtifactError):
                        await missing.repair(root / "missing-repair", "feedback")
                    self.assertFalse(missing.can_repair)

                    nonzero = authoring.stage("task-construction")
                    await nonzero.run(fixture, root / "nonzero-initial", "prompt")
                    nonzero.agent.fail_repair = True
                    with self.assertRaises(ArtifactError):
                        await nonzero.repair(root / "nonzero-repair", "feedback")
                    self.assertFalse(nonzero.can_repair)

                    late = authoring.stage("task-construction")
                    await late.run(fixture, root / "late-initial", "prompt")
                    late._deadline = asyncio.get_running_loop().time() - 1
                    before = len(late.agent.commands)
                    with self.assertRaises(TimeoutError):
                        await late.repair(root / "late-repair", "feedback")
                    self.assertEqual(len(late.agent.commands), before)
                    self.assertTrue(late.can_repair)

    async def test_repair_updates_the_same_observer_trial_and_reports_it(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = write_fixture(root, "fixture")
            repaired = write_fixture(root, "repaired", '{"result":"repaired"}')
            backend, sandbox, _, modules = self.mock_session(pack(fixture), claude=SessionClaudeCode)
            sandbox.response = pack(fixture)
            updates = []

            class Observer:
                def __init__(self):
                    self.root = root / "observability"
                    self.root.mkdir()

                def update(self, execution, event, **fields):
                    execution.update(fields)
                    updates.append((event, fields, execution["id"]))

            observer = Observer()
            execution = {
                "id": "01-task-construction", "stage": "task-construction", "outer": 1, "inner": 1,
                "started_at": "2026-01-01T00:00:00+00:00", "input_sha256": "fixture-digest",
                "skills": [".claude/skills/x5-1-task-construction"],
            }
            with modules:
                async with backend.authoring_session(root) as authoring:
                    stage = authoring.stage("task-construction")
                    archive = AsyncMock(return_value=True)
                    with patch.object(stage, "_archive", archive):
                        await stage.run(
                            fixture, root / "initial", "prompt",
                            observer=observer, execution=execution,
                        )
                        sandbox.response = pack(repaired)
                        await stage.repair(
                            root / "repair", {"findings": [{"issue": "bad field"}]},
                            observer=observer, execution=execution,
                        )
                    self.assertEqual(archive.await_count, 2)
                    first, second = archive.await_args_list
                    self.assertFalse(first.kwargs.get("update", False))
                    self.assertTrue(second.kwargs["update"])
                    self.assertIs(second.args[0], observer)
                    self.assertEqual(second.args[1]["id"], execution["id"])
                    saved = [
                        fields for event, fields, _ in updates
                        if event == "repair_trajectory_saved"
                    ]
                    self.assertEqual(saved[-1]["trial"], execution["id"])
                    self.assertEqual(saved[-1]["repair"], 1)

    async def test_create_and_commands_classify_transport_but_keep_exit_results_and_cancellation(self):
        backend, sandbox, create, modules = self.mock_session()
        env = HarborE2BEnvironment(sandbox, "user", 60, types.SimpleNamespace)
        with modules:
            create.side_effect = ConnectionError("private provider payload")
            with self.assertRaises(InfrastructureFailure) as recorded:
                async with backend.session("task-construction", None):
                    self.fail("create failed; never enter the session")
            self.assertEqual(recorded.exception.operation, "e2b_create")
            self.assertNotIn("private provider payload", str(recorded.exception))
            sandbox.kill.assert_not_awaited()

            sandbox.commands.run.side_effect = CommandExitException(7)
            self.assertEqual((await env.exec("false")).return_code, 7)
            with self.assertRaises(ArtifactError):
                await env.checked("false")

            sandbox.commands.run.side_effect = TimeoutError("private command response")
            with self.assertRaises(InfrastructureFailure) as recorded:
                await env.exec("false")
            self.assertEqual(recorded.exception.sandbox, "test-vm")
            self.assertTrue(recorded.exception.retryable)

            sandbox.commands.run.side_effect = asyncio.CancelledError()
            with self.assertRaises(asyncio.CancelledError):
                await env.exec("false")

    async def test_workspace_cleanup_retires_vm_without_losing_completed_output(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = root / "fixture"
            fixture.mkdir()
            (fixture / "result.json").write_text("{}")
            backend, sandbox, _, modules = self.mock_session(pack(fixture))
            normal_run = sandbox.commands.run.side_effect

            async def run(command, **kwargs):
                if command.startswith("rm -rf"):
                    return command_result(exit_code=1)
                return await normal_run(command, **kwargs)

            sandbox.commands.run.side_effect = run
            sandbox.kill.side_effect = ConnectionError("private cleanup payload")
            issues = []
            with modules, diagnostics(lambda kind, fields: issues.append((kind, fields))):
                async with backend.session("task-construction", root) as stage:
                    self.assertFalse(stage.environment.unhealthy)
                    await stage.run(fixture, root / "response", "mock")
                    self.assertEqual((root / "response/result.json").read_text(), "{}")
                    self.assertTrue(stage.environment.unhealthy)
                    count = sandbox.commands.run.await_count
                    with self.assertRaises(InfrastructureFailure):
                        await stage.run(fixture, root / "response-2", "mock")
                    self.assertEqual(sandbox.commands.run.await_count, count)
            self.assertIn("workspace_cleanup_failed", [kind for kind, _ in issues])
            self.assertIn("sandbox_cleanup_failed", [kind for kind, _ in issues])
            self.assertNotIn("private", repr(issues))
            sandbox.kill.assert_awaited_once()

    async def test_cleanup_errors_preserve_primary_failure(self):
        backend, sandbox, _, modules = self.mock_session()
        primary = ArtifactError("primary")
        sandbox.kill.side_effect = ConnectionError()
        with tempfile.TemporaryDirectory() as td, modules:
            root = Path(td)
            with self.assertRaises(ArtifactError) as recorded:
                async with backend.session("task-construction", root) as stage:
                    with patch.object(stage, "_run", side_effect=primary), patch.object(
                        stage, "_cleanup", side_effect=TimeoutError(),
                    ):
                        await stage.run(root, root / "response", "mock")
            self.assertIs(recorded.exception, primary)
            self.assertTrue(stage.environment.unhealthy)

    async def test_authoring_workspace_reset_failure_retires_vm_and_retries_fresh(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = root / "fixture"
            fixture.mkdir()
            (fixture / "result.json").write_text("{}")
            payload = pack(fixture)
            agents = []

            class CapturingClaudeCode(RecordingClaudeCode):
                def __init__(self, **config):
                    super().__init__(**config)
                    agents.append(self)

            backend, first, create, modules = self.mock_session(payload, claude=CapturingClaudeCode)
            second = FakeSandbox(payload, sandbox_id="retry-vm", sandbox_root="/tmp/x5-stage.89abcdef")
            create.side_effect = [first, second]
            normal_run = first.commands.run.side_effect

            async def run(command, **kwargs):
                if "rm -rf -- inbox outbox .claude" in command:
                    return command_result(exit_code=1)
                return await normal_run(command, **kwargs)

            first.commands.run.side_effect = run
            authorings = []

            @asynccontextmanager
            async def factory():
                async with backend.authoring_session(root) as authoring:
                    authorings.append(authoring)
                    yield authoring

            async def execute(stage, dest):
                await stage.run(fixture, dest, "retry prompt")
                return dest

            issues = []
            with modules, diagnostics(lambda kind, fields: issues.append((kind, fields))), patch(
                "pipeline_runner.runtime.sandbox.STAGE_RETRY_DELAY", 0,
            ):
                async with SandboxSlot(factory) as slot:
                    outbox, sandbox_id = await slot.run(
                        "task-construction", root / "response", execute, shared=True,
                    )

            self.assertEqual(sandbox_id, "retry-vm")
            self.assertEqual((outbox / "result.json").read_text(), "{}")
            self.assertFalse((root / "response").exists())
            self.assertEqual(create.await_count, 2)
            self.assertEqual([authoring.id for authoring in authorings], ["test-vm", "retry-vm"])
            self.assertFalse(authorings[0].healthy)
            self.assertTrue(authorings[1].healthy)
            first.kill.assert_awaited_once()
            second.kill.assert_awaited_once()

            self.assertFalse(any(call.args[0] == "claude --print" for call in first.commands.run.call_args_list))
            self.assertEqual(len(agents), 2)
            self.assertIsNone(agents[0].prompt)
            retried = [call for call in second.commands.run.call_args_list if call.args[0] == "claude --print"]
            self.assertEqual([call.kwargs["cwd"] for call in retried], ["/tmp/x5-stage.89abcdef/workspace"])
            retry_prompt = agents[1].prompt
            self.assertNotIn("Optional prior Claude Code sessions", retry_prompt)
            self.assertNotIn("/tmp/x5-stage.01234567", retry_prompt)

            kinds = [kind for kind, _ in issues]
            self.assertIn("workspace_reset_failed", kinds)
            self.assertIn("stage_retry_scheduled", kinds)
            reset = next(fields for kind, fields in issues if kind == "workspace_reset_failed")
            self.assertEqual(reset["operation"], "e2b_workspace_reset")
            self.assertIs(reset["retryable"], True)
            self.assertEqual(reset["sandbox"], "test-vm")
            self.assertNotIn("private", repr(issues))

    async def test_sandbox_metadata_carries_batch_and_run_for_cleanup(self):
        backend, sandbox, create, modules = self.mock_session(batch="batch-1", run_id="run-1")
        with tempfile.TemporaryDirectory() as td, modules:
            async with backend.authoring_session(Path(td)):
                self.assertEqual(create.await_args.kwargs["metadata"], {
                    "x5.role": BUILD_SANDBOX, "x5.batch": "batch-1", "x5.run": "run-1",
                })

    async def test_sandbox_metadata_names_build_and_hack_check_without_renaming_stages(self):
        backend, sandbox, create, modules = self.mock_session()
        with tempfile.TemporaryDirectory() as td, modules:
            private = Path(td)
            async with backend.authoring_session(private) as authoring:
                self.assertEqual(create.await_args.kwargs["metadata"], {"x5.role": BUILD_SANDBOX})
                build = authoring.stage("task-construction")
                self.assertEqual(build.role, "task-construction")
            async with backend.session("reward-hack-audit", private) as audit:
                self.assertEqual(create.await_args.kwargs["metadata"], {"x5.role": HACK_CHECK_SANDBOX})
                self.assertEqual(audit.role, "reward-hack-audit")
        self.assertEqual(create.await_count, 2)
        self.assertEqual(sandbox.kill.await_count, 2)
        for call in create.await_args_list:
            self.assertEqual(call.kwargs["network"], {
                "allow_out": ["10.20.30.40"], "deny_out": ["0.0.0.0/0"], "allow_public_traffic": False,
            })
        for stage in (build, audit):
            self.assertEqual(stage.agent.config["extra_env"]["ANTHROPIC_BASE_URL"], RELAY_URL)
        policy_calls = [call for call in sandbox.commands.run.await_args_list if "nft -f" in call.args[0]]
        self.assertEqual(len(policy_calls), 2)
        self.assertTrue(all(call.kwargs["user"] == "root" for call in policy_calls))
        for call in policy_calls:
            rules = call.args[0]
            self.assertIn("policy drop;", rules)
            self.assertEqual(
                [line.strip() for line in rules.splitlines() if "meta skuid 0" in line],
                [f"meta skuid 0 tcp sport {FAKE_ENVD_PORT} tcp flags & (syn | ack) != syn accept"],
            )

    async def test_stage_timeout_reaches_sandbox_lifetime_with_lease_margin(self):
        backend, _, create, modules = self.mock_session()
        backend.timeout = 9000
        with tempfile.TemporaryDirectory() as td, modules:
            async with backend.authoring_session(Path(td)) as authoring:
                self.assertEqual(authoring.stage("task-construction").timeout, 9000)
        self.assertEqual(create.await_args.kwargs["timeout"], 9120)

    async def test_default_construction_pricing_is_written_before_the_agent_starts(self):
        backend, sandbox, _, modules = self.mock_session()
        backend.model = "deepseek-v4.1-flash-1017"
        backend.sage_model = "deepseek-v4.1-flash-1017"
        with (
            tempfile.TemporaryDirectory() as td,
            modules,
            patch.dict(os.environ, {"X5_MODEL_PRICES": ""}),
            patch("pipeline_runner.backends.model_pricing.is_peak", return_value=False),
        ):
            async with backend.authoring_session(Path(td)):
                pass
        writes = [
            call for call in sandbox.files.write.await_args_list
            if call.args[0] == "/etc/claude-code/managed-settings.json"
        ]
        self.assertEqual(len(writes), 1)
        document = json.loads(writes[0].args[1])
        self.assertEqual(document["modelPricing"]["overrides"], {
            "deepseek-v4.1-flash-1017": {
                "input": 0.15, "output": 0.60, "cacheRead": 0.003, "cacheWrite": 0.0,
            },
        })

    async def test_egress_failure_never_yields_or_retries_open_sandbox(self):
        backend, sandbox, create, modules = self.mock_session()
        run = sandbox.commands.run.side_effect

        async def fail_network_setup(command, **kwargs):
            if "nft -f" in command:
                return command_result(exit_code=1)
            return await run(command, **kwargs)

        sandbox.commands.run.side_effect = fail_network_setup
        with tempfile.TemporaryDirectory() as td, modules:
            with self.assertRaises(InfrastructureFailure) as error:
                async with backend.authoring_session(Path(td)):
                    self.fail("Failed isolation must not allow a stage to start")
            self.assertEqual(error.exception.operation, "egress.firewall")
            self.assertFalse(error.exception.retryable)
        create.assert_awaited_once()
        sandbox.kill.assert_awaited_once()

    async def test_stage_models_use_only_their_gateways_and_credentials(self):
        verifier = VerifierModel("vendor/test-verifier-model", ModelEndpoint.parse("https://verifier.example.test"),
                                 "fixture-verifier-token")
        backend, _, create, modules = self.mock_session(sage_model="test-audit-model", verifier=verifier)
        self.resolve_addresses.side_effect = [["10.20.30.40"], ["10.20.30.41"], ["10.20.30.41"], ["10.20.30.40"]]
        with tempfile.TemporaryDirectory() as td, modules, patch.dict("os.environ", {
            "ANTHROPIC_AUTH_TOKEN": "fixture-primary-token",
            "ANTHROPIC_API_KEY": "fixture-primary-key",
        }, clear=True):
            private = Path(td)
            async with backend.authoring_session(private) as authoring:
                qualify = authoring.stage("data-qualification").agent.config
                build = authoring.stage("task-construction").agent.config
            async with backend.blind_solve_session(private) as stage:
                blind = stage.agent.config
            async with backend.verification_session(private) as verification:
                reconcile = verification.stage("spec-reconcile").agent.config
                verify = verification.stage("verifier-authoring").agent.config
            async with backend.session("reward-hack-audit", private) as stage:
                audit = stage.agent.config
        self.assertEqual([c["model_name"] for c in (qualify, build, blind, reconcile, verify, audit)],
                         ["test-audit-model", "test-model", "vendor/test-verifier-model", "vendor/test-verifier-model", "vendor/test-verifier-model", "test-audit-model"])
        self.assertEqual([call.kwargs["network"]["allow_out"] for call in create.await_args_list],
                         [["10.20.30.40"], ["10.20.30.41"], ["10.20.30.41"], ["10.20.30.40"]])
        for stage in (qualify, build, audit):
            self.assertEqual(stage["extra_env"]["ANTHROPIC_AUTH_TOKEN"], "fixture-primary-token")
        for stage in (blind, reconcile, verify):
            self.assertEqual(stage["extra_env"]["ANTHROPIC_AUTH_TOKEN"], "fixture-verifier-token")
            self.assertEqual(stage["extra_env"]["ANTHROPIC_API_KEY"], "")
            self.assertEqual(stage["extra_env"]["CLAUDE_CODE_SUBAGENT_MODEL"], verifier.model)
            self.assertTrue(stage["skip_model_parsing"])
            self.assertEqual(stage["disallowed_tools"], "Workflow,Agent")
        self.assertIsNone(audit["disallowed_tools"])

    async def test_model_relay_startup_retries_without_running_an_agent(self):
        backend, sandbox, create, modules = self.mock_session()
        run = sandbox.commands.run.side_effect
        startups = 0

        async def fail_first_start(command, **kwargs):
            nonlocal startups
            if "/relay.py --start" in command:
                startups += 1
                if startups == 1:
                    return command_result(exit_code=1)
            return await run(command, **kwargs)

        async def execute(stage, target):
            return stage.id

        sandbox.commands.run.side_effect = fail_first_start
        with tempfile.TemporaryDirectory() as td, modules, patch(
            "pipeline_runner.runtime.sandbox.STAGE_RETRY_DELAY", 0,
        ), diagnostics(lambda *args: events.append(args)):
            root = Path(td)
            events = []
            async with SandboxSlot(lambda: backend.authoring_session(root)) as slot:
                await slot.run("task-construction", root / "attempt", execute, shared=True)
        self.assertEqual(create.await_count, 2)
        self.assertEqual(sandbox.kill.await_count, 2)
        event, info = next((e, fields) for e, fields in events if e == "stage_retry_scheduled")
        self.assertEqual(info["component"], "model_gateway")
        self.assertEqual(info["operation"], "model.egress_start")

    async def test_audit_session_uses_independent_turn_workspace_and_cleans_each(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = root / "fixture"
            fixture.mkdir()
            (fixture / "result.json").write_text("{}")
            backend, sandbox, create, modules = self.mock_session(pack(fixture))
            sandbox_root = "/tmp/x5-stage.01234567"

            with modules:
                async with backend.session("reward-hack-audit", root) as stage:
                    logs = []
                    for index in range(2):
                        await stage.run(fixture, root / f"audit-{index}", f"audit prompt {index}")
                        logs.append(str(stage.agent.environment_logs_dir))

            commands = sandbox.commands.run.call_args_list
            claude_calls = [call for call in commands if call.args[0] == "claude --print"]
            self.assertEqual(len(claude_calls), 2)
            workdirs = [call.kwargs["cwd"] for call in claude_calls]
            self.assertEqual(len(set(workdirs)), 2)
            for work in workdirs:
                self.assertRegex(work, rf"^{re.escape(sandbox_root)}/turn-[0-9a-f]{{32}}$")
                self.assertNotIn("/workspace", work)
            self.assertEqual(
                [f"{work}/agent-logs" for work in workdirs], logs,
            )
            self.assertEqual(len(set(logs)), 2)

            cleanups = [call for call in commands if call.args[0].startswith("rm -rf -- ")]
            self.assertEqual([call.args[0] for call in cleanups], [f"rm -rf -- {work}" for work in workdirs])
            self.assertTrue(all(
                call.kwargs["cwd"] == sandbox_root and call.kwargs["user"] == "root"
                for call in cleanups
            ))
            self.assertFalse(any(".x5-logs" in call.args[0] for call in commands))
            self.assertFalse(any("rm -rf -- inbox outbox" in call.args[0] for call in commands))

            locks = [call for call in commands if "chown -R root:root inbox .claude" in call.args[0]]
            self.assertEqual(len(locks), 2)
            self.assertTrue(all(
                call.kwargs["user"] == "root" and call.kwargs["cwd"] in workdirs for call in locks
            ))
            create.assert_awaited_once()
            sandbox.kill.assert_awaited_once()

    async def test_audit_rejects_authoring_dispatch_and_explicit_recovery_state(self):
        backend, _, _, modules = self.mock_session()
        with tempfile.TemporaryDirectory() as td, modules:
            private = Path(td)
            async with backend.authoring_session(private) as authoring:
                with self.assertRaisesRegex(ArtifactError, "separate sandbox"):
                    authoring.stage("reward-hack-audit")
                for extra in ({"history": []}, {"scratch": object()},
                              {"trace_store": object()}):
                    with self.subTest(extra=extra), self.assertRaisesRegex(ArtifactError, "must not receive"):
                        backend.stage(authoring.environment, authoring.root, private, "reward-hack-audit", **extra)

    async def test_audit_session_restores_only_its_own_trace_store(self):
        backend, _, _, modules = self.mock_session()
        with tempfile.TemporaryDirectory() as td, modules:
            private = Path(td)
            async with backend.session("reward-hack-audit", private) as stage:
                self.assertEqual(stage.history, [])
                self.assertIsNone(stage.scratch)
                self.assertIsNotNone(stage.trace_store)
                self.assertEqual(stage.trace_store.directory, private / "audit-traces")

    async def test_stream_iteration_and_close_are_classified_without_masking_output(self):
        backend, sandbox, _, modules = self.mock_session()
        with tempfile.TemporaryDirectory() as td, modules:
            async with backend.session("task-construction", Path(td)) as stage:
                class Stream:
                    def __aiter__(self):
                        return self

                    async def __anext__(self):
                        if (chunk := next(self.chunks, None)) is not None:
                            return chunk
                        raise self.final

                stream = Stream()
                stream.aclose = AsyncMock(side_effect=ConnectionError())
                sandbox.files.read.side_effect = None
                sandbox.files.read.return_value = stream
                for final in (StopAsyncIteration(), ConnectionError()):
                    stream.chunks = iter([b"output"])
                    stream.final = final
                    if isinstance(final, StopAsyncIteration):
                        self.assertEqual(await stage._read_archive("mock", 10), b"output")
                    else:
                        with self.assertRaises(InfrastructureFailure) as recorded:
                            await stage._read_archive("mock", 10)
                        self.assertEqual(recorded.exception.operation, "e2b_files_read")
                stream.chunks = iter([b"output"])
                with self.assertRaises(ArtifactError):
                    await stage._read_archive("mock", 2)
                self.assertEqual(stream.aclose.await_count, 3)

    async def test_lease_exhaustion_uses_bounded_attempts_and_does_not_raise_on_close(self):
        backend, sandbox, _, modules = self.mock_session()
        sandbox.set_timeout.side_effect = TimeoutError()
        issues = []
        exhausted = asyncio.Event()

        def collect(kind, fields):
            issues.append((kind, fields))
            if kind == "sandbox_lease_failed":
                exhausted.set()

        with tempfile.TemporaryDirectory() as td, modules, patch(
            "pipeline_runner.backends.e2b.asyncio.sleep", new_callable=AsyncMock,
        ) as sleep, diagnostics(collect):
            async with backend.authoring_session(Path(td)) as authoring:
                await asyncio.wait_for(exhausted.wait(), timeout=1)
                self.assertFalse(authoring.healthy)
        self.assertEqual(sandbox.set_timeout.await_count, 3)
        self.assertEqual([call.args[0] for call in sleep.await_args_list], [30, 1, 2])
        self.assertEqual([fields["attempt"] for kind, fields in issues if kind == "sandbox_lease_failed"], [3])
        sandbox.kill.assert_awaited_once()

    async def test_lease_retry_recovers_and_non_retryable_failure_does_not_retry(self):
        backend, sandbox, _, _ = self.mock_session()
        env = HarborE2BEnvironment(sandbox, "user", 60, types.SimpleNamespace)
        sandbox.set_timeout.side_effect = [ConnectionError(), None, ValueError()]
        healthy_before_next_period = []

        async def sleep(delay):
            if delay == 30:
                healthy_before_next_period.append(not env.unhealthy)

        with patch("pipeline_runner.backends.e2b.asyncio.sleep", side_effect=sleep) as wait:
            await backend._renew_lease(env)
        self.assertEqual(healthy_before_next_period, [True, True])
        self.assertEqual([call.args[0] for call in wait.await_args_list], [30, 1, 30])
        self.assertTrue(env.unhealthy)

    async def test_blind_solve_session_is_isolated_with_no_paper_nfs_or_traces(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = write_fixture(root, "fixture")
            backend, sandbox, create, modules = self.mock_session(pack(fixture), paper_nfs=True)
            with modules:
                async with backend.blind_solve_session(root) as stage:
                    self.assertEqual(stage.role, "blind-solve")
                    self.assertEqual(stage.history, [])
                    self.assertIsNone(stage.scratch)
                    self.assertIsNotNone(stage.trace_store)
                    self.assertEqual(stage.trace_store.directory, root / "blind-solve-traces")
                    self.assertEqual(stage.restore_stores, [])
                    self.assertFalse(stage.shared)
                    self.assertTrue(stage.read_only_inputs)
                    self.assertFalse(stage.environment.paper_nfs_allowed)
                    await stage.run(fixture, root / "response", "blind solve prompt")
            self.assertEqual(create.await_count, 1)
            self.assertEqual(create.await_args.kwargs["metadata"], {"x5.role": BUILD_SANDBOX})
            self.assertNotIn(NFS_SERVER, create.await_args.kwargs["network"]["allow_out"])
            locks = [
                call.args[0] for call in sandbox.commands.run.call_args_list
                if "chown -R root:root inbox .claude" in call.args[0]
            ]
            self.assertEqual(len(locks), 1)
            self.assertIn("test ! -L .claude", locks[0])
            self.assertIn("mkdir -p -- inbox .claude", locks[0])
            sandbox.kill.assert_awaited_once()

    async def test_verification_session_reuses_one_vm_across_reconcile_and_verifier_with_clean_turns(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fixture = write_fixture(root, "fixture")
            backend, sandbox, create, modules = self.mock_session(pack(fixture))
            base_run = sandbox.commands.run.side_effect
            root_locked = False
            root_created = set()

            async def strict_run(command, **kw):
                nonlocal root_locked
                if "chown root:root /tmp/x5-stage." in command:
                    root_locked = True
                if kw.get("user") == "root":
                    match = re.search(r"install -d .* -- (/tmp/x5-stage\.[^/\s]+/turn-[0-9a-f]+)", command)
                    if match:
                        root_created.add(match.group(1))
                elif root_locked:
                    match = re.search(r"mkdir -p (/tmp/x5-stage\.[^/\s]+/turn-[0-9a-f]+)/", command)
                    if match and match.group(1) not in root_created:
                        return command_result(exit_code=1, stderr="mkdir: cannot create directory: Permission denied")
                return await base_run(command, **kw)

            sandbox.commands.run.side_effect = strict_run
            with modules:
                async with backend.verification_session(root) as verification:
                    reconcile = verification.stage("spec-reconcile")
                    self.assertEqual(reconcile.role, "spec-reconcile")
                    self.assertEqual(reconcile.history, [])
                    self.assertIsNone(reconcile.scratch)
                    self.assertEqual(reconcile.trace_store.directory, root / "verifier-traces")
                    self.assertEqual(
                        [store.directory.name for store in reconcile.restore_stores],
                        ["authoring-traces", "verifier-traces"],
                    )
                    self.assertFalse(reconcile.shared)
                    self.assertTrue(reconcile.read_only_inputs)
                    self.assertIs(reconcile.environment.sandbox, sandbox)
                    await reconcile.run(fixture, root / "response-v2", "reconcile prompt")

                    verify = verification.stage("verifier-authoring")
                    self.assertEqual(verify.role, "verifier-authoring")
                    self.assertEqual(
                        [store.directory.name for store in verify.restore_stores],
                        ["verifier-traces"],
                    )
                    self.assertFalse(verify.shared)
                    self.assertTrue(verify.read_only_inputs)
                    await verify.run(fixture, root / "response-v3", "verify prompt")
            self.assertEqual(create.await_count, 1)
            self.assertEqual(create.await_args.kwargs["metadata"], {"x5.role": BUILD_SANDBOX})
            self.assertNotIn(NFS_SERVER, create.await_args.kwargs["network"]["allow_out"])
            self.assertEqual(
                [call for call in sandbox.commands.run.call_args_list
                 if "chown -R root:root inbox .claude" in call.args[0]].__len__(),
                2,
            )
            sandbox.kill.assert_awaited_once()

    async def test_nfs_paper_is_mounted_read_only_and_never_archived(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = root / "paper"
            paper.mkdir()
            reference = PaperNFS(
                paper_id="paper-one",
                path="swe-pipeline-rsi-x6-runs/inputs/paper-one/" + "a" * 64,
                digest="a" * 64,
            )
            write_paper_reference(paper, reference)
            (paper / "paper.pdf").write_text("paper bytes that must not be uploaded")
            request = root / "request"
            (request / "inbox").mkdir(parents=True)
            (request / "inbox/paper").symlink_to(paper)
            (request / "inbox/task.txt").write_text("request")
            response_fixture = write_fixture(root, "response-fixture")
            backend, sandbox, create, modules = self.mock_session(
                pack(response_fixture), paper_nfs=True,
            )
            archives = []

            async def write(path, data, **kwargs):
                if path.endswith("request.tar"):
                    archives.append(bytes(data))

            sandbox.files.write = AsyncMock(side_effect=write)
            with modules:
                async with backend.verification_session(root) as verification:
                    stage = verification.stage("spec-reconcile")
                    await stage.run(
                        request, root / "response", "verify prompt", paper=paper,
                    )
            self.assertEqual(create.await_count, 1)
            self.assertIn(NFS_SERVER, create.await_args.kwargs["network"]["allow_out"])
            self.assertEqual(len(archives), 1)
            self.assertNotIn(b"paper bytes that must not be uploaded", archives[0])
            output = root / "unpacked"
            unpack(archives[0], output)
            self.assertFalse((output / "inbox/paper").exists())
            self.assertEqual((output / "inbox/task.txt").read_text(), "request")
            mount = [
                call for call in sandbox.commands.run.call_args_list
                if "mount -t nfs" in call.args[0]
            ]
            self.assertEqual(len(mount), 1)
            self.assertIn(reference.source, mount[0].args[0])
            self.assertIn("ro,", mount[0].args[0])
            self.assertIn("nosuid,nodev,noexec", mount[0].args[0])
            self.assertEqual(mount[0].kwargs["user"], "root")
            unload = [
                call for call in sandbox.commands.run.call_args_list
                if "umount /opt/x5-paper" in call.args[0]
            ]
            self.assertTrue(unload)
            sandbox.kill.assert_awaited_once()

    async def test_standalone_reference_copy_is_detected_without_a_paper_argument(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = root / "paper"
            paper.mkdir()
            reference = PaperNFS(
                paper_id="paper-one",
                path="x5-papers-v1/paper-one/" + "d" * 64,
                digest="d" * 64,
            )
            write_paper_reference(paper, reference)
            request = root / "request"
            (request / "inbox").mkdir(parents=True)
            (request / "inbox/paper").mkdir()
            shutil.copyfile(paper / ".x5-paper.json", request / "inbox/paper/.x5-paper.json")
            response_fixture = write_fixture(root, "response-fixture")
            backend, sandbox, _, modules = self.mock_session(
                pack(response_fixture), paper_nfs=True,
            )
            with modules:
                async with backend.verification_session(root) as verification:
                    stage = verification.stage("spec-reconcile")
                    await stage.run(request, root / "response", "prompt")
            mounts = [
                call for call in sandbox.commands.run.call_args_list
                if "mount -t nfs" in call.args[0]
            ]
            self.assertEqual(len(mounts), 1)
            self.assertIn(reference.source, mounts[0].args[0])
            commands = sandbox.commands.run.call_args_list
            lock_i = next(i for i, call in enumerate(commands)
                          if "chown -R root:root inbox .claude" in call.args[0])
            bind_i = next(i for i, call in enumerate(commands)
                          if "mount --bind /opt/x5-paper" in call.args[0] and "inbox/paper" in call.args[0])
            unbind_i = next(i for i, call in enumerate(commands)
                            if i > bind_i and "umount" in call.args[0] and "inbox/paper" in call.args[0])
            self.assertIn("mkdir -p -- inbox", commands[lock_i].args[0])
            self.assertIn("chmod -R a+rX,a-w inbox .claude", commands[lock_i].args[0])
            self.assertLess(lock_i, bind_i)
            self.assertEqual(commands[bind_i].kwargs["user"], "root")
            self.assertIn("remount,ro,bind,nosuid,nodev,noexec", commands[bind_i].args[0])
            self.assertLess(bind_i, unbind_i)

    async def test_nfs_paper_digest_is_rechecked_before_the_agent_starts(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = root / "paper"
            paper.mkdir()
            reference = PaperNFS(
                paper_id="paper-one",
                path="x5-papers-v1/paper-one/" + "b" * 64,
                digest="b" * 64, verify=True,
            )
            write_paper_reference(paper, reference)
            request = root / "request"
            (request / "inbox").mkdir(parents=True)
            (request / "inbox/paper").symlink_to(paper)
            backend, sandbox, _, modules = self.mock_session(b"response", paper_nfs=True)
            sandbox.paper_digest = "c" * 64
            with modules:
                async with backend.verification_session(root) as verification:
                    stage = verification.stage("spec-reconcile")
                    with self.assertRaisesRegex(ArtifactError, "do not match"):
                        await stage.run(request, root / "response", "prompt", paper=paper)
                    # The mismatch must not reach the agent.
                    self.assertFalse(any(
                        call.args[0] == "claude --print"
                        for call in sandbox.commands.run.call_args_list
                    ))
            self.assertFalse(sandbox.paper_mounted)

    async def test_nfs_allowance_is_build_only_and_root_or_established_only(self):
        backend, sandbox, create, modules = self.mock_session(paper_nfs=True)
        with tempfile.TemporaryDirectory() as td, modules:
            root = Path(td)
            async with backend.session("reward-hack-audit", root):
                self.assertEqual(create.await_args.kwargs["metadata"], {"x5.role": HACK_CHECK_SANDBOX})
                self.assertNotIn(NFS_SERVER, create.await_args.kwargs["network"]["allow_out"])
                rules = next(
                    call.args[0] for call in sandbox.commands.run.call_args_list
                    if "nft -f" in call.args[0]
                )
                self.assertNotIn(NFS_SERVER, rules)
            async with backend.verification_session(root):
                self.assertEqual(create.await_args.kwargs["metadata"], {"x5.role": BUILD_SANDBOX})
                self.assertIn(NFS_SERVER, create.await_args.kwargs["network"]["allow_out"])
                rules = next(
                    call.args[0] for call in sandbox.commands.run.call_args_list
                    if "nft -f" in call.args[0] and NFS_SERVER in call.args[0]
                )
                self.assertIn(f"ct state established,related ip daddr {NFS_SERVER} meta l4proto tcp accept", rules)
                self.assertIn(f"meta skuid 0 ip daddr {NFS_SERVER} meta l4proto tcp accept", rules)
                self.assertNotIn(f"meta skuid $relay_uid ip daddr {NFS_SERVER}", rules)

    async def test_handoff_enables_nfs_for_build_but_never_for_audit(self):
        backend, _, create, modules = self.mock_session()
        backend.handoff = object()
        with tempfile.TemporaryDirectory() as td, modules:
            root = Path(td)
            async with backend.verification_session(root) as verification:
                stage = verification.stage("spec-reconcile")
                self.assertIs(stage.environment.handoff, backend.handoff)
                self.assertFalse(stage.environment.paper_nfs_allowed)
                self.assertIn(NFS_SERVER, create.await_args.kwargs["network"]["allow_out"])
            async with backend.session("reward-hack-audit", root) as stage:
                self.assertIsNone(stage.environment.handoff)
                self.assertNotIn(NFS_SERVER, create.await_args.kwargs["network"]["allow_out"])


class StreamRecoveryTest(unittest.IsolatedAsyncioTestCase):
    """Dropped envd streams reattach to the same sandbox and process."""

    def make_exception(self):
        return type("SandboxUnreachableException", (Exception,), {})

    def make_env(self, sandbox, pool="production"):
        return HarborE2BEnvironment(
            sandbox, "agent", 600,
            lambda stdout=None, stderr=None, return_code=0: types.SimpleNamespace(
                stdout=stdout, stderr=stderr, return_code=return_code,
            ),
            pool=pool,
        )

    async def test_dropped_stream_reattaches_to_same_pid(self):
        dropped = self.make_exception()

        class Handle:
            pid = 4242
            def __init__(self, fail=False):
                self.fail = fail
                self.stdout, self.stderr = "", ""
            async def wait(self):
                if self.fail:
                    raise dropped("stream dropped")
                return types.SimpleNamespace(exit_code=0, stdout="reattached", stderr="")

        connected = []

        class Commands:
            async def run(self, command, **kwargs):
                self.assert_background = kwargs.get("background")
                return Handle(fail=True)
            async def list(self, request_timeout=None):
                return [types.SimpleNamespace(pid=4242)]
            async def connect(self, pid, **kwargs):
                connected.append((pid, kwargs.get("on_stdout") is not None))
                return Handle()

        sandbox = types.SimpleNamespace(sandbox_id="vm-1", commands=Commands())
        replacement = types.SimpleNamespace(sandbox_id="vm-1", commands=Commands())
        e2b = types.SimpleNamespace(AsyncSandbox=types.SimpleNamespace(
            get_info=AsyncMock(return_value=types.SimpleNamespace(state="running")),
            connect=AsyncMock(return_value=replacement),
        ))
        env = self.make_env(sandbox)
        env.on_agent_output = lambda chunk: None
        pids = []
        env.on_agent_pid = pids.append
        with patch.dict("sys.modules", {
            "e2b": e2b,
            "e2b.sandbox.commands.command_handle": types.SimpleNamespace(
                CommandExitException=CommandExitException),
        }):
            result = await env.exec(
                "claude --output-format=stream-json --print", env={}, timeout_sec=60,
            )
        self.assertEqual(result.return_code, 0)
        self.assertEqual(result.stdout, "reattached")
        self.assertEqual(pids, [4242])
        self.assertEqual(connected, [(4242, True)])
        self.assertIs(env.sandbox, replacement)
        self.assertEqual(
            e2b.AsyncSandbox.get_info.await_args.kwargs["api_headers"],
            {"X-E2B-Pool": "production"},
        )
        self.assertEqual(
            e2b.AsyncSandbox.connect.await_args.kwargs["api_headers"],
            {"X-E2B-Pool": "production"},
        )

    async def test_agent_command_is_background_without_a_stream_callback(self):
        class Handle:
            pid = 11
            async def wait(self):
                return types.SimpleNamespace(exit_code=0, stdout="ok", stderr="")

        class Commands:
            async def run(self, command, **kwargs):
                self.background = kwargs.get("background")
                return Handle()

        sandbox = types.SimpleNamespace(sandbox_id="vm-3", commands=Commands())
        env = self.make_env(sandbox)
        result = await env.exec(
            "claude --output-format=stream-json --print", env={}, timeout_sec=60,
        )
        self.assertEqual(result.return_code, 0)
        self.assertIs(sandbox.commands.background, True)

    async def test_missing_sandbox_reports_sandbox_gone(self):
        dropped = self.make_exception()

        class Handle:
            pid = 7
            async def wait(self):
                raise dropped("stream dropped")

        class Commands:
            async def run(self, command, **kwargs):
                return Handle()

        sandbox = types.SimpleNamespace(sandbox_id="vm-2", commands=Commands())
        e2b = types.SimpleNamespace(AsyncSandbox=types.SimpleNamespace(
            get_info=AsyncMock(side_effect=type("SandboxNotFoundException", (Exception,), {})()),
            connect=AsyncMock(),
        ))
        env = self.make_env(sandbox)
        env.on_agent_output = lambda chunk: None
        with patch("pipeline_runner.backends.e2b.asyncio.sleep", new=AsyncMock()):
            with patch.dict("sys.modules", {
            "e2b": e2b,
            "e2b.sandbox.commands.command_handle": types.SimpleNamespace(
                CommandExitException=CommandExitException),
        }):
                with self.assertRaises(InfrastructureFailure) as caught:
                    await env.exec("claude --output-format=stream-json --print", env={}, timeout_sec=60)
        self.assertEqual(caught.exception.cause_type, "SandboxGone")
        self.assertTrue(caught.exception.retryable)


class ChunkedUploadTest(unittest.IsolatedAsyncioTestCase):
    async def test_large_byte_upload_is_split_and_joined(self):
        sandbox = FakeSandbox(response=b"")
        env = HarborE2BEnvironment(
            sandbox, "agent", 60,
            lambda **fields: types.SimpleNamespace(**fields),
        )
        with patch("pipeline_runner.backends.e2b.FILE_UPLOAD_CHUNK", 8):
            await env.write_file("/tmp/request.tar", b"x" * 20)

        paths = [call.args[0] for call in sandbox.files.write.await_args_list]
        self.assertEqual(paths, [
            "/tmp/request.tar.x5-part-0000",
            "/tmp/request.tar.x5-part-0001",
            "/tmp/request.tar.x5-part-0002",
        ])
        commands = [call.args[0] for call in sandbox.commands.run.await_args_list]
        cat = next(command for command in commands if "cat " in command)
        self.assertIn("x5-part-0002", cat)
        self.assertIn("> /tmp/request.tar", cat)


class ArchiveReadRetryTest(unittest.IsolatedAsyncioTestCase):
    async def test_stalled_archive_stream_is_reopened(self):
        from pipeline_runner.backends.e2b import E2BStage

        stalled = type("ReadTimeout", (TimeoutError,), {})

        async def chunks(fail):
            if fail:
                raise stalled("no bytes for 60s")
            yield b"payload"

        read = AsyncMock(side_effect=[chunks(True), chunks(False)])
        env = types.SimpleNamespace(
            default_user="agent",
            sandbox=types.SimpleNamespace(
                sandbox_id="vm-read", files=types.SimpleNamespace(read=read),
            ),
        )
        stage = E2BStage.__new__(E2BStage)
        stage.environment = env
        stage.id = "vm-read"
        with patch("pipeline_runner.backends.e2b.asyncio.sleep", new=AsyncMock()):
            data = await stage._read_archive("/work/archive.tar", 1024)
        self.assertEqual(data, b"payload")
        self.assertEqual(read.await_count, 2)
