"""Authoring trace archive save/restore, exercised on the local shell only."""

import asyncio
import io
import os
import secrets
import shutil
import stat
import string
import tarfile
import tempfile
import types
import unittest
from pathlib import Path

from pipeline_runner.backends.e2b import AuthoringSandbox, E2BStage
from pipeline_runner.packaging.artifacts import ArtifactError
from pipeline_runner.runtime.failures import diagnostics
from pipeline_runner.runtime.traces import (
    AUDIT_TRACE_DIRECTORY, LEGACY_TRACE, TRACE_DIRECTORY, VERIFIER_TRACE_DIRECTORY, AuthoringTraces,
)

# Deliberately not valid JSON or UTF-8. The trace archive must never parse,
# filter or rewrite a native transcript.
TRANSCRIPTS = {
    "main/session-a.jsonl": (
        b'{"type":"assistant","message":"raw content is never parsed"}\n'
        b'{"type":"user","content":"\xff\xfe <&> \\u0000 text"}\n'
        b"this line is not json\n"
    ),
    "main/subagents/agent-b.jsonl": (
        b'{"type":"result","subtype":"success","total_cost_usd":0.25}\n'
    ),
}
SECOND_TRANSCRIPTS = {
    "main/session-c.jsonl": (
        b'{"type":"assistant","message":"a later execution has its own trace"}\n'
    ),
    "main/subagents/agent-d.jsonl": (
        b'{"type":"result","subtype":"success","total_cost_usd":0.5}\n'
    ),
}
EXPECTED = {f"sessions/projects/{name}": data for name, data in TRANSCRIPTS.items()}
SECOND_EXPECTED = {f"sessions/projects/{name}": data for name, data in SECOND_TRANSCRIPTS.items()}


def archive_bytes(entries=()):
    """Build a gzip tar with the same shape as a native trace export."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name, payload in entries:
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            info.mode = 0o644
            tar.addfile(info, io.BytesIO(payload))
    return buffer.getvalue()


def archive_files(data):
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:*") as tar:
        return {
            member.name.removeprefix("./"): tar.extractfile(member).read()
            for member in tar
            if member.isfile()
        }


def write_trace(agent, files=TRANSCRIPTS):
    base = Path(agent.environment_logs_dir) / "sessions/projects"
    for name, payload in files.items():
        target = base / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)


def request_for(private, name):
    request = private / f"{name}-request"
    (request / "inbox").mkdir(parents=True)
    (request / "inbox" / "marker").write_text("fixture")
    return request


class LocalEnv:
    """Run the real shell commands locally and stand in for the default trace path."""

    def __init__(self):
        self.sandbox = types.SimpleNamespace(sandbox_id="local-fixture")
        self.unhealthy = False
        self.default_user = "user"
        self.cwd = "/"
        self.on_agent_output = None
        self.calls = []
        self.writes = []
        self.restore_roots = []

    def _new_restore_root(self):
        # The implementation validates /tmp/x5-prior-trace.[A-Za-z0-9]{8}, so a
        # Python mkdtemp suffix with '_' would be rejected. Build one real
        # directory under /tmp with an accepted suffix and clean it up later.
        for _ in range(100):
            suffix = "".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(8))
            path = Path("/tmp") / f"x5-prior-trace.{suffix}"
            try:
                path.mkdir(mode=0o700)
            except FileExistsError:
                continue
            self.restore_roots.append(path)
            return path
        raise AssertionError("could not allocate a trace restore directory")

    async def exec(self, command, cwd=None, env=None, timeout_sec=None, user=None):
        self.calls.append((command, cwd, user))
        if command == "mktemp -d /tmp/x5-prior-trace.XXXXXXXX":
            return types.SimpleNamespace(
                stdout=str(self._new_restore_root()), stderr="", return_code=0,
            )
        proc = await asyncio.create_subprocess_exec(
            "bash", "-c", command, cwd=cwd or self.cwd,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await proc.communicate()
        return types.SimpleNamespace(
            stdout=stdout.decode(), stderr=stderr.decode(), return_code=proc.returncode,
        )

    async def write_file(self, path, data, *, user=None):
        self.writes.append((path, user))
        Path(path).write_bytes(data)

    async def checked(self, command, *, cwd=None, user=None, timeout_sec=None):
        result = await self.exec(command, cwd=cwd, user=user, timeout_sec=timeout_sec)
        if result.return_code:
            raise ArtifactError("fixture command failed")
        return result.stdout.strip()

    def cleanup(self):
        for root in self.restore_roots:
            if not root.exists():
                continue
            for current, directories, _ in os.walk(root):
                os.chmod(current, 0o700)
                for name in directories:
                    os.chmod(Path(current) / name, 0o700)
            shutil.rmtree(root, ignore_errors=True)


class LocalStage(E2BStage):
    async def _read_archive(self, path, limit, *, destination=None):
        data = Path(path).read_bytes()
        assert len(data) <= limit
        if destination is not None:
            destination.write(data)
            return None
        return data


class LocalBackend:
    def __init__(self, agent_factory, timeout=10):
        self.agent_factory = agent_factory
        self.timeout = timeout
        self.roles = []

    def stage(self, environment, root, private, role, *, read_only_inputs=False, history=None,
              scratch=None, trace_store=None):
        self.roles.append(role)
        return LocalStage(
            environment, self.agent_factory(role), object, root, self.timeout,
            read_only_inputs=read_only_inputs, history=history, role=role, scratch=scratch,
            trace_store=trace_store,
        )


class ScriptedAgent:
    def __init__(self, action):
        self.action = action

    async def run(self, prompt, env, context):
        self.action(self, prompt, env)


class AuthoringTraceResumeTest(unittest.IsolatedAsyncioTestCase):
    def authoring(self, private, agent_factory, *, timeout=60, root_name="vm"):
        root = private / root_name
        root.mkdir()
        env = LocalEnv()
        self.addCleanup(env.cleanup)
        return AuthoringSandbox(LocalBackend(agent_factory, timeout), env, root, private), env, root

    async def run_stage(self, authoring, private, role, *, name):
        request = request_for(private, name)
        response = private / f"response-{name}"
        await authoring.stage(role).run(request, response, f"{role} prompt")
        return response

    def trace_files(self, private):
        directory = private / TRACE_DIRECTORY
        return sorted(directory.glob("*.tar.gz")) if directory.is_dir() else []

    def assert_restored_trace(self, root, files):
        self.assertEqual(root.parent, Path("/tmp"))
        self.assertRegex(str(root), r"^/tmp/x5-prior-trace\.[A-Za-z0-9]{8}$")
        restored = root / "sessions/projects"
        directories = {root, root / "sessions", restored}
        for name, payload in files.items():
            path = root / name if name.startswith("sessions/projects/") else restored / name
            self.assertTrue(path.is_file(), name)
            self.assertEqual(path.read_bytes(), payload, name)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o444, name)
            directories.update(path.parents)
        for directory in directories:
            if directory == root or root in directory.parents:
                self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o555, str(directory))
        if os.geteuid() != 0:
            first = next(iter(files))
            first_path = root / first if first.startswith("sessions/projects/") else restored / first
            with self.assertRaises(PermissionError):
                first_path.open("ab")
            with self.assertRaises(PermissionError):
                (root / "new-file").write_text("blocked")

    def assert_restored_traces(self, env, prompt, expected, labels):
        self.assertEqual(len(env.restore_roots), len(expected))
        self.assertIn("Optional prior Claude Code sessions", prompt)
        for root, files, label in zip(env.restore_roots, expected, labels):
            self.assertIn(f"- {label}: {root.as_posix()}/sessions/projects", prompt)
            self.assert_restored_trace(root, files)

    async def test_each_execution_is_archived_and_a_replacement_vm_restores_all(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            prompts = []

            def first(agent, prompt, env):
                prompts.append(prompt)
                self.assertNotIn("Optional prior Claude Code sessions", prompt)
                write_trace(agent)
                (Path(env.cwd) / "outbox/answer.txt").write_text("first")

            def first_factory(role):
                return ScriptedAgent(first if role == "data-qualification" else second)

            one, env_one, _ = self.authoring(
                private, first_factory, root_name="vm-one",
            )
            response = await self.run_stage(one, private, "data-qualification", name="first")
            self.assertEqual((response / "answer.txt").read_text(), "first")
            self.assertEqual(env_one.restore_roots, [])

            files = self.trace_files(private)
            self.assertEqual(len(files), 1)
            self.assertRegex(
                files[0].name,
                r"^0001-data-qualification-[0-9a-f]{32}\.tar\.gz$",
            )
            self.assertEqual(archive_files(files[0].read_bytes()), EXPECTED)
            first_bytes = files[0].read_bytes()

            def second(agent, prompt, env):
                prompts.append(prompt)
                self.assertIn("Optional prior Claude Code sessions", prompt)
                write_trace(agent, SECOND_TRANSCRIPTS)
                (Path(env.cwd) / "outbox/answer.txt").write_text("second")

            response = await self.run_stage(one, private, "task-construction", name="second")
            self.assertEqual((response / "answer.txt").read_text(), "second")
            # The same VM still sees its own earlier native session directory,
            # but it never re-downloads an archived copy.
            self.assertEqual(env_one.restore_roots, [])
            files = self.trace_files(private)
            self.assertEqual(len(files), 2)
            self.assertEqual(files[0].read_bytes(), first_bytes)
            self.assertEqual(archive_files(files[0].read_bytes()), EXPECTED)
            self.assertEqual(archive_files(files[1].read_bytes()), SECOND_EXPECTED)
            self.assertRegex(
                files[1].name,
                r"^0002-task-construction-[0-9a-f]{32}\.tar\.gz$",
            )

            def replacement(agent, prompt, env):
                prompts.append(prompt)
                (Path(env.cwd) / "outbox/answer.txt").write_text("replacement")

            two, env_two, _ = self.authoring(
                private, lambda role: ScriptedAgent(replacement), root_name="vm-two",
            )
            response = await self.run_stage(two, private, "verifier-authoring", name="replacement")
            self.assertEqual((response / "answer.txt").read_text(), "replacement")
            self.assert_restored_traces(
                env_two, prompts[-1], (EXPECTED, SECOND_EXPECTED),
                (
                    "data-qualification previous authoring execution (restored)",
                    "task-construction previous authoring execution (restored)",
                ),
            )
            # This execution produced no transcript of its own, so both prior
            # archives are still exactly the bytes saved by the earlier VMs.
            self.assertEqual(len(self.trace_files(private)), 2)
            self.assertEqual(files[0].read_bytes(), first_bytes)
            self.assertEqual(list(private.glob(".trace-restore-*")), [])
            archive_dir = private / TRACE_DIRECTORY
            self.assertEqual(list(archive_dir.glob(".trace-restore-*")), [])

    async def test_a_replacement_vms_trace_reaches_the_next_replacement(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            prompts = []

            def first(agent, prompt, env):
                write_trace(agent)
                (Path(env.cwd) / "outbox/answer.txt").write_text("first")

            one, _, _ = self.authoring(
                private, lambda role: ScriptedAgent(first), root_name="vm-one",
            )
            await self.run_stage(one, private, "data-qualification", name="first")
            self.assertEqual(len(self.trace_files(private)), 1)

            def second(agent, prompt, env):
                self.assertIn("Optional prior Claude Code sessions", prompt)
                self.assertIn("data-qualification previous authoring execution (restored)", prompt)
                write_trace(agent, SECOND_TRANSCRIPTS)
                (Path(env.cwd) / "outbox/answer.txt").write_text("second")

            two, env_two, _ = self.authoring(
                private, lambda role: ScriptedAgent(second), root_name="vm-two",
            )
            await self.run_stage(two, private, "task-construction", name="second")
            self.assertEqual(len(env_two.restore_roots), 1)
            self.assertEqual(len(self.trace_files(private)), 2)

            def third(agent, prompt, env):
                prompts.append(prompt)
                (Path(env.cwd) / "outbox/answer.txt").write_text("third")

            three, env_three, _ = self.authoring(
                private, lambda role: ScriptedAgent(third), root_name="vm-three",
            )
            response = await self.run_stage(three, private, "verifier-authoring", name="third")
            self.assertEqual((response / "answer.txt").read_text(), "third")
            self.assert_restored_traces(
                env_three, prompts[0], (EXPECTED, SECOND_EXPECTED),
                (
                    "data-qualification previous authoring execution (restored)",
                    "task-construction previous authoring execution (restored)",
                ),
            )
            self.assertEqual(len(self.trace_files(private)), 2)

    async def test_failed_stage_saves_its_trace_for_the_replacement_vm(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            prompts = []

            def failing(agent, prompt, env):
                write_trace(agent)
                raise RuntimeError("primary authoring failure")

            one, env_one, _ = self.authoring(
                private, lambda role: ScriptedAgent(failing), root_name="vm-one",
            )
            with self.assertRaisesRegex(RuntimeError, "primary authoring failure"):
                await self.run_stage(one, private, "data-qualification", name="failed")
            self.assertEqual(env_one.restore_roots, [])
            files = self.trace_files(private)
            self.assertEqual(len(files), 1)
            failed_bytes = files[0].read_bytes()
            self.assertEqual(archive_files(failed_bytes), EXPECTED)

            def recovered(agent, prompt, env):
                prompts.append(prompt)
                (Path(env.cwd) / "outbox/answer.txt").write_text("recovered")

            two, env_two, _ = self.authoring(
                private, lambda role: ScriptedAgent(recovered), root_name="vm-two",
            )
            response = await self.run_stage(two, private, "task-construction", name="recovered")
            self.assertEqual((response / "answer.txt").read_text(), "recovered")
            self.assert_restored_traces(
                env_two, prompts[0], (EXPECTED,),
                ("data-qualification previous authoring execution (restored)",),
            )
            self.assertEqual(files[0].read_bytes(), failed_bytes)

    async def test_damaged_archive_does_not_hide_the_other_available_traces(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            store = AuthoringTraces(private)
            good = store.save("data-qualification", archive_bytes(EXPECTED.items()))
            good_bytes = good.path.read_bytes()
            bad = private / TRACE_DIRECTORY / f"0002-task-construction-{'b' * 32}.tar.gz"
            bad.write_bytes(b"this is not an archive")
            bad_bytes = bad.read_bytes()
            prompts = []

            def replacement(agent, prompt, env):
                prompts.append(prompt)
                (Path(env.cwd) / "outbox/answer.txt").write_text("replacement")

            two, env_two, _ = self.authoring(
                private, lambda role: ScriptedAgent(replacement), root_name="vm-two",
            )
            issues = []
            with diagnostics(lambda event, fields: issues.append((event, fields))):
                response = await self.run_stage(two, private, "verifier-authoring", name="replacement")

            self.assertEqual((response / "answer.txt").read_text(), "replacement")
            self.assert_restored_traces(
                env_two, prompts[0], (EXPECTED,),
                ("data-qualification previous authoring execution (restored)",),
            )
            self.assertEqual([event for event, _ in issues], ["authoring_trace_restore_failed"])
            fields = issues[0][1]
            self.assertEqual(fields["operation"], "e2b_trace_restore")
            self.assertEqual(fields["reason"], "ArtifactError")
            self.assertEqual(fields["trace"], "b" * 32)
            self.assertEqual(bad.read_bytes(), bad_bytes)
            self.assertEqual(good.path.read_bytes(), good_bytes)

    async def test_legacy_latest_checkpoint_is_restored_but_never_rewritten(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            legacy = private / LEGACY_TRACE
            legacy_bytes = archive_bytes(EXPECTED.items())
            legacy.write_bytes(legacy_bytes)
            prompts = []

            def older(agent, prompt, env):
                prompts.append(prompt)
                (Path(env.cwd) / "outbox/answer.txt").write_text("older")

            def newer(agent, prompt, env):
                write_trace(agent, SECOND_TRANSCRIPTS)
                (Path(env.cwd) / "outbox/answer.txt").write_text("newer")

            def factory(role):
                return ScriptedAgent(older if role == "data-qualification" else newer)

            one, env_one, _ = self.authoring(
                private, factory, root_name="vm-one",
            )
            response = await self.run_stage(one, private, "data-qualification", name="older")
            self.assertEqual((response / "answer.txt").read_text(), "older")
            self.assert_restored_traces(
                env_one, prompts[0], (EXPECTED,),
                ("previous authoring execution (restored)",),
            )
            self.assertEqual(legacy.read_bytes(), legacy_bytes)

            response = await self.run_stage(one, private, "task-construction", name="newer")
            self.assertEqual((response / "answer.txt").read_text(), "newer")
            self.assertEqual(legacy.read_bytes(), legacy_bytes)
            files = self.trace_files(private)
            self.assertEqual(len(files), 1)
            self.assertEqual(archive_files(files[0].read_bytes()), SECOND_EXPECTED)

            def next_vm(agent, prompt, env):
                prompts.append(prompt)
                (Path(env.cwd) / "outbox/answer.txt").write_text("next")

            three, env_three, _ = self.authoring(
                private, lambda role: ScriptedAgent(next_vm), root_name="vm-three",
            )
            response = await self.run_stage(three, private, "verifier-authoring", name="next")
            self.assertEqual((response / "answer.txt").read_text(), "next")
            self.assert_restored_traces(
                env_three, prompts[-1], (EXPECTED, SECOND_EXPECTED),
                (
                    "previous authoring execution (restored)",
                    "task-construction previous authoring execution (restored)",
                ),
            )
            self.assertEqual(legacy.read_bytes(), legacy_bytes)

    async def test_missing_or_damaged_archive_never_changes_the_stage(self):
        cases = (
            ("missing", None, None),
            ("legacy_garbage", b"this is not an archive", "ArtifactError"),
            ("legacy_symlink", b"symlink", "trace_checkpoint_invalid"),
            ("empty_trace", b"empty", "native_transcript_missing"),
            ("trace_symlink", b"symlink", "trace_checkpoint_invalid"),
            ("archive_directory_symlink", None, "trace_archive_invalid"),
        )
        for kind, payload, reason in cases:
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as td:
                private = Path(td)
                archive_dir = private / TRACE_DIRECTORY
                legacy = private / LEGACY_TRACE
                if kind == "legacy_garbage":
                    legacy.write_bytes(payload)
                elif kind == "legacy_symlink":
                    legacy.symlink_to(private / "absent-target")
                elif kind == "empty_trace":
                    AuthoringTraces(private).save("data-qualification", archive_bytes())
                elif kind == "trace_symlink":
                    archive_dir.mkdir()
                    (archive_dir / f"0001-data-qualification-{'a' * 32}.tar.gz").symlink_to(
                        private / "absent-target",
                    )
                elif kind == "archive_directory_symlink":
                    target = private / "elsewhere"
                    target.mkdir()
                    archive_dir.symlink_to(target)

                def agent(_agent, _prompt, env):
                    (Path(env.cwd) / "outbox/answer.txt").write_text("ok")

                authoring, env, _ = self.authoring(
                    private, lambda role: ScriptedAgent(agent),
                )
                issues = []
                with diagnostics(lambda event, fields: issues.append((event, fields))):
                    response = await self.run_stage(
                        authoring, private, "data-qualification", name="damaged",
                    )

                self.assertEqual((response / "answer.txt").read_text(), "ok")
                self.assertEqual(env.restore_roots, [])
                self.assertFalse(any("mktemp" in command for command, _, _ in env.calls))
                self.assertEqual(list(private.glob(".trace-restore-*")), [])
                if archive_dir.is_dir():
                    self.assertEqual(list(archive_dir.glob(".trace-restore-*")), [])
                if reason is None:
                    self.assertEqual(issues, [])
                else:
                    self.assertEqual([event for event, _ in issues], ["authoring_trace_restore_failed"])
                    fields = issues[0][1]
                    self.assertEqual(fields["operation"], "e2b_trace_restore")
                    self.assertEqual(fields["stage"], "data-qualification")
                    self.assertEqual(fields["reason"], reason)
                    if kind == "legacy_symlink":
                        self.assertTrue(legacy.is_symlink())
                    elif kind == "legacy_garbage":
                        self.assertEqual(legacy.read_bytes(), payload)
                    elif kind == "archive_directory_symlink":
                        self.assertTrue(archive_dir.is_symlink())

    async def test_empty_trace_does_not_replace_a_saved_archive(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)

            def first(agent, prompt, env):
                write_trace(agent)
                (Path(env.cwd) / "outbox/answer.txt").write_text("first")

            def factory(role):
                return ScriptedAgent(first if role == "data-qualification" else second)

            one, env_one, _ = self.authoring(
                private, factory, root_name="vm-one",
            )
            await self.run_stage(one, private, "data-qualification", name="first")
            files = self.trace_files(private)
            self.assertEqual(len(files), 1)
            before = files[0].read_bytes()
            self.assertEqual(archive_files(before), EXPECTED)

            def second(agent, prompt, env):
                # The previous trace is visible, but this execution writes no
                # native transcript. Its empty export must not add an archive.
                self.assertIn("Optional prior Claude Code sessions", prompt)
                (Path(env.cwd) / "outbox/answer.txt").write_text("second")

            response = await self.run_stage(one, private, "verifier-authoring", name="second")
            self.assertEqual((response / "answer.txt").read_text(), "second")
            self.assertEqual(env_one.restore_roots, [])
            files = self.trace_files(private)
            self.assertEqual(len(files), 1)
            self.assertEqual(files[0].read_bytes(), before)
            self.assertEqual(list(private.glob(".trace-restore-*")), [])
            self.assertEqual(list((private / TRACE_DIRECTORY).glob(".trace-restore-*")), [])

    async def test_audit_rejects_the_store_and_leaves_authoring_archives_untouched(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)

            def seed(agent, prompt, env):
                write_trace(agent)
                (Path(env.cwd) / "outbox/answer.txt").write_text("seed")

            authoring, _, _ = self.authoring(
                private, lambda role: ScriptedAgent(seed), root_name="authoring",
            )
            await self.run_stage(authoring, private, "data-qualification", name="seed")
            before = self.trace_files(private)[0].read_bytes()

            root = private / "audit-vm"
            root.mkdir()
            env = LocalEnv()
            self.addCleanup(env.cleanup)

            def audit(agent, prompt, env):
                self.assertNotIn("Optional prior Claude Code sessions", prompt)
                # If the store leaked into a non-authoring stage, this
                # transcript would create another authoring archive.
                write_trace(agent)
                (Path(env.cwd) / "outbox/answer.txt").write_text("audit")

            with self.assertRaisesRegex(ArtifactError, "must not receive"):
                LocalStage(
                    env, ScriptedAgent(audit), object, root, 10,
                    role="reward-hack-audit", trace_store=AuthoringTraces(private),
                )
            stage = LocalStage(
                env, ScriptedAgent(audit), object, root, 10,
                role="reward-hack-audit",
            )
            self.assertIsNone(stage.trace_store)
            response = private / "audit-response"
            await stage.run(
                request_for(private, "audit"), response, "audit prompt",
            )
            self.assertEqual((response / "answer.txt").read_text(), "audit")
            self.assertEqual(env.restore_roots, [])
            self.assertFalse(any("mktemp" in command for command, _, _ in env.calls))
            files = self.trace_files(private)
            self.assertEqual(len(files), 1)
            self.assertEqual(files[0].read_bytes(), before)

    async def test_audit_store_restores_only_prior_audit_attempts(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            authoring = AuthoringTraces(private)
            authoring.save("data-qualification", archive_bytes([
                ("sessions/projects/authoring/session.jsonl", b'{"type":"user"}\n'),
            ]))
            audit_store = AuthoringTraces(private, AUDIT_TRACE_DIRECTORY, legacy=False)
            audit_store.save("reward-hack-audit", archive_bytes([
                ("sessions/projects/audit/session.jsonl", b'{"type":"assistant"}\n'),
            ]))

            root = private / "audit-vm"
            root.mkdir()
            env = LocalEnv()
            self.addCleanup(env.cleanup)
            prompts = []

            def audit(agent, prompt, env):
                prompts.append(prompt)
                write_trace(agent, SECOND_TRANSCRIPTS)
                (Path(env.cwd) / "outbox/answer.txt").write_text("audit")

            stage = LocalStage(
                env, ScriptedAgent(audit), object, root, 10,
                role="reward-hack-audit", shared=False, history=[], trace_store=audit_store,
                audit_traces=True,
            )
            response = private / "audit-response"
            await stage.run(request_for(private, "audit"), response, "audit prompt")

            self.assertEqual(len(env.restore_roots), 1)
            self.assertIn("Optional prior Claude Code sessions", prompts[0])
            self.assertIn(
                f"- reward-hack-audit previous authoring execution (restored): "
                f"{env.restore_roots[0].as_posix()}/sessions/projects",
                prompts[0],
            )
            self.assertNotIn("- data-qualification", prompts[0])
            self.assertEqual(len(authoring.entries()), 1)
            self.assertEqual(len(audit_store.entries()), 2)
            self.assertEqual((response / "answer.txt").read_text(), "audit")

    async def test_verifier_restores_authoring_and_verifier_history(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            authoring = AuthoringTraces(private)
            authoring.save("task-construction", archive_bytes([
                ("sessions/projects/authoring/session.jsonl", b'{"type":"user"}\n'),
            ]))
            verifier = AuthoringTraces(private, VERIFIER_TRACE_DIRECTORY, legacy=False)
            verifier.save("verifier-authoring", archive_bytes([
                ("sessions/projects/verifier/session.jsonl", b'{"type":"assistant"}\n'),
            ]))

            root = private / "verifier-vm"
            root.mkdir()
            env = LocalEnv()
            self.addCleanup(env.cleanup)
            prompts = []

            def verify(agent, prompt, env):
                prompts.append(prompt)
                write_trace(agent, SECOND_TRANSCRIPTS)
                (Path(env.cwd) / "outbox/answer.txt").write_text("verify")

            stage = LocalStage(
                env, ScriptedAgent(verify), object, root, 10,
                role="verifier-authoring", shared=False, history=[], trace_store=verifier,
                restore_stores=[authoring, verifier],
            )
            response = private / "verifier-response"
            await stage.run(request_for(private, "verifier"), response, "verify prompt")

            self.assertEqual(len(env.restore_roots), 2)
            self.assertIn("Optional prior Claude Code sessions", prompts[0])
            self.assertIn("- task-construction previous authoring execution (restored)", prompts[0])
            self.assertIn("- verifier-authoring previous authoring execution (restored)", prompts[0])
            self.assertEqual(len(authoring.entries()), 1)
            self.assertEqual(len(verifier.entries()), 2)
            self.assertEqual((response / "answer.txt").read_text(), "verify")

    async def test_calibration_feedback_path_is_added_to_prompt_without_history(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            root = private / "vm"
            root.mkdir()
            env = LocalEnv()
            self.addCleanup(env.cleanup)
            prompts = []

            def build(agent, prompt, env):
                prompts.append(prompt)
                write_trace(agent)
                (Path(env.cwd) / "outbox/answer.txt").write_text("build")

            stage = LocalStage(
                env, ScriptedAgent(build), object, root, 10,
                role="task-construction",
            )
            request = request_for(private, "calibration")
            (request / "inbox" / "calibration-feedback.json").write_text("{}")
            response = private / "response"
            await stage.run(request, response, "build prompt")

            self.assertIn("Optional prior Claude Code sessions", prompts[0])
            self.assertIn(
                "- calibration feedback (file, not a session): "
                "inbox/calibration-feedback.json "
                "(five calibration rollout traces and answer artifacts)",
                prompts[0],
            )
            self.assertEqual((response / "answer.txt").read_text(), "build")


class AuthoringTracesTest(unittest.TestCase):
    """The controller-local store is append-only, ordered and traversal-safe."""

    def test_saves_are_separate_and_sorted_by_sequence(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            store = AuthoringTraces(private)
            first = store.save("data-qualification", b"first")
            second = store.save("../../task construction", b"second")

            self.assertEqual([entry.sequence for entry in store.entries()], [1, 2])
            self.assertEqual(
                [entry.stage for entry in store.entries()],
                ["data-qualification", "task-construction"],
            )
            self.assertEqual(first.path.read_bytes(), b"first")
            self.assertEqual(second.path.read_bytes(), b"second")
            self.assertEqual(second.path.parent, private / TRACE_DIRECTORY)
            self.assertNotIn("..", second.path.name)
            self.assertEqual(list(private.glob(".trace-*.tmp")), [])

    def test_legacy_checkpoint_sorts_first_and_new_saves_start_after_it(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            legacy = private / LEGACY_TRACE
            legacy.write_bytes(b"legacy")
            store = AuthoringTraces(private)

            entry = store.save("verifier-authoring", b"new")

            self.assertEqual([record.identifier for record in store.entries()], ["legacy", entry.identifier])
            self.assertTrue(store.entries()[0].legacy)
            self.assertEqual(store.entries()[0].sequence, 0)
            self.assertEqual(entry.sequence, 1)
            self.assertEqual(legacy.read_bytes(), b"legacy")

    def test_symlinked_archive_root_is_rejected_without_following_it(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            target = private / "elsewhere"
            target.mkdir()
            (target / f"0001-data-qualification-{'a' * 32}.tar.gz").write_bytes(b"trace")
            (private / TRACE_DIRECTORY).symlink_to(target)
            store = AuthoringTraces(private)

            with self.assertRaisesRegex(ArtifactError, "Invalid authoring trace archive"):
                store.entries()
            with self.assertRaisesRegex(ArtifactError, "Invalid authoring trace archive"):
                store.save("data-qualification", b"new")
            self.assertEqual(
                (target / f"0001-data-qualification-{'a' * 32}.tar.gz").read_bytes(), b"trace",
            )


if __name__ == "__main__":
    unittest.main()
