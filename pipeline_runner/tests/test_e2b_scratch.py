"""Exercise authoring agent_workspace restore/save against a local shell, never E2B."""

import asyncio
import io
import os
import shutil
import tarfile
import tempfile
import types
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from pipeline_runner.backends import e2b as e2b_module
from pipeline_runner.backends.e2b import (
    SCRATCH_MAX_FILES, AuthoringSandbox, E2BBackend, E2BStage, ScratchError, _scratch_snapshot,
)
from pipeline_runner.packaging.artifacts import ArtifactError
from pipeline_runner.runtime.failures import InfrastructureFailure, diagnostics
from pipeline_runner.runtime.traces import AUDIT_TRACE_DIRECTORY, TRACE_DIRECTORY, AuthoringTraces


def make_tar(*entries):
    """Build an untrusted-shaped tar for stash validation tests."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        for entry in entries:
            kind, name, *rest = entry
            info = tarfile.TarInfo(name)
            info.mtime = 0
            if kind == "dir":
                info.type = tarfile.DIRTYPE
                info.mode = 0o755
                tar.addfile(info)
            elif kind == "file":
                info.size = len(rest[0])
                info.mode = rest[1] if len(rest) > 1 else 0o644
                tar.addfile(info, io.BytesIO(rest[0]))
            elif kind == "symlink":
                info.type = tarfile.SYMTYPE
                info.linkname = rest[0]
                tar.addfile(info)
            elif kind == "hardlink":
                info.type = tarfile.LNKTYPE
                info.linkname = rest[0]
                tar.addfile(info)
            elif kind == "fifo":
                info.type = tarfile.FIFOTYPE
                tar.addfile(info)
            else:
                raise AssertionError(kind)
    return buffer.getvalue()


def tar_entries(data):
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        return {
            member.name: (
                member.isdir(),
                None if member.isdir() else tar.extractfile(member).read(),
                member.mode,
            )
            for member in tar
        }


class MemoryStash:
    def __init__(self, data=None):
        self.data = data
        self.loads = 0
        self.saves = []
        self.load_error = None
        self.save_error = None

    async def load(self):
        self.loads += 1
        if self.load_error is not None:
            raise self.load_error
        return self.data

    async def save(self, data):
        if self.save_error is not None:
            raise self.save_error
        self.saves.append(data)
        self.data = data


class LocalEnv:
    """Run the same shell commands the E2B environment would, as this user."""

    def __init__(self):
        self.sandbox = types.SimpleNamespace(sandbox_id="local-fixture")
        self.unhealthy = False
        self.default_user = "user"
        self.cwd = "/"
        self.on_agent_output = None
        self.calls = []

    async def exec(self, command, cwd=None, env=None, timeout_sec=None, user=None):
        self.calls.append((command, cwd, user))
        proc = await asyncio.create_subprocess_exec(
            "bash", "-c", command, cwd=cwd or self.cwd,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await proc.communicate()
        return types.SimpleNamespace(
            stdout=stdout.decode(), stderr=stderr.decode(), return_code=proc.returncode,
        )

    async def write_file(self, path, data, *, user=None):
        Path(path).write_bytes(data)

    async def checked(self, command, *, cwd=None, user=None, timeout_sec=None):
        result = await self.exec(command, cwd=cwd, user=user, timeout_sec=timeout_sec)
        if result.return_code:
            raise ArtifactError("fixture command failed")
        return result.stdout.strip()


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


def request_for(private, name="request"):
    request = private / f"{name}-request"
    (request / "inbox").mkdir(parents=True)
    (request / "inbox" / "marker").write_text("fixture")
    return request


class ScratchAuthoringTest(unittest.IsolatedAsyncioTestCase):
    def authoring(self, private, agent, stash, *, timeout=10, root_name="vm"):
        root = private / root_name
        root.mkdir()
        env = LocalEnv()
        return AuthoringSandbox(LocalBackend(agent, timeout), env, root, private, stash), env, root

    async def run_stage(self, authoring, private, role):
        stage = authoring.stage(role)
        await stage.run(request_for(private, role), private / f"response-{role}", f"{role} prompt")
        return stage

    async def test_first_stage_restores_once_and_each_stage_saves_as_author(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash(make_tar(
                ("dir", "empty"),
                ("file", "notes.txt", b"from snapshot"),
            ))
            observations = []

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        observations.append((
                            role,
                            (work / "inbox/marker").is_file(),
                            (work / "agent_workspace/notes.txt").read_text()
                            if (work / "agent_workspace/notes.txt").is_file() else None,
                            (work / "agent_workspace/empty").is_dir(),
                        ))
                        if role == "data-qualification":
                            (work / "agent_workspace/notes.txt").unlink()
                            (work / "agent_workspace/kept").mkdir()
                            (work / "agent_workspace/new.txt").write_text("stage one")
                        else:
                            self.assertFalse((work / "agent_workspace/notes.txt").exists())
                            (work / "agent_workspace/second.txt").write_text("stage two")
                        (work / "outbox/answer.txt").write_text(role)
                return Agent()

            authoring, env, root = self.authoring(private, agent, stash)
            await self.run_stage(authoring, private, "data-qualification")
            await self.run_stage(authoring, private, "task-construction")

            self.assertEqual(observations[0][1:], (True, "from snapshot", True))
            self.assertEqual(observations[1][1:], (True, None, True))
            self.assertFalse((root / "workspace/agent_workspace/notes.txt").exists())
            self.assertEqual(stash.loads, 1)
            self.assertEqual(len(stash.saves), 2)

            first = tar_entries(stash.saves[0])
            self.assertEqual(set(first), {"empty", "kept", "new.txt"})
            self.assertTrue(first["empty"][0])
            self.assertTrue(first["kept"][0])
            self.assertEqual(first["new.txt"][1], b"stage one")
            second = tar_entries(stash.saves[1])
            self.assertEqual(set(second), {"empty", "kept", "new.txt", "second.txt"})

            # Restore and save run as the ordinary author, never as root.
            scratch_calls = [
                call for call in env.calls
                if "mkdir -m 700 -- agent_workspace" in call[0] or "find -P agent_workspace" in call[0]
            ]
            self.assertEqual(len(scratch_calls), 3)
            self.assertTrue(all(user is None for _, _, user in scratch_calls))

    async def test_only_agent_workspace_is_persisted_not_a_legacy_scratch_directory(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash()

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        self.assertFalse((work / "scratch").exists())
                        (work / "agent_workspace/keep.txt").write_text("keep")
                        (work / "scratch").mkdir()
                        (work / "scratch/legacy.txt").write_text("not persisted")
                        (work / "outbox/answer.txt").write_text("ok")
                return Agent()

            authoring, _, _ = self.authoring(private, agent, stash)
            await self.run_stage(authoring, private, "data-qualification")

            self.assertEqual(stash.loads, 1)
            self.assertEqual(len(stash.saves), 1)
            self.assertEqual(set(tar_entries(stash.saves[0])), {"keep.txt"})

    async def test_restore_failure_warns_and_never_saves_over_the_stash(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash(b"not a tar")

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        self.assertFalse((work / "agent_workspace/notes.txt").exists())
                        (work / "agent_workspace/local.txt").write_text("local")
                        (work / "outbox/answer.txt").write_text("ok")
                return Agent()

            authoring, _, _ = self.authoring(private, agent, stash)
            issues = []
            with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                await self.run_stage(authoring, private, "data-qualification")
                await self.run_stage(authoring, private, "task-construction")

            self.assertEqual([kind for kind, _ in issues], ["scratch_restore_failed"])
            self.assertEqual(issues[0][1]["reason"], "scratch_invalid")
            self.assertEqual(issues[0][1]["stage"], "data-qualification")
            self.assertEqual(stash.loads, 1)
            self.assertEqual(stash.saves, [])
            self.assertEqual(stash.data, b"not a tar")

    async def test_load_error_is_a_warning_and_does_not_change_the_stage_result(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash()
            stash.load_error = OSError("nfs unavailable")

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        (work / "agent_workspace/fresh.txt").write_text("fresh")
                        (work / "outbox/answer.txt").write_text("ok")
                return Agent()

            authoring, _, _ = self.authoring(private, agent, stash)
            issues = []
            with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                await self.run_stage(authoring, private, "data-qualification")

            self.assertEqual([kind for kind, _ in issues], ["scratch_restore_failed"])
            self.assertEqual(issues[0][1]["reason"], "scratch_load_failed")
            self.assertNotIn("nfs unavailable", repr(issues[0][1]))
            self.assertEqual(stash.saves, [])

    async def test_restore_validates_before_extracting_anything(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash(make_tar(("file", "../escape", b"owned")))

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        self.assertFalse((work / "escape").exists())
                        (work / "agent_workspace/ok.txt").write_text("ok")
                        (work / "outbox/answer.txt").write_text("ok")
                return Agent()

            authoring, _, root = self.authoring(private, agent, stash)
            issues = []
            with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                await self.run_stage(authoring, private, "data-qualification")

            self.assertEqual([kind for kind, _ in issues], ["scratch_restore_failed"])
            self.assertEqual(issues[0][1]["reason"], "scratch_invalid")
            self.assertFalse((root / "workspace/escape").exists())
            self.assertFalse((private / "escape").exists())
            self.assertTrue((root / "workspace/agent_workspace/ok.txt").is_file())
            self.assertEqual(stash.saves, [])

    async def test_save_failure_is_a_warning_and_does_not_mask_the_agent_error(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash()
            stash.save_error = OSError("private storage detail")

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        raise RuntimeError("primary agent failure")
                return Agent()

            authoring, _, _ = self.authoring(private, agent, stash)
            issues = []
            with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                with self.assertRaisesRegex(RuntimeError, "primary agent failure"):
                    await self.run_stage(authoring, private, "data-qualification")

            self.assertEqual([kind for kind, _ in issues], ["scratch_save_failed"])
            self.assertEqual(issues[0][1]["reason"], "scratch_store_failed")
            self.assertEqual(issues[0][1]["stage"], "data-qualification")
            self.assertNotIn("private storage detail", repr(issues[0][1]))
            self.assertIsNone(stash.data)

    async def test_timeout_and_cancellation_still_snapshot_the_workspace(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            timeout = asyncio.timeout
            stage_timeout = timeout(None)

            class SlowAgent:
                async def run(self, prompt, env, context):
                    (Path(env.cwd) / "agent_workspace/in-flight.txt").write_text("time out")
                    # Expire only once the workspace is prepared and the agent is running.
                    stage_timeout.reschedule(asyncio.get_running_loop().time())
                    await asyncio.Event().wait()

            stash = MemoryStash()
            authoring, _, _ = self.authoring(private, lambda role: SlowAgent(), stash, timeout=None)
            issues = []
            with (
                patch.object(asyncio, "timeout", side_effect=lambda delay: (
                    stage_timeout if delay is None else timeout(delay)
                )),
                diagnostics(lambda kind, fields: issues.append((kind, fields))),
            ):
                with self.assertRaises(TimeoutError):
                    await self.run_stage(authoring, private, "data-qualification")
            self.assertEqual(issues, [])
            self.assertEqual(len(stash.saves), 1)
            self.assertIn("in-flight.txt", tar_entries(stash.saves[0]))

        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            started = asyncio.Event()

            class WaitingAgent:
                async def run(self, prompt, env, context):
                    (Path(env.cwd) / "agent_workspace/in-flight.txt").write_text("cancel me")
                    started.set()
                    await asyncio.Event().wait()

            stash = MemoryStash()
            authoring, _, _ = self.authoring(private, lambda role: WaitingAgent(), stash)
            stage = authoring.stage("data-qualification")
            task = asyncio.create_task(
                stage.run(request_for(private), private / "response", "cancel prompt")
            )
            await asyncio.wait_for(started.wait(), 5)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(len(stash.saves), 1)
            self.assertIn("in-flight.txt", tar_entries(stash.saves[0]))

    async def test_unprepared_workspace_skips_restore_and_save(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash(make_tar(("file", "notes.txt", b"old")))

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        raise AssertionError("agent must not start")
                return Agent()

            authoring, env, root = self.authoring(private, agent, stash)
            (root / "workspace").write_text("not a directory")
            issues = []
            with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                with self.assertRaises(InfrastructureFailure):
                    await self.run_stage(authoring, private, "data-qualification")

            self.assertEqual(stash.loads, 0)
            self.assertEqual(stash.saves, [])
            self.assertTrue(env.unhealthy)
            self.assertIn("workspace_reset_failed", [kind for kind, _ in issues])

    async def test_top_level_agent_workspace_symlink_is_not_followed(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            original = make_tar(("file", "notes.txt", b"old"))
            stash = MemoryStash(original)

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        shutil.rmtree(work / "agent_workspace")
                        (work / "outside").mkdir()
                        (work / "outside/secret.txt").write_text("do not snapshot")
                        (work / "agent_workspace").symlink_to(work / "outside", target_is_directory=True)
                        (work / "outbox/answer.txt").write_text("ok")
                return Agent()

            authoring, _, _ = self.authoring(private, agent, stash)
            issues = []
            with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                await self.run_stage(authoring, private, "data-qualification")

            self.assertEqual([kind for kind, _ in issues], ["scratch_save_failed"])
            self.assertEqual(issues[0][1]["reason"], "scratch_export_failed")
            self.assertEqual(stash.saves, [])
            self.assertEqual(stash.data, original)

    async def test_only_plain_single_link_entries_enter_the_snapshot(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash()

            def agent(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        scratch = work / "agent_workspace"
                        (scratch / "named.txt").write_text("named")
                        (scratch / "empty").mkdir()
                        (scratch / "link").symlink_to(scratch / "named.txt")
                        (scratch / "hard-source").write_text("hard")
                        os.link(scratch / "hard-source", scratch / "hard-copy")
                        os.mkfifo(scratch / "pipe")
                        (work / "outbox/answer.txt").write_text("ok")
                return Agent()

            authoring, _, _ = self.authoring(private, agent, stash)
            issues = []
            with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                await self.run_stage(authoring, private, "data-qualification")

            self.assertEqual(issues, [])
            self.assertEqual(len(stash.saves), 1)
            entries = tar_entries(stash.saves[0])
            self.assertEqual(set(entries), {"empty", "named.txt"})
            self.assertTrue(entries["empty"][0])

    async def test_empty_snapshot_is_a_no_op_but_stages_still_save(self):
        for data in (b"", _scratch_snapshot(make_tar())[0]):
            with self.subTest(data=data[:8]):
                with tempfile.TemporaryDirectory() as td:
                    private = Path(td)
                    stash = MemoryStash(data)

                    def agent(role):
                        class Agent:
                            async def run(self_agent, prompt, env, _):
                                work = Path(env.cwd)
                                self.assertEqual(list((work / "agent_workspace").iterdir()), [])
                                (work / "agent_workspace/result.txt").write_text("result")
                                (work / "outbox/answer.txt").write_text("ok")
                        return Agent()

                    authoring, _, _ = self.authoring(private, agent, stash)
                    issues = []
                    with diagnostics(lambda kind, fields: issues.append((kind, fields))):
                        await self.run_stage(authoring, private, "data-qualification")

                    self.assertEqual(issues, [])
                    self.assertEqual(stash.loads, 1)
                    self.assertEqual(len(stash.saves), 1)
                    self.assertEqual(
                        set(tar_entries(stash.saves[0])), {"result.txt"},
                    )

    async def test_a_replacement_vm_restores_the_latest_snapshot(self):
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            stash = MemoryStash()

            def first(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        (Path(env.cwd) / "agent_workspace/first.txt").write_text("vm one")
                        (Path(env.cwd) / "outbox/answer.txt").write_text("ok")
                return Agent()

            def second(role):
                class Agent:
                    async def run(self_agent, prompt, env, _):
                        work = Path(env.cwd)
                        self.assertEqual((work / "agent_workspace/first.txt").read_text(), "vm one")
                        (work / "agent_workspace/second.txt").write_text("vm two")
                        (work / "outbox/answer.txt").write_text("ok")
                return Agent()

            one, _, _ = self.authoring(private, first, stash, root_name="vm-one")
            await self.run_stage(one, private, "data-qualification")
            two, _, _ = self.authoring(private, second, stash, root_name="vm-two")
            await self.run_stage(two, private, "task-construction")

            self.assertEqual(stash.loads, 2)
            self.assertEqual(len(stash.saves), 2)
            self.assertEqual(
                set(tar_entries(stash.saves[-1])), {"first.txt", "second.txt"},
            )

    async def test_audit_scope_and_authoring_scope_have_separate_stash_access(self):
        class Backend(E2BBackend):
            pass

        backend = Backend(
            template="template", pool="pilot", model="test-model", timeout=60,
            claude_user="user", model_endpoint=object(), max_turns=40,
        )
        stash = MemoryStash()
        stages = []

        def fake_stage(environment, root, private, role, *, read_only_inputs=False,
                       history=None, scratch=None, trace_store=None, restore_stores=None,
                       audit_traces=False, shared=None):
            stage = types.SimpleNamespace(
                role=role, scratch=scratch, trace_store=trace_store,
                restore_stores=restore_stores, shared=shared,
                close=AsyncMock(), invalidate_repair=Mock(),
            )
            stages.append(stage)
            return stage

        @asynccontextmanager
        async def fake_sandbox(role):
            yield LocalEnv(), "/tmp/x5-stage.01234567"

        backend._sandbox = fake_sandbox
        backend.stage = fake_stage
        with tempfile.TemporaryDirectory() as td:
            private = Path(td)
            async with backend.session("reward-hack-audit", private) as audit:
                self.assertIsNone(audit.scratch)
                self.assertIsNotNone(audit.trace_store)
                self.assertEqual(audit.trace_store.directory, private / AUDIT_TRACE_DIRECTORY)
                self.assertFalse(audit.shared)
            async with backend.authoring_session(private, scratch=stash) as authoring:
                authoring.stage("data-qualification")
                authoring.stage("verifier-authoring")
                self.assertTrue(authoring.healthy)
                self.assertEqual(stages[1].trace_store.directory, private / TRACE_DIRECTORY)
                self.assertIs(stages[1].trace_store, stages[2].trace_store)

        self.assertIsNone(stages[0].scratch)
        self.assertIs(stages[1].scratch, stages[2].scratch)
        self.assertIs(stages[1].scratch.stash, stash)


class ScratchSnapshotTest(unittest.TestCase):
    def test_rejects_links_traversal_duplicates_and_oversized_inputs(self):
        cases = (
            (make_tar(("symlink", "link", "target")), "scratch_invalid"),
            (make_tar(("hardlink", "hard", "source")), "scratch_invalid"),
            (make_tar(("fifo", "pipe")), "scratch_invalid"),
            (make_tar(("file", "../escape", b"x")), "scratch_invalid"),
            (make_tar(("file", "/etc/passwd", b"x")), "scratch_invalid"),
            (make_tar(("file", "a", b"1"), ("file", "a", b"2")), "scratch_invalid"),
            (make_tar(("file", "a", b"1"), ("file", "a/b", b"2")), "scratch_invalid"),
        )
        for data, reason in cases:
            with self.subTest(reason=reason):
                with self.assertRaises(ScratchError) as recorded:
                    _scratch_snapshot(data)
                self.assertEqual(recorded.exception.reason, reason)

        with patch.object(e2b_module, "SCRATCH_MAX_FILES", 2):
            with self.assertRaises(ScratchError) as recorded:
                _scratch_snapshot(make_tar(
                    ("file", "a", b"1"), ("file", "b", b"2"), ("file", "c", b"3"),
                ))
            self.assertEqual(recorded.exception.reason, "scratch_invalid")

        with patch.object(e2b_module, "SCRATCH_LIMIT", 1024):
            with self.assertRaises(ScratchError) as recorded:
                _scratch_snapshot(make_tar(("file", "large", b"x" * 2048)))
            self.assertEqual(recorded.exception.reason, "scratch_too_large")

    def test_requires_the_expected_prefix_and_preserves_empty_directories(self):
        with self.assertRaises(ScratchError):
            _scratch_snapshot(make_tar(("file", "other/a", b"x")), prefix="agent_workspace/")

        snapshot, count = _scratch_snapshot(
            make_tar(("dir", "agent_workspace/kept-empty"), ("file", "agent_workspace/a", b"x")),
            prefix="agent_workspace/",
        )
        self.assertEqual(count, 2)
        entries = tar_entries(snapshot)
        self.assertEqual(set(entries), {"kept-empty", "a"})
        self.assertTrue(entries["kept-empty"][0])

    def test_empty_archive_round_trips_without_members(self):
        snapshot, count = _scratch_snapshot(make_tar())
        self.assertEqual(count, 0)
        self.assertEqual(tar_entries(snapshot), {})


if __name__ == "__main__":
    unittest.main()
