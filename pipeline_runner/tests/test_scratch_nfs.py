"""Regressions for the isolated NFS checkpoint store.

The E2B VM is always faked.  The Python programs that run inside the storage
VM are executed locally against temporary directories, so the atomic replace,
symlink refusal and cleanup scope are exercised as real filesystem operations.
"""

import asyncio
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.backends import scratch_nfs
from pipeline_runner.backends.scratch_nfs import (
    CHECKPOINT_LIMIT,
    CHECKPOINT_NAMESPACE,
    CHECKPOINT_SNAPSHOT,
    CONTROLLER_SCRATCH_NAMESPACE,
    LEGACY_SCRATCH_NAMESPACE,
    LEGACY_SCRATCH_SNAPSHOT,
    MOUNT_DIR,
    MOUNT_OPTIONS,
    NFS_EXPORT,
    NFS_SERVER,
    NFS_SOURCE,
    CheckpointNFS,
    MountedScratchNFS,
    validate_batch,
    validate_run_id,
)
from pipeline_runner.runtime.failures import InfrastructureFailure


class CommandExitException(Exception):
    def __init__(self, exit_code, stdout="", stderr=""):
        self.exit_code, self.stdout, self.stderr = exit_code, stdout, stderr


class Result:
    def __init__(self, stdout="", exit_code=0, stderr=""):
        self.exit_code, self.stdout, self.stderr = exit_code, stdout, stderr


DEFAULT_CLEAN_REPORT = json.dumps({
    "batch": "batch-1", "apply": False,
    "namespaces": [
        {"namespace": CHECKPOINT_NAMESPACE, "files": [], "directories": [],
         "skipped": [], "leftover": []},
        {"namespace": LEGACY_SCRATCH_NAMESPACE, "files": [], "directories": [],
         "skipped": [], "leftover": []},
    ],
    "files": [], "directories": [], "skipped": [], "leftover": [],
})


class FakeSandbox:
    """One fake storage VM, configured by its fleet when it is created."""

    def __init__(self, fleet, sandbox_id):
        self.fleet = fleet
        self.sandbox_id = sandbox_id
        self.calls = []
        self.files_writes = []
        self.files_reads = []
        self.events = []
        self.mount_source = fleet.mount_source
        self.mount_exit = fleet.mount_exit
        self.isolation_exit = fleet.isolation_exit
        self.probe_stdout = fleet.probe_stdout
        self.commit_exit = fleet.commit_exit
        self.clean_stdout = fleet.clean_stdout
        self.read_chunks = list(fleet.read_chunks)
        self.unmount_started = fleet.unmount_started
        self.unmount_release = fleet.unmount_release
        self.kill_started = fleet.kill_started
        self.kill_release = fleet.kill_release
        self.commands = types.SimpleNamespace(run=self.run)
        self.files = types.SimpleNamespace(write=self.write, read=self.read)
        self.kill = AsyncMock(side_effect=self._kill)
        self.set_timeout = AsyncMock()

    async def _kill(self):
        self.events.append("kill")
        if self.kill_started is not None:
            self.kill_started.set()
        if self.kill_release is not None:
            await self.kill_release.wait()

    async def run(self, command, **kwargs):
        self.calls.append((command, kwargs))
        if "mktemp -d /tmp/x5-checkpoint." in command:
            return Result(f"/tmp/x5-checkpoint.{self.fleet.next_upload():08d}\n")
        if "for name in ANTHROPIC_API_KEY" in command:
            return Result(exit_code=self.isolation_exit)
        if "umount" in command:
            self.events.append("unmount")
            if self.unmount_started is not None:
                self.unmount_started.set()
            if self.unmount_release is not None:
                await self.unmount_release.wait()
            self.mount_source = None
            return Result()
        if "mountpoint -q" in command:
            return Result("UNMOUNTED\n" if self.mount_source is None
                          else f"{self.mount_source}\n")
        if "mount -t nfs" in command:
            if self.mount_exit:
                return Result(exit_code=self.mount_exit)
            self.mount_source = NFS_SOURCE
            return Result()
        if "# x5-checkpoint-probe" in command:
            return Result(self.probe_stdout + "\n")
        if "# x5-checkpoint-commit" in command:
            if self.commit_exit:
                return Result("FAIL test\n", self.commit_exit)
            data = self.files_writes[-1][1]
            return Result(
                f"OK {hashlib.sha256(data).hexdigest()} {len(data)}\n",
            )
        if "# x5-checkpoint-clean" in command:
            return Result(self.clean_stdout)
        if "rm -rf --" in command:
            return Result()
        return Result()

    async def write(self, path, data, user=None):
        self.files_writes.append((path, bytes(data), user))

    async def read(self, path, **kwargs):
        self.files_reads.append((path, kwargs))
        chunks = list(self.read_chunks)

        async def iterator():
            for chunk in chunks:
                yield chunk

        return iterator()


class FakeSandboxFleet:
    """Create a distinct fake VM for every storage operation."""

    def __init__(self, *, mount_source=None, mount_exit=0, isolation_exit=0,
                 probe_stdout="MISSING", commit_exit=0,
                 clean_stdout=DEFAULT_CLEAN_REPORT, read_chunks=(),
                 unmount_started=None, unmount_release=None,
                 kill_started=None, kill_release=None):
        self.mount_source = mount_source
        self.mount_exit = mount_exit
        self.isolation_exit = isolation_exit
        self.probe_stdout = probe_stdout
        self.commit_exit = commit_exit
        self.clean_stdout = clean_stdout
        self.read_chunks = read_chunks
        self.unmount_started = unmount_started
        self.unmount_release = unmount_release
        self.kill_started = kill_started
        self.kill_release = kill_release
        self.instances = []
        self._upload_number = 0

    def next_upload(self):
        self._upload_number += 1
        return self._upload_number

    async def create(self, **kwargs):
        sandbox = FakeSandbox(self, f"checkpoint-vm-{len(self.instances) + 1}")
        self.instances.append(sandbox)
        return sandbox


class ScratchTestCase(unittest.IsolatedAsyncioTestCase):
    def make(self, **options):
        fleet = FakeSandboxFleet(**options)
        create = AsyncMock(side_effect=fleet.create)
        return CheckpointNFS("template-1", "pilot", "batch-1"), fleet, create

    def assert_cleaned(self, sandbox):
        self.assertEqual(sandbox.events.count("unmount"), 1, sandbox.events)
        self.assertEqual(sandbox.events.count("kill"), 1, sandbox.events)
        self.assertLess(sandbox.events.index("unmount"), sandbox.events.index("kill"))
        sandbox.kill.assert_awaited_once()


def e2b_modules(create):
    return {
        "e2b": types.SimpleNamespace(AsyncSandbox=types.SimpleNamespace(create=create)),
        "e2b.sandbox.commands.command_handle": types.SimpleNamespace(
            CommandExitException=CommandExitException,
        ),
    }


class ValidationTest(unittest.TestCase):
    def test_batch_names_are_single_safe_components(self):
        self.assertEqual(validate_batch("batch-1"), "batch-1")
        self.assertEqual(validate_batch("A.b_c-9"), "A.b_c-9")
        self.assertEqual(validate_batch("a" * 64), "a" * 64)
        for value in (
            "", ".", "..", ".hidden", "-leading", "_leading", "a/b", "../x",
            "a b", "a\\b", "a\n", "a" * 65, 7, None, b"batch",
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_batch(value)

    def test_run_ids_are_exactly_32_lowercase_hex_characters(self):
        self.assertEqual(validate_run_id("0123456789abcdef" * 2), "0123456789abcdef" * 2)
        for value in (
            "", "a" * 31, "a" * 33, "A" * 32, "g" * 32,
            "01234567-89ab-cdef-0123-456789abcdef", None,
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_run_id(value)

    def test_constructor_validates_template_pool_and_batch(self):
        store = CheckpointNFS("template-1", "pilot", "batch-1")
        self.assertEqual((store.template, store.pool, store.batch), ("template-1", "pilot", "batch-1"))
        for args in (
            ("", "pilot", "batch-1"),
            ("template-1", "", "batch-1"),
            ("template/1", "pilot", "batch-1"),
            ("template-1", "pilot", "../batch"),
        ):
            with self.subTest(args=args), self.assertRaises(ValueError):
                CheckpointNFS(*args)

    def test_mount_is_pinned_to_the_assigned_subdirectory(self):
        self.assertEqual(NFS_SOURCE, f"{NFS_SERVER}:{NFS_EXPORT}")
        self.assertTrue(NFS_EXPORT.startswith("/"))
        self.assertEqual(MOUNT_DIR, "/mnt/x5-checkpoint")
        self.assertIn("rw,vers=3,tcp", MOUNT_OPTIONS)
        self.assertIn("soft,timeo=150,retrans=2", MOUNT_OPTIONS)
        self.assertIn("nolock,async,mountproto=tcp", MOUNT_OPTIONS)
        self.assertIn("rsize=1048576,wsize=1048576,retry=0", MOUNT_OPTIONS)
        self.assertEqual(CHECKPOINT_LIMIT, 32 * 1024 * 1024)
        self.assertEqual(scratch_nfs.SCRATCH_LIMIT, CHECKPOINT_LIMIT)
        self.assertEqual(scratch_nfs.SCRATCH_NAMESPACE, CHECKPOINT_NAMESPACE)
        self.assertEqual(scratch_nfs.SCRATCH_SNAPSHOT, CHECKPOINT_SNAPSHOT)
        self.assertIs(scratch_nfs.ScratchNFS, CheckpointNFS)


class StorageLifecycleTest(ScratchTestCase):
    async def test_session_is_lazy_and_each_load_closes_its_vm(self):
        store, fleet, create = self.make()
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                self.assertEqual(create.await_count, 0)
                self.assertIsNone(await stash.load())
                self.assertEqual(create.await_count, 1)
                self.assert_cleaned(fleet.instances[0])
        self.assertEqual(create.await_count, 1)
        kwargs = create.call_args.kwargs
        self.assertEqual(kwargs["template"], "template-1")
        self.assertEqual(kwargs["api_headers"], {"X-E2B-Pool": "pilot"})
        self.assertIs(kwargs["secure"], True)
        self.assertEqual(
            kwargs["network"],
            {"allow_out": [NFS_SERVER], "deny_out": ["0.0.0.0/0"]},
        )
        self.assertNotIn("envs", kwargs)
        self.assertEqual(kwargs["metadata"], {"x5.role": "scratch-storage", "x5.batch": "batch-1"})
        fleet.instances[0].set_timeout.assert_not_awaited()

    async def test_mount_uses_repo_parameters_and_verifies_the_export(self):
        store, fleet, create = self.make()
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                await stash.load()
        sandbox = fleet.instances[0]
        mounts = [command for command, _ in sandbox.calls if "mount -t nfs" in command]
        self.assertEqual(len(mounts), 1)
        command = mounts[0]
        self.assertIn("timeout -k 5 60 mount -t nfs", command)
        self.assertIn(f"-o {MOUNT_OPTIONS}", command)
        self.assertIn(NFS_SOURCE, command)
        self.assertIn("findmnt -n -o SOURCE", command)
        self.assertNotIn(NFS_SERVER + ":/exports ", command)
        self.assertTrue(all(
            kwargs["user"] == "root"
            for command, kwargs in sandbox.calls
            if command and "mount" in command
        ))
        prepare = [
            command for command, _ in sandbox.calls
            if "else echo UNMOUNTED" in command
        ]
        self.assertEqual(len(prepare), 1)
        self.assertIn(f"test ! -L {MOUNT_DIR}", prepare[0])
        isolation = [command for command, _ in sandbox.calls if "ANTHROPIC_API_KEY" in command]
        self.assertEqual(len(isolation), 1)
        self.assertIn("E2B_API_KEY", isolation[0])
        self.assertIn("CLAUDE_CODE_OAUTH_TOKEN", isolation[0])

    async def test_existing_correct_mount_is_not_remounted(self):
        store, fleet, create = self.make(mount_source=NFS_SOURCE)
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                await stash.load()
        sandbox = fleet.instances[0]
        self.assertFalse(any("mount -t nfs" in command for command, _ in sandbox.calls))
        self.assert_cleaned(sandbox)

    async def test_a_mount_from_another_export_is_refused(self):
        store, fleet, create = self.make(mount_source=f"{NFS_SERVER}:/exports")
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "WrongMount")
        self.assertFalse(caught.exception.retryable)
        sandbox = fleet.instances[0]
        self.assertFalse(any("mount -t nfs" in command for command, _ in sandbox.calls))
        self.assert_cleaned(sandbox)

    async def test_mount_failure_is_infrastructure_and_kills_the_vm(self):
        store, fleet, create = self.make(mount_exit=32)
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "MountFailed")
        self.assertTrue(caught.exception.retryable)
        self.assert_cleaned(fleet.instances[0])

    async def test_credentials_in_the_storage_vm_fail_closed(self):
        store, fleet, create = self.make(isolation_exit=9)
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "CredentialsPresent")
        self.assertFalse(caught.exception.retryable)
        sandbox = fleet.instances[0]
        self.assertFalse(any("mount -t nfs" in command for command, _ in sandbox.calls))
        self.assert_cleaned(sandbox)

    async def test_load_save_load_uses_a_fresh_vm_per_operation(self):
        store, fleet, create = self.make(
            probe_stdout=f"OK {CHECKPOINT_NAMESPACE} {CHECKPOINT_SNAPSHOT} 5",
            read_chunks=[b"hello"],
        )
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                self.assertEqual(await stash.load(), b"hello")
                self.assertEqual(create.await_count, 1)
                self.assert_cleaned(fleet.instances[0])
                await stash.save(b"payload")
                self.assertEqual(create.await_count, 2)
                self.assert_cleaned(fleet.instances[1])
                self.assertEqual(await stash.load(), b"hello")
                self.assertEqual(create.await_count, 3)
                self.assert_cleaned(fleet.instances[2])
        self.assertEqual(len(fleet.instances), 3)
        self.assertEqual(len({vm.sandbox_id for vm in fleet.instances}), 3)
        for vm in fleet.instances:
            vm.set_timeout.assert_not_awaited()
            self.assertTrue(any("mount -t nfs" in command for command, _ in vm.calls))
            self.assertEqual(
                len([command for command, _ in vm.calls if "ANTHROPIC_API_KEY" in command]),
                1,
            )

    async def test_cancellation_during_unmount_finishes_cleanup_before_raising(self):
        unmount_started = asyncio.Event()
        unmount_release = asyncio.Event()
        kill_started = asyncio.Event()
        kill_release = asyncio.Event()
        store, fleet, create = self.make(
            probe_stdout=f"OK {CHECKPOINT_NAMESPACE} {CHECKPOINT_SNAPSHOT} 5",
            read_chunks=[b"hello"],
            unmount_started=unmount_started, unmount_release=unmount_release,
            kill_started=kill_started, kill_release=kill_release,
        )
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                task = asyncio.create_task(stash.load())
                await asyncio.wait_for(unmount_started.wait(), 5)
                sandbox = fleet.instances[0]
                task.cancel()
                unmount_release.set()
                await asyncio.wait_for(kill_started.wait(), 5)
                self.assertFalse(task.done(), "cleanup was abandoned on cancellation")
                self.assertEqual(sandbox.events, ["unmount", "kill"])
                kill_release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)
                sandbox.kill.assert_awaited_once()
                self.assert_cleaned(sandbox)
        self.assertEqual(create.await_count, 1)

    async def test_failed_load_does_not_leave_the_vm_running(self):
        store, fleet, create = self.make(probe_stdout="INVALID")
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure):
                    await stash.load()
        self.assert_cleaned(fleet.instances[0])

    async def test_invalid_run_id_fails_before_creating_a_vm(self):
        store, fleet, create = self.make()
        with patch.dict("sys.modules", e2b_modules(create)):
            with self.assertRaises(ValueError):
                async with store.session("not-a-uuid"):
                    pass
        self.assertEqual(create.await_count, 0)
        self.assertEqual(fleet.instances, [])


class SaveLoadTest(ScratchTestCase):
    async def test_load_missing_snapshot_is_normal(self):
        store, fleet, create = self.make()
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                self.assertIsNone(await stash.load())
        sandbox = fleet.instances[0]
        self.assertEqual(sandbox.files_reads, [])
        self.assert_cleaned(sandbox)

    async def test_load_streams_the_exact_snapshot(self):
        store, fleet, create = self.make(
            probe_stdout=f"OK {CHECKPOINT_NAMESPACE} {CHECKPOINT_SNAPSHOT} 5",
            read_chunks=[b"he", b"llo"],
        )
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                self.assertEqual(await stash.load(), b"hello")
        sandbox = fleet.instances[0]
        path, kwargs = sandbox.files_reads[0]
        self.assertEqual(
            path,
            f"{MOUNT_DIR}/{CHECKPOINT_NAMESPACE}/batch-1/{'a' * 32}/{CHECKPOINT_SNAPSHOT}",
        )
        self.assertEqual(kwargs["format"], "stream")
        self.assertEqual(kwargs["user"], "root")
        self.assert_cleaned(sandbox)

    async def test_load_falls_back_to_the_legacy_scratch_namespace(self):
        store, fleet, create = self.make(
            probe_stdout=f"OK {LEGACY_SCRATCH_NAMESPACE} {LEGACY_SCRATCH_SNAPSHOT} 5",
            read_chunks=[b"hello"],
        )
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                self.assertEqual(await stash.load(), b"hello")
        path, _ = fleet.instances[0].files_reads[0]
        self.assertEqual(
            path,
            f"{MOUNT_DIR}/{LEGACY_SCRATCH_NAMESPACE}/batch-1/{'a' * 32}/{LEGACY_SCRATCH_SNAPSHOT}",
        )
        self.assert_cleaned(fleet.instances[0])

    async def test_load_rejects_an_unexpected_probe_path(self):
        store, fleet, create = self.make(probe_stdout="OK x5-other checkpoint.tar 5")
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "ProbeProtocol")
        self.assertFalse(caught.exception.retryable)
        self.assertEqual(fleet.instances[0].files_reads, [])
        self.assert_cleaned(fleet.instances[0])

    async def test_load_caps_the_download_before_reading(self):
        store, fleet, create = self.make(probe_stdout=f"LIMIT {CHECKPOINT_LIMIT + 1}")
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "SnapshotTooLarge")
        self.assertFalse(caught.exception.retryable)
        sandbox = fleet.instances[0]
        self.assertEqual(sandbox.files_reads, [])
        self.assert_cleaned(sandbox)

    async def test_load_caps_the_stream_even_if_the_probe_was_stale(self):
        store, fleet, create = self.make(
            probe_stdout=f"OK {CHECKPOINT_NAMESPACE} {CHECKPOINT_SNAPSHOT} 5",
            read_chunks=[b"12345", b"6"],
        )
        with patch.object(scratch_nfs, "CHECKPOINT_LIMIT", 5):
            with patch.dict("sys.modules", e2b_modules(create)):
                async with store.session("a" * 32) as stash:
                    with self.assertRaises(InfrastructureFailure) as caught:
                        await stash.load()
        self.assertEqual(caught.exception.cause_type, "SnapshotTooLarge")
        self.assert_cleaned(fleet.instances[0])

    async def test_load_rejects_a_length_mismatch(self):
        store, fleet, create = self.make(
            probe_stdout=f"OK {CHECKPOINT_NAMESPACE} {CHECKPOINT_SNAPSHOT} 5",
            read_chunks=[b"four"],
        )
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "SnapshotCorrupt")
        self.assert_cleaned(fleet.instances[0])

    async def test_load_rejects_a_symlink_snapshot(self):
        store, fleet, create = self.make(probe_stdout="INVALID")
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "SnapshotInvalid")
        self.assert_cleaned(fleet.instances[0])

    async def test_save_uploads_without_unpacking_and_cleans_its_temp(self):
        store, fleet, create = self.make()
        payload = bytearray(b"payload")
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                await stash.save(payload)
        sandbox = fleet.instances[0]
        path, data, user = sandbox.files_writes[0]
        self.assertRegex(path, r"^/tmp/x5-checkpoint\.[A-Za-z0-9]{8}/checkpoint\.tar$")
        self.assertEqual(data, b"payload")
        self.assertIs(type(data), bytes)
        self.assertEqual(user, "root")
        commit = [command for command, _ in sandbox.calls if "# x5-checkpoint-commit" in command][0]
        self.assertIn(CHECKPOINT_NAMESPACE, commit)
        self.assertIn(CHECKPOINT_SNAPSHOT, commit)
        self.assertIn(str(len(payload)), commit)
        self.assertIn(hashlib.sha256(payload).hexdigest(), commit)
        self.assertIn(".checkpoint.tar.", commit)
        self.assertIn(".tmp", commit)
        self.assertNotIn(" -x", commit)
        self.assertNotIn("tar -", commit)
        cleanups = [
            command for command, _ in sandbox.calls
            if "rm -rf -- /tmp/x5-checkpoint." in command
        ]
        self.assertEqual(len(cleanups), 1)
        self.assert_cleaned(sandbox)

    async def test_saves_use_distinct_local_and_nfs_staging_paths(self):
        store, fleet, create = self.make()
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                await stash.save(b"one")
                await stash.save(b"two")
        self.assertEqual(create.await_count, 2)
        self.assertEqual(len(fleet.instances), 2)
        self.assertEqual(len({vm.sandbox_id for vm in fleet.instances}), 2)
        writes = [write for vm in fleet.instances for write in vm.files_writes]
        self.assertEqual([data for _, data, _ in writes], [b"one", b"two"])
        self.assertEqual(len({path.rsplit("/", 1)[0] for path, _, _ in writes}), 2)
        staging = []
        for vm in fleet.instances:
            commits = [command for command, _ in vm.calls if "# x5-checkpoint-commit" in command]
            self.assertEqual(len(commits), 1)
            names = re.findall(r"\.checkpoint\.tar\.[0-9a-f]{32}\.tmp", commits[0])
            self.assertEqual(len(names), 1)
            staging.append(names[0])
            self.assert_cleaned(vm)
        self.assertEqual(len(set(staging)), 2)

    async def test_save_rejects_bad_types_before_opening_a_vm(self):
        store, fleet, create = self.make()
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                for value in ("text", memoryview(b"x"), None, 7):
                    with self.subTest(value=type(value).__name__):
                        with self.assertRaises(TypeError):
                            await stash.save(value)
                with self.assertRaises(ValueError):
                    await stash.save(b"")
        self.assertEqual(create.await_count, 0)
        self.assertEqual(fleet.instances, [])

    async def test_save_rejects_a_snapshot_over_the_limit_before_opening_a_vm(self):
        store, fleet, create = self.make()
        with patch.object(scratch_nfs, "CHECKPOINT_LIMIT", 4):
            with patch.dict("sys.modules", e2b_modules(create)):
                async with store.session("a" * 32) as stash:
                    with self.assertRaises(ValueError):
                        await stash.save(b"12345")
        self.assertEqual(create.await_count, 0)
        self.assertEqual(fleet.instances, [])

    async def test_save_failure_is_not_retried_and_is_reported(self):
        store, fleet, create = self.make(commit_exit=3)
        with patch.dict("sys.modules", e2b_modules(create)):
            async with store.session("a" * 32) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.save(b"payload")
        self.assertEqual(caught.exception.cause_type, "SnapshotRejected")
        self.assertFalse(caught.exception.retryable)
        self.assert_cleaned(fleet.instances[0])


class CleanApiTest(ScratchTestCase):
    async def test_clean_is_dry_run_by_default(self):
        report = {
            "batch": "batch-1", "apply": False,
            "namespaces": [
                {"namespace": CHECKPOINT_NAMESPACE, "files": [], "directories": [],
                 "skipped": [], "leftover": []},
                {"namespace": LEGACY_SCRATCH_NAMESPACE, "files": [], "directories": [],
                 "skipped": [], "leftover": []},
            ],
            "files": [{"namespace": CHECKPOINT_NAMESPACE, "run": "a" * 32,
                       "name": CHECKPOINT_SNAPSHOT, "reason": "snapshot"}],
            "directories": [{"namespace": CHECKPOINT_NAMESPACE, "run": "a" * 32}],
            "skipped": [], "leftover": [],
        }
        store, fleet, create = self.make(clean_stdout=json.dumps(report))
        with patch.dict("sys.modules", e2b_modules(create)):
            self.assertEqual(await store.clean(), report)
        sandbox = fleet.instances[0]
        command = [command for command, _ in sandbox.calls if "# x5-checkpoint-clean" in command][0]
        self.assertIn(f"python3 - {MOUNT_DIR} batch-1 0 <<'PY'", command)
        self.assert_cleaned(sandbox)

    async def test_clean_apply_uses_the_same_pinned_batch(self):
        report = {
            "batch": "batch-1", "apply": True,
            "namespaces": [
                {"namespace": CHECKPOINT_NAMESPACE, "files": [], "directories": [],
                 "skipped": [], "leftover": []},
                {"namespace": LEGACY_SCRATCH_NAMESPACE, "files": [], "directories": [],
                 "skipped": [], "leftover": []},
            ],
            "files": [], "directories": [], "skipped": [], "leftover": [],
        }
        store, fleet, create = self.make(clean_stdout=json.dumps(report))
        with patch.dict("sys.modules", e2b_modules(create)):
            self.assertEqual(await store.clean(apply=True), report)
        sandbox = fleet.instances[0]
        command = [command for command, _ in sandbox.calls if "# x5-checkpoint-clean" in command][0]
        self.assertIn(f"python3 - {MOUNT_DIR} batch-1 1 <<'PY'", command)
        self.assertNotIn(NFS_EXPORT, command.split("<<'PY'")[0])
        self.assert_cleaned(sandbox)

    async def test_clean_rejects_a_report_for_another_batch(self):
        store, fleet, create = self.make(clean_stdout=json.dumps({
            "batch": "other", "apply": False,
            "namespaces": [
                {"namespace": CHECKPOINT_NAMESPACE, "files": [], "directories": [],
                 "skipped": [], "leftover": []},
                {"namespace": LEGACY_SCRATCH_NAMESPACE, "files": [], "directories": [],
                 "skipped": [], "leftover": []},
            ],
            "files": [], "directories": [], "skipped": [], "leftover": [],
        }))
        with patch.dict("sys.modules", e2b_modules(create)):
            with self.assertRaises(InfrastructureFailure) as caught:
                await store.clean()
        self.assertEqual(caught.exception.cause_type, "CleanProtocol")
        self.assert_cleaned(fleet.instances[0])

    async def test_clean_rejects_malformed_reports(self):
        store, fleet, create = self.make()
        for stdout in ("not-json", "[]", "{}"):
            with self.subTest(stdout=stdout):
                fleet.clean_stdout = stdout
                with patch.dict("sys.modules", e2b_modules(create)):
                    with self.assertRaises(InfrastructureFailure):
                        await store.clean()
        self.assertEqual(create.await_count, 3)
        for sandbox in fleet.instances:
            self.assert_cleaned(sandbox)

    async def test_clean_apply_must_be_a_real_bool(self):
        store, fleet, create = self.make()
        with patch.dict("sys.modules", e2b_modules(create)):
            for value in (1, 0, "yes", None):
                with self.subTest(value=value), self.assertRaises(TypeError):
                    await store.clean(apply=value)
        self.assertEqual(create.await_count, 0)
        self.assertEqual(fleet.instances, [])


class MountedScratchNFSTest(unittest.IsolatedAsyncioTestCase):
    """Local regressions for the controller-mounted NFS backend.

    These tests never create an E2B VM and never read credentials; the same
    probe/commit/clean programs run as local subprocesses against a temporary
    directory that stands in for the already-mounted NFS root.
    """

    def setUp(self):
        self.temp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.root = self.temp / "mount"
        self.root.mkdir()

    def store(self, batch="batch-1"):
        return MountedScratchNFS(self.root, batch)

    def target(self, run_id, namespace=CHECKPOINT_NAMESPACE,
               snapshot=CHECKPOINT_SNAPSHOT):
        return (
            self.root / CONTROLLER_SCRATCH_NAMESPACE / namespace
            / "batch-1" / run_id / snapshot
        )

    def test_constructor_creates_a_private_controller_owned_parent(self):
        store = MountedScratchNFS(self.root, "batch-1")
        self.assertEqual((store.root, store.batch), (self.root, "batch-1"))
        self.assertEqual(
            store.directory, self.root / CONTROLLER_SCRATCH_NAMESPACE,
        )
        self.assertEqual(stat_mode(store.directory), 0o700)
        self.assertEqual(store.directory.stat().st_uid, os.geteuid())

    def test_constructor_requires_a_real_absolute_root_and_batch(self):
        link = self.temp / "link"
        link.symlink_to(self.root, target_is_directory=True)
        file = self.temp / "file"
        file.write_text("not a mount")
        for value in (link, file, Path("relative"), self.temp / "missing"):
            with self.subTest(value=str(value)), self.assertRaises(ValueError):
                MountedScratchNFS(value, "batch-1")
        with self.assertRaises(ValueError):
            MountedScratchNFS(self.root, "../batch")
        self.assertFalse((self.root / CONTROLLER_SCRATCH_NAMESPACE).exists())

    def test_constructor_refuses_an_existing_non_private_parent(self):
        directory = self.root / CONTROLLER_SCRATCH_NAMESPACE
        directory.mkdir()
        os.chmod(directory, 0o755)
        with self.assertRaises(ValueError):
            MountedScratchNFS(self.root, "batch-1")
        self.assertEqual(stat_mode(directory), 0o755)

    def test_constructor_refuses_a_symlinked_controller_parent(self):
        outside = self.temp / "outside"
        outside.mkdir()
        (self.root / CONTROLLER_SCRATCH_NAMESPACE).symlink_to(
            outside, target_is_directory=True,
        )
        with self.assertRaises(ValueError):
            MountedScratchNFS(self.root, "batch-1")
        self.assertEqual(list(outside.iterdir()), [])

    async def test_session_rejects_an_invalid_checkpoint_id_before_any_io(self):
        store = self.store()
        with self.assertRaises(ValueError):
            async with store.session("not-a-checkpoint"):
                self.fail("an invalid checkpoint id must not open a session")
        self.assertEqual(list(store.directory.iterdir()), [])

    async def test_save_and_load_round_trip_through_the_canonical_path(self):
        store = self.store()
        run_id = "a" * 32
        async with store.session(run_id) as stash:
            self.assertIsNone(await stash.load())
            await stash.save(b"first")
            self.assertEqual(await stash.load(), b"first")
            await stash.save(bytearray(b"second"))
            self.assertEqual(await stash.load(), b"second")
        target = self.target(run_id)
        self.assertEqual(target.read_bytes(), b"second")
        self.assertEqual(stat_mode(target), 0o600)
        self.assertEqual(stat_mode(target.parent), 0o700)
        self.assertEqual(
            sorted(path.name for path in target.parent.iterdir()),
            [CHECKPOINT_SNAPSHOT],
        )

    async def test_load_falls_back_to_legacy_only_until_a_canonical_snapshot_exists(self):
        store = self.store()
        run_id = "b" * 32
        legacy = self.target(
            run_id, LEGACY_SCRATCH_NAMESPACE, LEGACY_SCRATCH_SNAPSHOT,
        )
        legacy.parent.mkdir(parents=True)
        legacy.write_bytes(b"legacy")
        async with store.session(run_id) as stash:
            self.assertEqual(await stash.load(), b"legacy")
            await stash.save(b"canonical")
            self.assertEqual(await stash.load(), b"canonical")
        self.assertEqual(legacy.read_bytes(), b"legacy")
        self.assertEqual(self.target(run_id).read_bytes(), b"canonical")

    async def test_load_refuses_a_symlinked_snapshot_without_falling_back(self):
        store = self.store()
        run_id = "c" * 32
        legacy = self.target(
            run_id, LEGACY_SCRATCH_NAMESPACE, LEGACY_SCRATCH_SNAPSHOT,
        )
        legacy.parent.mkdir(parents=True)
        legacy.write_bytes(b"legacy")
        outside = self.temp / "outside"
        outside.write_bytes(b"secret")
        target = self.target(run_id)
        target.parent.mkdir(parents=True)
        target.symlink_to(outside)
        with self.assertRaises(InfrastructureFailure) as caught:
            async with store.session(run_id) as stash:
                await stash.load()
        self.assertEqual(caught.exception.cause_type, "SnapshotInvalid")
        self.assertFalse(caught.exception.retryable)
        self.assertEqual(caught.exception.component, "nfs")
        self.assertEqual(outside.read_bytes(), b"secret")

    async def test_load_does_not_probe_root_level_storage_vm_namespaces(self):
        run_id = "4" * 32
        old = self.root / CHECKPOINT_NAMESPACE / "batch-1" / run_id
        old.mkdir(parents=True)
        (old / CHECKPOINT_SNAPSHOT).write_bytes(b"root-owned old")
        old_legacy = self.root / LEGACY_SCRATCH_NAMESPACE / "batch-1" / run_id
        old_legacy.mkdir(parents=True)
        (old_legacy / LEGACY_SCRATCH_SNAPSHOT).write_bytes(b"root-owned legacy")
        store = self.store()
        async with store.session(run_id) as stash:
            self.assertIsNone(await stash.load())
        self.assertEqual((old / CHECKPOINT_SNAPSHOT).read_bytes(), b"root-owned old")
        self.assertEqual(
            (old_legacy / LEGACY_SCRATCH_SNAPSHOT).read_bytes(),
            b"root-owned legacy",
        )

    async def test_load_refuses_a_symlinked_batch_directory(self):
        store = self.store()
        run_id = "d" * 32
        namespace = store.directory / CHECKPOINT_NAMESPACE
        namespace.mkdir()
        outside = self.temp / "outside-batch"
        (outside / run_id).mkdir(parents=True)
        (outside / run_id / CHECKPOINT_SNAPSHOT).write_bytes(b"secret")
        (namespace / "batch-1").symlink_to(outside, target_is_directory=True)
        with self.assertRaises(InfrastructureFailure) as caught:
            async with store.session(run_id) as stash:
                await stash.load()
        self.assertEqual(caught.exception.cause_type, "SnapshotInvalid")
        self.assertEqual(
            (outside / run_id / CHECKPOINT_SNAPSHOT).read_bytes(), b"secret",
        )

    async def test_load_rejects_a_snapshot_over_the_checkpoint_limit(self):
        store = self.store()
        run_id = "e" * 32
        target = self.target(run_id)
        target.parent.mkdir(parents=True)
        target.write_bytes(b"12345")
        with patch.object(scratch_nfs, "CHECKPOINT_LIMIT", 4):
            with self.assertRaises(InfrastructureFailure) as caught:
                async with store.session(run_id) as stash:
                    await stash.load()
        self.assertEqual(caught.exception.cause_type, "SnapshotTooLarge")
        self.assertFalse(caught.exception.retryable)

    async def test_save_rejects_invalid_payloads_before_touching_storage(self):
        store = self.store()
        run_id = "f" * 32
        async with store.session(run_id) as stash:
            for value in ("text", memoryview(b"x"), None, 7):
                with self.subTest(value=type(value).__name__), self.assertRaises(TypeError):
                    await stash.save(value)
            with self.assertRaises(ValueError):
                await stash.save(b"")
        self.assertEqual(list(store.directory.iterdir()), [])
        with patch.object(scratch_nfs, "CHECKPOINT_LIMIT", 4):
            async with store.session(run_id) as stash:
                with self.assertRaises(ValueError):
                    await stash.save(b"12345")
        self.assertEqual(list(store.directory.iterdir()), [])

    async def test_commit_rejection_keeps_the_last_good_snapshot(self):
        store = self.store()
        run_id = "1" * 32
        async with store.session(run_id) as stash:
            await stash.save(b"last good")
            with patch.object(scratch_nfs, "_COMMIT", "import sys; sys.exit(3)"):
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.save(b"new")
            self.assertEqual(caught.exception.cause_type, "SnapshotRejected")
            self.assertFalse(caught.exception.retryable)
            self.assertEqual(caught.exception.component, "nfs")
            self.assertEqual(await stash.load(), b"last good")
        self.assertEqual(self.target(run_id).read_bytes(), b"last good")

    async def test_a_hung_commit_is_killed_at_the_operation_deadline(self):
        store = self.store()
        run_id = "2" * 32
        with patch.object(scratch_nfs, "_COMMIT", "import time; time.sleep(30)"), \
                patch.object(scratch_nfs, "COMMAND_TIMEOUT", 0.1):
            async with store.session(run_id) as stash:
                with self.assertRaises(InfrastructureFailure) as caught:
                    await stash.save(b"payload")
        self.assertEqual(caught.exception.cause_type, "ProgramTimeout")
        self.assertTrue(caught.exception.retryable)
        self.assertEqual(caught.exception.component, "nfs")
        self.assertFalse((store.directory / CHECKPOINT_NAMESPACE).exists())

    async def test_clean_is_scoped_to_the_controller_parent(self):
        store = self.store()
        run_id = "3" * 32
        async with store.session(run_id) as stash:
            await stash.save(b"clean me")
        old = self.root / CHECKPOINT_NAMESPACE / "batch-1" / run_id
        old.mkdir(parents=True)
        (old / CHECKPOINT_SNAPSHOT).write_bytes(b"root-owned old")
        old_legacy = self.root / LEGACY_SCRATCH_NAMESPACE / "batch-1" / run_id
        old_legacy.mkdir(parents=True)
        (old_legacy / LEGACY_SCRATCH_SNAPSHOT).write_bytes(b"root-owned legacy")
        unknown = store.directory / "unknown"
        unknown.mkdir()
        (unknown / "keep").write_text("keep")
        with self.assertRaises(TypeError):
            await store.clean(apply=1)
        dry = await store.clean()
        self.assertFalse(dry["apply"])
        self.assertIn(
            {"namespace": CHECKPOINT_NAMESPACE, "run": run_id,
             "name": CHECKPOINT_SNAPSHOT, "reason": "snapshot"},
            dry["files"],
        )
        self.assertTrue(self.target(run_id).exists())
        applied = await store.clean(apply=True)
        self.assertTrue(applied["apply"])
        self.assertFalse(self.target(run_id).exists())
        self.assertFalse(
            (store.directory / CHECKPOINT_NAMESPACE / "batch-1" / run_id).exists(),
        )
        self.assertEqual((old / CHECKPOINT_SNAPSHOT).read_bytes(), b"root-owned old")
        self.assertEqual(
            (old_legacy / LEGACY_SCRATCH_SNAPSHOT).read_bytes(),
            b"root-owned legacy",
        )
        self.assertTrue((unknown / "keep").exists())
        async with store.session(run_id) as stash:
            self.assertIsNone(await stash.load())


class RemoteProgramTest(unittest.TestCase):
    def run_program(self, program, *args):
        return subprocess.run(
            [sys.executable, "-c", program, *map(str, args)],
            capture_output=True, text=True, check=False,
        )

    @staticmethod
    def digest(data):
        return hashlib.sha256(data).hexdigest()

    def commit(self, root, source, data, *, batch="batch-1", run="a" * 32,
               digest=None, staging=None, size=None):
        staging = staging or f".checkpoint.tar.{'b' * 32}.tmp"
        return self.run_program(
            scratch_nfs._COMMIT, source, root, batch, run,
            len(data) if size is None else size,
            self.digest(data) if digest is None else digest,
            staging,
        )

    def test_commit_replaces_the_snapshot_atomically_and_privately(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            root.mkdir()
            source = Path(td) / "source"
            source.write_bytes(b"new snapshot")
            old_dir = root / "x5-checkpoint-v1/batch-1" / ("a" * 32)
            old_dir.mkdir(parents=True)
            (old_dir / CHECKPOINT_SNAPSHOT).write_bytes(b"old")
            result = self.commit(root, source, b"new snapshot")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("OK", result.stdout)
            target = old_dir / CHECKPOINT_SNAPSHOT
            self.assertEqual(target.read_bytes(), b"new snapshot")
            self.assertEqual(stat_mode(target), 0o600)
            self.assertEqual(stat_mode(old_dir), 0o700)
            self.assertEqual(
                sorted(path.name for path in old_dir.iterdir()), [CHECKPOINT_SNAPSHOT],
            )
            probe = self.run_program(
                scratch_nfs._PROBE, root, "batch-1", "a" * 32, CHECKPOINT_LIMIT,
            )
            self.assertEqual(probe.stdout.split(),
                             ["OK", CHECKPOINT_NAMESPACE, CHECKPOINT_SNAPSHOT, "12"])

    def test_commit_failure_keeps_the_last_good_snapshot(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            target_dir = root / "x5-checkpoint-v1/batch-1" / ("a" * 32)
            target_dir.mkdir(parents=True)
            target = target_dir / CHECKPOINT_SNAPSHOT
            target.write_bytes(b"last good")
            source = Path(td) / "source"
            source.write_bytes(b"new")
            result = self.commit(root, source, b"new", digest="0" * 64)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(target.read_bytes(), b"last good")
            self.assertEqual(
                sorted(path.name for path in target_dir.iterdir()), [CHECKPOINT_SNAPSHOT],
            )

    def test_commit_size_mismatch_keeps_the_last_good_snapshot(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            target_dir = root / "x5-checkpoint-v1/batch-1" / ("a" * 32)
            target_dir.mkdir(parents=True)
            target = target_dir / CHECKPOINT_SNAPSHOT
            target.write_bytes(b"last good")
            source = Path(td) / "source"
            source.write_bytes(b"new")
            result = self.commit(root, source, b"new", size=99)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(target.read_bytes(), b"last good")

    def test_commit_does_not_follow_a_target_symlink(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            target_dir = root / "x5-checkpoint-v1/batch-1" / ("a" * 32)
            target_dir.mkdir(parents=True)
            outside = Path(td) / "outside"
            outside.write_bytes(b"keep me")
            target = target_dir / CHECKPOINT_SNAPSHOT
            target.symlink_to(outside)
            source = Path(td) / "source"
            source.write_bytes(b"new")
            result = self.commit(root, source, b"new")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(outside.read_bytes(), b"keep me")
            self.assertFalse(target.is_symlink())
            self.assertEqual(target.read_bytes(), b"new")

    def test_commit_refuses_a_symlinked_batch_directory(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            (root / "x5-checkpoint-v1").mkdir(parents=True)
            outside = Path(td) / "outside"
            outside.mkdir()
            (root / "x5-checkpoint-v1/batch-1").symlink_to(outside)
            source = Path(td) / "source"
            source.write_bytes(b"new")
            result = self.commit(root, source, b"new")
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(list(outside.iterdir()), [])

    def test_commit_refuses_a_symlinked_source(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            root.mkdir()
            real = Path(td) / "real"
            real.write_bytes(b"new")
            source = Path(td) / "source"
            source.symlink_to(real)
            result = self.commit(root, source, b"new")
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse((root / "x5-checkpoint-v1").exists())

    def test_probe_reports_missing_invalid_limit_and_ok_without_following_links(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            root.mkdir()
            run_id = "a" * 32
            args = (root, "batch-1", run_id)
            self.assertEqual(self.run_program(scratch_nfs._PROBE, *args, 10).stdout.split(),
                             ["MISSING"])
            target_dir = root / "x5-checkpoint-v1/batch-1" / run_id
            target_dir.mkdir(parents=True)
            target = target_dir / CHECKPOINT_SNAPSHOT
            target.write_bytes(b"hello")
            self.assertEqual(self.run_program(scratch_nfs._PROBE, *args, 10).stdout.split(),
                             ["OK", CHECKPOINT_NAMESPACE, CHECKPOINT_SNAPSHOT, "5"])
            self.assertEqual(self.run_program(scratch_nfs._PROBE, *args, 4).stdout.split(),
                             ["LIMIT", "5"])
            target.write_bytes(b"")
            self.assertEqual(self.run_program(scratch_nfs._PROBE, *args, 10).stdout.split(),
                             ["INVALID"])
            target.unlink()
            outside = Path(td) / "outside"
            outside.write_bytes(b"secret")
            target.symlink_to(outside)
            self.assertEqual(self.run_program(scratch_nfs._PROBE, *args, 10).stdout.split(),
                             ["INVALID"])

    def test_probe_refuses_a_symlinked_batch_directory(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            (root / "x5-checkpoint-v1").mkdir(parents=True)
            outside = Path(td) / "outside"
            outside.mkdir()
            (root / "x5-checkpoint-v1/batch-1").symlink_to(outside)
            result = self.run_program(
                scratch_nfs._PROBE, root, "batch-1", "a" * 32, 10,
            )
            self.assertEqual(result.stdout.split(), ["INVALID"])

    def test_probe_falls_back_to_the_legacy_namespace(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "mount"
            root.mkdir()
            run_id = "a" * 32
            args = (root, "batch-1", run_id, 10)
            legacy = root / LEGACY_SCRATCH_NAMESPACE / "batch-1" / run_id
            legacy.mkdir(parents=True)
            (legacy / LEGACY_SCRATCH_SNAPSHOT).write_bytes(b"hello")
            self.assertEqual(
                self.run_program(scratch_nfs._PROBE, *args).stdout.split(),
                ["OK", LEGACY_SCRATCH_NAMESPACE, LEGACY_SCRATCH_SNAPSHOT, "5"],
            )

            current = root / CHECKPOINT_NAMESPACE / "batch-1" / run_id
            current.mkdir(parents=True)
            (current / CHECKPOINT_SNAPSHOT).write_bytes(b"newer")
            self.assertEqual(
                self.run_program(scratch_nfs._PROBE, *args).stdout.split(),
                ["OK", CHECKPOINT_NAMESPACE, CHECKPOINT_SNAPSHOT, "5"],
            )

            # A present but unsafe newer path fails closed; it never falls
            # back to older bytes.
            outside = Path(td) / "outside"
            outside.write_bytes(b"secret")
            (current / CHECKPOINT_SNAPSHOT).unlink()
            (current / CHECKPOINT_SNAPSHOT).symlink_to(outside)
            self.assertEqual(
                self.run_program(scratch_nfs._PROBE, *args).stdout.split(),
                ["INVALID"],
            )

    def test_clean_dry_run_lists_both_namespaces(self):
        with tempfile.TemporaryDirectory() as td:
            root, outside = self.clean_fixture(td)
            result = self.run_program(scratch_nfs._CLEAN, root, "batch-1", "0")
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads(result.stdout)
            self.assertFalse(report["apply"])
            self.assertEqual(
                {item["namespace"] for item in report["namespaces"]},
                {CHECKPOINT_NAMESPACE, LEGACY_SCRATCH_NAMESPACE},
            )
            current = root / CHECKPOINT_NAMESPACE
            legacy = root / LEGACY_SCRATCH_NAMESPACE
            self.assertTrue((current / "batch-1" / ("1" * 32) / CHECKPOINT_SNAPSHOT).exists())
            self.assertTrue((current / "batch-2" / ("6" * 32) / CHECKPOINT_SNAPSHOT).exists())
            self.assertTrue((legacy / "batch-1" / ("a" * 32) / LEGACY_SCRATCH_SNAPSHOT).exists())
            self.assertTrue((legacy / "batch-2" / ("f" * 32) / LEGACY_SCRATCH_SNAPSHOT).exists())
            self.assertEqual(outside.read_bytes(), b"outside")
            self.assertIn(
                {"namespace": CHECKPOINT_NAMESPACE, "run": "1" * 32,
                 "name": CHECKPOINT_SNAPSHOT, "reason": "snapshot"},
                report["files"],
            )
            self.assertIn(
                {"namespace": LEGACY_SCRATCH_NAMESPACE, "run": "a" * 32,
                 "name": LEGACY_SCRATCH_SNAPSHOT, "reason": "snapshot"},
                report["files"],
            )
            self.assertIn(
                {"namespace": CHECKPOINT_NAMESPACE, "run": "5" * 32,
                 "name": f".checkpoint.tar.{'d' * 32}.tmp", "reason": "staging"},
                report["files"],
            )
            self.assertIn(
                {"namespace": LEGACY_SCRATCH_NAMESPACE, "run": "e" * 32,
                 "name": f".scratch.tar.{'d' * 32}.tmp", "reason": "staging"},
                report["files"],
            )
            directories = {(item["namespace"], item["run"]) for item in report["directories"]}
            self.assertIn((CHECKPOINT_NAMESPACE, "1" * 32), directories)
            self.assertIn((CHECKPOINT_NAMESPACE, "5" * 32), directories)
            self.assertIn((LEGACY_SCRATCH_NAMESPACE, "a" * 32), directories)
            self.assertIn((LEGACY_SCRATCH_NAMESPACE, "e" * 32), directories)
            self.assertNotIn((CHECKPOINT_NAMESPACE, "6" * 32), directories)
            self.assertNotIn((LEGACY_SCRATCH_NAMESPACE, "f" * 32), directories)

    def test_clean_apply_is_scoped_to_both_namespaces_and_idempotent(self):
        with tempfile.TemporaryDirectory() as td:
            root, outside = self.clean_fixture(td)
            result = self.run_program(scratch_nfs._CLEAN, root, "batch-1", "1")
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads(result.stdout)
            self.assertTrue(report["apply"])
            current = root / CHECKPOINT_NAMESPACE
            legacy = root / LEGACY_SCRATCH_NAMESPACE
            for namespace in (current, legacy):
                self.assertTrue((namespace / "batch-1").is_dir())
                self.assertTrue((namespace / "batch-2").is_dir())
                self.assertTrue((namespace / "batch-1" / "not-a-run").exists())
            self.assertTrue((current / "batch-1" / ("2" * 32) / "unknown").exists())
            self.assertTrue((legacy / "batch-1" / ("b" * 32) / "unknown").exists())
            self.assertTrue((current / "batch-1" / ("3" * 32) / CHECKPOINT_SNAPSHOT).is_symlink())
            self.assertTrue(
                (legacy / "batch-1" / ("c" * 32) / LEGACY_SCRATCH_SNAPSHOT).is_symlink()
            )
            self.assertFalse((current / "batch-1" / ("1" * 32)).exists())
            self.assertFalse((current / "batch-1" / ("5" * 32)).exists())
            self.assertFalse((legacy / "batch-1" / ("a" * 32)).exists())
            self.assertFalse((legacy / "batch-1" / ("e" * 32)).exists())
            self.assertTrue((current / "batch-2" / ("6" * 32) / CHECKPOINT_SNAPSHOT).exists())
            self.assertTrue((legacy / "batch-2" / ("f" * 32) / LEGACY_SCRATCH_SNAPSHOT).exists())
            self.assertTrue((root / "sentinel").exists())
            self.assertEqual(outside.read_bytes(), b"outside")
            leftovers = {
                (item["namespace"], item["run"]): item["names"]
                for item in report["leftover"]
            }
            self.assertEqual(leftovers[(CHECKPOINT_NAMESPACE, "2" * 32)], ["unknown"])
            self.assertEqual(leftovers[(LEGACY_SCRATCH_NAMESPACE, "b" * 32)], ["unknown"])
            skipped = {
                (item["namespace"], item["run"], item["name"]): item["reason"]
                for item in report["skipped"] if "run" in item
            }
            self.assertEqual(
                skipped[(CHECKPOINT_NAMESPACE, "3" * 32, CHECKPOINT_SNAPSHOT)], "unsafe-file",
            )
            self.assertEqual(
                skipped[(LEGACY_SCRATCH_NAMESPACE, "c" * 32, LEGACY_SCRATCH_SNAPSHOT)],
                "unsafe-file",
            )

            again = self.run_program(scratch_nfs._CLEAN, root, "batch-1", "1")
            self.assertEqual(again.returncode, 0, again.stderr)
            second = json.loads(again.stdout)
            self.assertEqual(second["files"], [])
            self.assertEqual(second["directories"], [])
            self.assertTrue((current / "batch-1" / ("2" * 32) / "unknown").exists())
            self.assertTrue((legacy / "batch-1" / ("b" * 32) / "unknown").exists())
            self.assertEqual(outside.read_bytes(), b"outside")

    def test_clean_refuses_symlinked_namespace_or_batch(self):
        for namespace_name, level in (
            (CHECKPOINT_NAMESPACE, "namespace"),
            (CHECKPOINT_NAMESPACE, "batch"),
            (LEGACY_SCRATCH_NAMESPACE, "namespace"),
            (LEGACY_SCRATCH_NAMESPACE, "batch"),
        ):
            with self.subTest(namespace=namespace_name, level=level), tempfile.TemporaryDirectory() as td:
                root = Path(td) / "mount"
                namespace = root / namespace_name
                outside = Path(td) / "outside"
                outside.mkdir()
                if level == "namespace":
                    root.mkdir()
                    namespace.symlink_to(outside)
                else:
                    namespace.mkdir(parents=True)
                    (namespace / "batch-1").symlink_to(outside)
                result = self.run_program(scratch_nfs._CLEAN, root, "batch-1", "1")
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(list(outside.iterdir()), [])

    @staticmethod
    def clean_fixture(td):
        root = Path(td) / "mount"
        current = root / CHECKPOINT_NAMESPACE
        legacy = root / LEGACY_SCRATCH_NAMESPACE
        root.mkdir()
        (root / "sentinel").write_text("keep")
        outside = Path(td) / "outside"
        outside.write_bytes(b"outside")

        # New checkpoint namespace.
        (current / "batch-1" / ("1" * 32)).mkdir(parents=True)
        (current / "batch-1" / ("1" * 32) / CHECKPOINT_SNAPSHOT).write_bytes(b"new")
        (current / "batch-1" / ("2" * 32)).mkdir()
        (current / "batch-1" / ("2" * 32) / CHECKPOINT_SNAPSHOT).write_bytes(b"keep")
        (current / "batch-1" / ("2" * 32) / "unknown").write_text("keep")
        (current / "batch-1" / ("3" * 32)).mkdir()
        (current / "batch-1" / ("3" * 32) / CHECKPOINT_SNAPSHOT).symlink_to(outside)
        (current / "batch-1" / ("4" * 32) / "useless").mkdir(parents=True)
        (current / "batch-1" / ("5" * 32)).mkdir()
        (current / "batch-1" / ("5" * 32) / f".checkpoint.tar.{'d' * 32}.tmp").write_bytes(b"tmp")
        (current / "batch-1" / "not-a-run").write_text("keep")
        (current / "batch-2" / ("6" * 32)).mkdir(parents=True)
        (current / "batch-2" / ("6" * 32) / CHECKPOINT_SNAPSHOT).write_bytes(b"other")

        # Legacy scratch namespace from before the rename.
        (legacy / "batch-1" / ("a" * 32)).mkdir(parents=True)
        (legacy / "batch-1" / ("a" * 32) / LEGACY_SCRATCH_SNAPSHOT).write_bytes(b"old")
        (legacy / "batch-1" / ("b" * 32)).mkdir()
        (legacy / "batch-1" / ("b" * 32) / LEGACY_SCRATCH_SNAPSHOT).write_bytes(b"keep")
        (legacy / "batch-1" / ("b" * 32) / "unknown").write_text("keep")
        (legacy / "batch-1" / ("c" * 32)).mkdir()
        (legacy / "batch-1" / ("c" * 32) / LEGACY_SCRATCH_SNAPSHOT).symlink_to(outside)
        (legacy / "batch-1" / ("e" * 32)).mkdir()
        (legacy / "batch-1" / ("e" * 32) / f".scratch.tar.{'d' * 32}.tmp").write_bytes(b"tmp")
        (legacy / "batch-1" / "not-a-run").write_text("keep")
        (legacy / "batch-2" / ("f" * 32)).mkdir(parents=True)
        (legacy / "batch-2" / ("f" * 32) / LEGACY_SCRATCH_SNAPSHOT).write_bytes(b"other")
        return root, outside


def stat_mode(path):
    return path.stat().st_mode & 0o777


if __name__ == "__main__":
    unittest.main()
