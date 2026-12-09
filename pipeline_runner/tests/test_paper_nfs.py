"""Offline checks for NFS-backed paper references and read-only authoring mounts."""

import json
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from pipeline_runner.backends.paper_nfs import (
    MOUNT_OPTIONS, NFS_EXPORT, NFS_SERVER, PAPER_MOUNT_DIR, PAPER_REFERENCE,
    PaperNFS, mount_paper, read_paper_reference, release_paper,
    standalone_paper_reference, write_paper_reference,
)
from pipeline_runner.packaging.artifacts import (
    ArtifactError, pack, release_digest, unpack,
)
from pipeline_runner.runtime.failures import InfrastructureFailure
from pipeline_runner.runtime.workspace import Workspace

DIGEST = "a" * 64
OTHER = "b" * 64
PATH = f"swe-pipeline-rsi-x6-runs/inputs/paper-{DIGEST[:24]}/{DIGEST}"


class Result:
    def __init__(self, stdout="", exit_code=0, stderr=""):
        self.exit_code = self.return_code = exit_code
        self.stdout, self.stderr = stdout, stderr


class FakeEnvironment:
    def __init__(self, *, mount_exit=0, options="ro,vers=3,tcp", source=None):
        self.sandbox = types.SimpleNamespace(sandbox_id="paper-vm")
        self.mount_exit = mount_exit
        self.options = options
        self.mounted = source
        self.paper_mount = None
        self.calls = []

    async def exec(self, command, **kwargs):
        self.calls.append((command, kwargs))
        if "options=$(findmnt" in command:
            if ",ro," not in "," + self.options + ",":
                return Result(exit_code=11)
            return Result()
        if "mount -t nfs" in command:
            if self.mount_exit:
                return Result(exit_code=self.mount_exit)
            self.mounted = f"{NFS_SERVER}:{NFS_EXPORT}/{PATH}"
            return Result()
        if "umount" in command:
            self.mounted = None
            return Result()
        if "if mountpoint -q" in command:
            return Result(f"{self.mounted or 'UNMOUNTED'}\n")
        return Result()


class PaperNFSValidationTest(unittest.TestCase):
    def test_accepts_versioned_export_paths_and_derives_the_digest(self):
        for value in (
            PATH,
            f"{NFS_EXPORT}/{PATH}",
            f"{NFS_SERVER}:{NFS_EXPORT}/{PATH}",
        ):
            with self.subTest(value=value):
                paper = PaperNFS.parse(value, "paper-one")
                self.assertEqual(paper.path, PATH)
                self.assertEqual(paper.digest, DIGEST)
                self.assertEqual(paper.source, f"{NFS_SERVER}:{NFS_EXPORT}/{PATH}")

    def test_explicit_digest_allows_a_non_addressed_version_directory(self):
        paper = PaperNFS.parse("papers/approved/paper-one", "paper-one", DIGEST)
        self.assertEqual(paper.digest, DIGEST)
        self.assertTrue(paper.verify)

    def test_ingest_namespace_is_verified_but_an_external_version_path_is_not(self):
        ingested = PaperNFS.parse(f"x5-papers-v1/paper-one/{DIGEST}", "paper-one")
        self.assertTrue(ingested.verify)
        external = PaperNFS.parse(PATH, "paper-one")
        self.assertFalse(external.verify)
        forced = PaperNFS.parse(PATH, "paper-one", verify=True)
        self.assertTrue(forced.verify)

    def test_rejects_traversal_whitespace_and_ambiguous_digests(self):
        for value in (
            "../papers/one", "papers/../one", "/etc/passwd", "papers//one",
            "papers/one\n", "papers/one\\two", f"/{NFS_EXPORT}/../one",
            f"{NFS_SERVER}:/other/export/paper",
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                PaperNFS.parse(value, "paper-one", DIGEST)
        with self.assertRaises(ValueError):
            PaperNFS.parse("papers/approved/paper-one", "paper-one")
        with self.assertRaises(ValueError):
            PaperNFS.parse(PATH, "paper-one", OTHER)
        with self.assertRaises(ValueError):
            PaperNFS.parse(PATH, "../paper-one")
        with self.assertRaises(ValueError):
            PaperNFS(path="papers/one", paper_id="paper-one", digest="not-a-digest")


class PaperReferenceTest(unittest.TestCase):
    def test_round_trip_and_rejects_wrong_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "paper"
            root.mkdir()
            reference = PaperNFS.parse(PATH, "paper-one")
            write_paper_reference(root, reference)
            self.assertEqual(read_paper_reference(root), reference)
            self.assertEqual(
                json.loads((root / PAPER_REFERENCE).read_text()),
                {
                    "schema": "x5-paper-nfs-v1", "paper_id": "paper-one",
                    "nfs_path": PATH, "sha256": DIGEST, "verify_contents": False,
                },
            )
            (root / PAPER_REFERENCE).write_text(json.dumps({"schema": "other"}))
            with self.assertRaises(ArtifactError):
                read_paper_reference(root)

    def test_regular_local_paper_has_no_reference(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "paper.txt").write_text("local")
            self.assertIsNone(read_paper_reference(root))

    def test_standalone_reference_directory_is_reusable(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "run-one"
            reference = PaperNFS.parse(PATH, "paper-one")
            first = standalone_paper_reference(run_dir, reference)
            self.assertEqual(first, Path(tmp) / ".run-one.paper" / "paper-one")
            self.assertEqual(read_paper_reference(first), reference)
            self.assertEqual(standalone_paper_reference(run_dir, reference), first)
            changed = PaperNFS.parse("papers/approved/paper-one", "paper-one", OTHER)
            with self.assertRaisesRegex(ArtifactError, "content changed"):
                standalone_paper_reference(run_dir, changed)

    def test_workspace_store_rejects_a_changed_nfs_reference(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            layout = Workspace(root / "agent_workspace", "batch-one", "run-one")
            layout.prepare()
            reference = PaperNFS.parse(PATH, "paper-one")
            stored = layout.store_paper(reference, "paper-one")
            self.assertEqual(stored, layout.root / "papers" / "paper-one")
            self.assertEqual(read_paper_reference(stored), reference)
            self.assertEqual(layout.store_paper(reference, "paper-one"), stored)
            # The reference manifest is the resume identity and is immutable.
            changed = PaperNFS.parse("papers/approved/paper-one", "paper-one", OTHER)
            with self.assertRaisesRegex(ArtifactError, "content changed"):
                layout.store_paper(changed, "paper-one")
            with self.assertRaisesRegex(ArtifactError, "does not match"):
                layout.store_paper(reference, "paper-two")


class RemotePaperPackTest(unittest.TestCase):
    def test_remote_paper_link_is_validated_but_not_archived(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            paper = root / "paper"
            paper.mkdir()
            write_paper_reference(paper, PaperNFS.parse(PATH, "paper-one"))
            (paper / "paper.pdf").write_text("large paper bytes")
            request = root / "request"
            (request / "inbox").mkdir(parents=True)
            (request / "inbox/paper").symlink_to(paper)
            (request / "inbox/task.txt").write_text("request")
            out = root / "out"
            unpack(pack(request, remote_paper=paper), out)
            self.assertFalse((out / "inbox/paper").exists())
            self.assertEqual((out / "inbox/task.txt").read_text(), "request")
            self.assertNotIn(b"large paper bytes", pack(request, remote_paper=paper))

            (request / "inbox/paper").unlink()
            (request / "inbox/paper").symlink_to(root)
            with self.assertRaisesRegex(ArtifactError, "does not match"):
                pack(request, remote_paper=paper)

    def test_reference_digest_is_stable_and_content_bound(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first, second = root / "first", root / "second"
            first.mkdir()
            second.mkdir()
            write_paper_reference(first, PaperNFS.parse(PATH, "paper-one"))
            write_paper_reference(second, PaperNFS.parse(PATH, "paper-one"))
            self.assertEqual(release_digest(first), release_digest(second))
            third = root / "third"
            third.mkdir()
            write_paper_reference(
                third, PaperNFS.parse("papers/approved/paper-one", "paper-one", OTHER),
            )
            self.assertNotEqual(release_digest(first), release_digest(third))


class PaperMountTest(unittest.IsolatedAsyncioTestCase):
    async def test_mounts_only_the_version_directory_read_only_and_reuses_it(self):
        reference = PaperNFS.parse(PATH, "paper-one")
        env = FakeEnvironment()
        with patch.dict("sys.modules", {}):
            self.assertEqual(await mount_paper(env, reference), PAPER_MOUNT_DIR)
            self.assertEqual(await mount_paper(env, reference), PAPER_MOUNT_DIR)
        mounts = [command for command, _ in env.calls if "mount -t nfs" in command]
        self.assertEqual(len(mounts), 1)
        self.assertIn(f"{NFS_SERVER}:{NFS_EXPORT}/{PATH}", mounts[0])
        self.assertIn(MOUNT_OPTIONS, mounts[0])
        self.assertIn("nosuid,nodev,noexec", mounts[0])
        self.assertIn("umask 077", mounts[0])
        for command, kwargs in env.calls:
            if "mount -t nfs" in command or "mountpoint -q" in command:
                self.assertEqual(kwargs["user"], "root")
        self.assertEqual(env.paper_mount, (reference.source, PAPER_MOUNT_DIR))

        await release_paper(env)
        self.assertIsNone(env.paper_mount)
        self.assertTrue(any("umount" in command for command, _ in env.calls))
        self.assertIsNone(env.mounted)

    async def test_mount_failure_raises_a_retryable_infrastructure_failure(self):
        env = FakeEnvironment(mount_exit=32)
        with self.assertRaises(InfrastructureFailure) as recorded:
            await mount_paper(env, PaperNFS.parse(PATH, "paper-one"))
        self.assertTrue(recorded.exception.retryable)
        self.assertEqual(recorded.exception.operation, "paper_nfs.mount")
        self.assertTrue(any("umount" in command for command, _ in env.calls))
        self.assertFalse(hasattr(env, "paper_mount") and env.paper_mount)

    async def test_non_read_only_mount_is_rejected_and_removed(self):
        env = FakeEnvironment(options="rw,vers=3,tcp")
        with self.assertRaises(InfrastructureFailure):
            await mount_paper(env, PaperNFS.parse(PATH, "paper-one"))
        self.assertTrue(any("umount" in command for command, _ in env.calls))

    async def test_a_stale_mount_for_another_source_is_replaced(self):
        env = FakeEnvironment(source=f"{NFS_SERVER}:{NFS_EXPORT}/papers/other/{OTHER}")
        await mount_paper(env, PaperNFS.parse(PATH, "paper-one"))
        mounts = [command for command, _ in env.calls if "mount -t nfs" in command]
        self.assertEqual(len(mounts), 1)
        self.assertIn(f"{NFS_SERVER}:{NFS_EXPORT}/{PATH}", mounts[0])
        stale = [command for command, _ in env.calls if "umount /opt/x5-paper" in command]
        self.assertEqual(len(stale), 1)


if __name__ == "__main__":
    unittest.main()
