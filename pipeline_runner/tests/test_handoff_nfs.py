import hashlib
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pipeline_runner.backends.handoff_nfs import NAMESPACE, NFSHandoff, NFS_SOURCE, mounted_root
from pipeline_runner.runtime.failures import InfrastructureFailure


class NFSHandoffTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        with patch("pipeline_runner.backends.handoff_nfs.mounted_root", return_value=self.root):
            self.handoff = NFSHandoff(self.root)
        self.env = SimpleNamespace(
            default_user="agent", sandbox_id="worker", exec=AsyncMock(), checked=AsyncMock(),
        )

    def exchange(self):
        (path,) = (self.root / NAMESPACE).iterdir()
        self.assertEqual(path.stat().st_mode & 0o777, 0o700)
        return path

    async def test_upload_uses_private_archive_and_cleans_both_ends(self):
        guest = "/tmp/x5-handoff.A012345678/archive"

        async def read_exchange(command, **options):
            directory = self.exchange()
            self.assertIn(NFS_SOURCE, command)
            self.assertIn(f"{NAMESPACE}/{directory.name}", command)
            self.assertIn(" -o ro,", command)
            self.assertEqual((directory / "archive").read_bytes(), b"stage request")
            self.assertEqual(options["user"], "root")
            return SimpleNamespace(return_code=0, stdout=guest)

        self.env.exec.side_effect = read_exchange
        async with self.handoff.upload(self.env, b"stage request") as path:
            self.assertEqual(path, guest)
            self.assertEqual(list((self.root / NAMESPACE).iterdir()), [])
        self.assertIn(guest, self.env.checked.await_args.args[0])

    async def test_download_checks_size_sha_and_rejects_symlinks(self):
        data = b"stage response"
        mode = "match"

        async def publish(command, **options):
            self.assertIn(" -o rw,", command)
            self.assertIn("/tmp/work/response.tar", command)
            archive = self.exchange() / "archive"
            if mode == "link":
                archive.symlink_to(self.root / "other")
            else:
                archive.write_bytes(data if mode == "match" else b"x" * len(data))
            return SimpleNamespace(return_code=0, stdout=f"{len(data)} {hashlib.sha256(data).hexdigest()}")

        self.env.exec.side_effect = publish
        self.assertEqual(await self.handoff.download(self.env, "/tmp/work/response.tar", 64), data)
        with tempfile.TemporaryFile(dir=self.root) as destination:
            await self.handoff.download(self.env, "/tmp/work/response.tar", 64, destination=destination)
            destination.seek(0)
            self.assertEqual(destination.read(), data)
        mode = "corrupt"
        with self.assertRaisesRegex(InfrastructureFailure, "HandoffDigestMismatch"):
            await self.handoff.download(self.env, "/tmp/work/response.tar", 64)
        with tempfile.TemporaryFile(dir=self.root) as destination:
            with self.assertRaisesRegex(InfrastructureFailure, "HandoffDigestMismatch"):
                await self.handoff.download(self.env, "/tmp/work/response.tar", 64, destination=destination)
        mode = "link"
        with self.assertRaises(InfrastructureFailure):
            await self.handoff.download(self.env, "/tmp/work/response.tar", 64)
        self.assertEqual(list((self.root / NAMESPACE).iterdir()), [])

    async def test_mount_or_copy_failure_is_infrastructure_error(self):
        self.env.exec.return_value = SimpleNamespace(return_code=32, stdout="")
        with self.assertRaises(InfrastructureFailure) as exc:
            async with self.handoff.upload(self.env, b"archive"):
                self.fail("mount failure must not fall back to Files API")
        self.assertEqual(exc.exception.component, "nfs")
        self.assertEqual(list((self.root / NAMESPACE).iterdir()), [])

    def test_mount_requires_exact_assigned_read_write_export(self):
        with patch("pipeline_runner.backends.handoff_nfs.subprocess.run") as run:
            run.return_value = SimpleNamespace(returncode=0, stdout=f"{NFS_SOURCE} nfs rw,nolock\n")
            self.assertEqual(mounted_root(self.root), self.root)
            run.return_value.stdout = f"{NFS_SOURCE}/other nfs rw\n"
            with self.assertRaises(ValueError):
                mounted_root(self.root)
        os.chmod(self.handoff.directory, 0o755)
        with patch("pipeline_runner.backends.handoff_nfs.mounted_root", return_value=self.root):
            with self.assertRaises(ValueError):
                NFSHandoff(self.root)
