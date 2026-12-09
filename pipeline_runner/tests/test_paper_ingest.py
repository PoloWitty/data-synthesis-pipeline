"""Offline checks for direct file-by-file paper ingest onto the E2B NFS."""

import io
import json
import subprocess
import tempfile
import types
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.__main__ import ingest_paper
from pipeline_runner.backends.paper_ingest import (
    MOUNT_DIR, PaperIngest, _upload_file, nfs_tree_digest,
)
from pipeline_runner.backends.paper_nfs import PAPER_NAMESPACE, PaperNFS
from pipeline_runner.backends.scratch_nfs import NFS_SERVER
from pipeline_runner.packaging.artifacts import ArtifactError, release_digest, tree_files


class CommandExitException(Exception):
    def __init__(self, exit_code, stdout="", stderr=""):
        self.exit_code, self.stdout, self.stderr = exit_code, stdout, stderr


class Result:
    def __init__(self, stdout="", exit_code=0, stderr=""):
        self.exit_code, self.stdout, self.stderr = exit_code, stdout, stderr


class FakeUploadSandbox:
    """Run the storage-VM scripts locally against a temporary NFS directory."""

    def __init__(self, root, *, fail_write=None):
        self.root = root
        self.sandbox_id = "paper-storage-vm"
        self.fail_write = fail_write
        self.calls = []
        self.writes = []
        self.kill = AsyncMock()
        self.commands = types.SimpleNamespace(run=self.run)
        self.files = types.SimpleNamespace(write=self.write)

    def map(self, text):
        mapped = text.replace(MOUNT_DIR, str(self.root))
        return mapped.replace("/tmp/x5-paper-modes-", str(self.root / "tmp") + "/x5-paper-modes-")

    async def run(self, command, **kwargs):
        self.calls.append((command, kwargs))
        if "for name in ANTHROPIC_API_KEY" in command:
            return Result()
        if "mountpoint -q" in command:
            return Result("UNMOUNTED\n")
        if "mount -t nfs" in command:
            return Result()
        if "umount" in command:
            return Result()
        mapped = self.map(command)
        (self.root / "tmp").mkdir(exist_ok=True)
        proc = subprocess.run(
            ["bash", "-c", mapped], capture_output=True, text=True,
        )
        return Result(proc.stdout, proc.returncode, proc.stderr)

    async def write(self, path, data, user=None):
        if self.fail_write is not None and path.endswith(self.fail_write):
            raise ConnectionError("private upload failure")
        target = Path(self.map(path))
        target.parent.mkdir(parents=True, exist_ok=True)
        if hasattr(data, "read"):
            payload = data.read()
        else:
            payload = bytes(data)
        target.write_bytes(payload)
        self.writes.append((path, len(payload), user))


class PaperIngestTest(unittest.IsolatedAsyncioTestCase):
    def make(self, root, **options):
        root.mkdir(parents=True, exist_ok=True)
        sandbox = FakeUploadSandbox(root, **options)
        create = AsyncMock(return_value=sandbox)
        modules = {
            "e2b": types.SimpleNamespace(AsyncSandbox=types.SimpleNamespace(create=create)),
            "e2b.sandbox.commands.command_handle": types.SimpleNamespace(
                CommandExitException=CommandExitException,
            ),
        }
        return PaperIngest("template-1", "pilot"), sandbox, create, modules

    def paper(self, root):
        paper = root / "paper"
        (paper / "data").mkdir(parents=True)
        (paper / "paper.pdf").write_text("paper bytes")
        (paper / "paper.pdf").chmod(0o600)
        (paper / "data/table.csv").write_text("a,b\n1,2\n")
        executable = paper / "run.sh"
        executable.write_text("#!/bin/sh\necho ok\n")
        executable.chmod(0o755)
        return paper

    async def test_uploads_every_regular_file_once_without_a_tar(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = self.paper(root)
            ingest, sandbox, create, modules = self.make(root / "nfs")
            with patch.dict("sys.modules", modules):
                reference = await ingest.store(paper, "paper-one")
            digest = nfs_tree_digest(paper, list(tree_files(paper)))
            self.assertEqual(reference.digest, digest)
            self.assertEqual(
                reference.path,
                f"{PAPER_NAMESPACE}/paper-one/{digest}",
            )
            self.assertTrue(reference.verify)
            final = root / "nfs" / PAPER_NAMESPACE / "paper-one" / digest
            self.assertEqual((final / "paper.pdf").read_text(), "paper bytes")
            self.assertEqual((final / "data/table.csv").read_text(), "a,b\n1,2\n")
            self.assertEqual((final / "paper.pdf").stat().st_mode & 0o777, 0o644)
            self.assertEqual((final / "run.sh").stat().st_mode & 0o777, 0o755)
            self.assertEqual(final.stat().st_mode & 0o777, 0o755)
            self.assertEqual(release_digest(final), reference.digest)
            self.assertFalse(any(path.name.startswith(".upload-") for path in final.parent.iterdir()))
            uploaded = [path for path, _, user in sandbox.writes if path.startswith(MOUNT_DIR)]
            self.assertEqual(len(uploaded), 3)
            self.assertTrue(all(user == "root" for _, _, user in sandbox.writes))
            self.assertFalse(any("request.tar" in path for path, _, _ in sandbox.writes))
            create.assert_awaited_once()
            sandbox.kill.assert_awaited_once()
            self.assertEqual(create.await_args.kwargs["network"]["allow_out"], [NFS_SERVER])

    async def test_existing_content_addressed_directory_is_reused_without_upload(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = self.paper(root)
            ingest, sandbox, _, modules = self.make(root / "nfs")
            with patch.dict("sys.modules", modules):
                first = await ingest.store(paper, "paper-one")
                writes = len(sandbox.writes)
                second = await ingest.store(paper, "paper-one")
            self.assertEqual(first, second)
            self.assertEqual(len(sandbox.writes), writes)

    async def test_existing_directory_with_wrong_content_is_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = self.paper(root)
            digest = nfs_tree_digest(paper, list(tree_files(paper)))
            final = root / "nfs" / PAPER_NAMESPACE / "paper-one" / digest
            final.mkdir(parents=True)
            (final / "tampered.txt").write_text("different")
            ingest, _, _, modules = self.make(root / "nfs")
            with patch.dict("sys.modules", modules):
                with self.assertRaisesRegex(ArtifactError, "different contents"):
                    await ingest.store(paper, "paper-one")

    async def test_failed_upload_leaves_no_staging_directory(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = self.paper(root)
            ingest, sandbox, _, modules = self.make(
                root / "nfs", fail_write="table.csv",
            )
            with patch.dict("sys.modules", modules):
                with self.assertRaises(Exception):
                    await ingest.store(paper, "paper-one")
            parent = root / "nfs" / PAPER_NAMESPACE / "paper-one"
            self.assertFalse(parent.exists() and any(
                path.name.startswith(".upload-") for path in parent.iterdir()
            ))

    async def test_rejects_an_unsafe_paper_id_and_empty_tree(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paper = self.paper(root)
            ingest, _, _, _ = self.make(root / "nfs")
            with self.assertRaises(ArtifactError):
                await ingest.store(paper, "../paper")
            empty = root / "empty"
            empty.mkdir()
            with self.assertRaisesRegex(ArtifactError, "empty"):
                await ingest.store(empty, "paper-one")


    async def test_large_file_is_split_before_upload(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            source = root / "source.bin"
            payload = b"0123456789abcdefghij"
            source.write_bytes(payload)
            sandbox = FakeUploadSandbox(root)
            with patch("pipeline_runner.backends.paper_ingest.UPLOAD_CHUNK", 8):
                await _upload_file(sandbox, source, f"{MOUNT_DIR}/uploaded.bin")
            self.assertEqual((root / "uploaded.bin").read_bytes(), payload)
            self.assertEqual(
                [path.name for path in root.iterdir() if ".x5-part-" in path.name], []
            )


class IngestCLITest(unittest.TestCase):
    def test_entry_point_prints_the_reference_contract(self):
        reference = PaperNFS(
            paper_id="paper-one", path=f"{PAPER_NAMESPACE}/paper-one/" + "a" * 64,
            digest="a" * 64, verify=True,
        )
        out = io.StringIO()
        with patch.dict("os.environ", {"E2B_API_KEY": "test"}), patch(
            "pipeline_runner.__main__.require_nfs_config",
        ), patch(
            "pipeline_runner.__main__.PaperIngest",
        ) as uploader, redirect_stdout(out):
            uploader.return_value.store = AsyncMock(return_value=reference)
            self.assertEqual(
                ingest_paper(["--paper-dir", "/tmp/paper", "--paper-id", "paper-one",
                              "--template", "template-1", "--approved-input"]),
                0,
            )
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["paper_nfs"], reference.path)
        self.assertEqual(payload["paper_nfs_sha256"], reference.digest)
        self.assertTrue(payload["verify_contents"])


if __name__ == "__main__":
    unittest.main()
