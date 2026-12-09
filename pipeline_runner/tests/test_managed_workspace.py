import errno
import subprocess
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.backends.paper_nfs import PaperNFS
from pipeline_runner.packaging.artifacts import ArtifactError, pack, release_digest, unpack
from pipeline_runner.runtime.pipeline import (
    AUDIT, BLIND_SOLVE, BUILD, QUALIFY, RECONCILE, VERIFY, Pipeline,
)
from pipeline_runner.runtime.workspace import Workspace, publish_task
from pipeline_runner.tests.test_pipeline import FakeAuthoring, FakeBackend, FakeStage, GATES, use_test_skills


class PaperLinkTest(unittest.TestCase):
    def test_only_the_authorized_paper_link_expands_to_plain_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            paper = base / "paper"
            paper.mkdir()
            (paper / "handout.md").write_text("A synthetic arithmetic example.")
            request = base / "request"
            (request / "inbox").mkdir(parents=True)
            (request / "inbox/paper").symlink_to(paper)
            with self.assertRaises(ArtifactError):
                pack(request)
            out = base / "received"
            unpack(pack(request, paper=paper), out)
            self.assertFalse((out / "inbox/paper").is_symlink())
            self.assertEqual((out / "inbox/paper/handout.md").read_bytes(),
                             (paper / "handout.md").read_bytes())
            outside = base / "other.md"
            outside.write_text("Not part of the approved paper.")
            for path in (paper / "unexpected.md", request / "inbox/extra.md"):
                path.symlink_to(outside)
                with self.assertRaises(ArtifactError):
                    pack(request, paper=paper)
                path.unlink()
            (request / "inbox/paper").unlink()
            (request / "inbox/paper").symlink_to(base)
            with self.assertRaisesRegex(ArtifactError, "does not match"):
                pack(request, paper=paper)

    def test_cross_filesystem_publication_preserves_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            candidate, delivery = root / "candidate", root / "delivery"
            candidate.mkdir()
            (candidate / "instruction.md").write_text("Calculate a mean.")
            digest = release_digest(candidate)
            original_rename = Path.rename

            def cross_device(path, dest):
                if path == candidate:
                    raise OSError(errno.EXDEV, "separate file system")
                return original_rename(path, dest)

            with patch.object(Path, "rename", cross_device):
                publish_task(candidate, delivery, digest)
            self.assertEqual(release_digest(delivery / "task"), digest)
            self.assertEqual(list(delivery.iterdir()), [delivery / "task"])


class PaperStoreTest(unittest.TestCase):
    def test_paper_id_directory_and_content_immutability(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.mkdir()
            (source / "paper.txt").write_text("1, 2, 3")
            workspace = Workspace(root / "agent_workspace", "batch-one", "run-one")
            workspace.prepare()

            stored = workspace.store_paper(source, "PMC123")
            self.assertEqual(stored, workspace.root / "papers" / "PMC123")
            self.assertEqual(release_digest(stored), release_digest(source))
            self.assertEqual(workspace.store_paper(source, "PMC123"), stored)

            (source / "paper.txt").write_text("4, 5, 6")
            with self.assertRaisesRegex(ArtifactError, "content changed"):
                workspace.store_paper(source, "PMC123")
            with self.assertRaisesRegex(ArtifactError, "Invalid paper ID"):
                workspace.store_paper(source, "../escape")

    def test_raw_paper_tree_is_rejected_as_an_nfs_reference(self):
        with tempfile.TemporaryDirectory() as tmp:
            workspace = Workspace(Path(tmp) / "agent_workspace", "batch-one", "run-one")
            workspace.prepare()
            raw = workspace.root / "papers" / "PMC123"
            raw.mkdir()
            (raw / "paper.txt").write_text("1, 2, 3")
            reference = PaperNFS(
                paper_id="PMC123",
                path="x5-papers-v1/PMC123/" + "a" * 64,
                digest="a" * 64,
                verify=True,
            )

            with self.assertRaisesRegex(ArtifactError, "local tree"):
                workspace.store_paper(reference, "PMC123")


class ManagedWorkspaceTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        use_test_skills(self)

    async def test_cross_run_paper_reuse_and_separate_audited_delivery(self):
        owner = self

        class Backend(FakeBackend):
            @asynccontextmanager
            async def authoring_session(self, private):
                async with super().authoring_session(private) as session:
                    yield Authoring(self, session.id)

            @asynccontextmanager
            async def verification_session(self, private):
                async with super().verification_session(private) as session:
                    yield Authoring(self, session.id)

            @asynccontextmanager
            async def blind_solve_session(self, private):
                async with super().blind_solve_session(private) as session:
                    yield Stage(self, BLIND_SOLVE, session.id)

            @asynccontextmanager
            async def session(self, role, private):
                async with super().session(role, private) as opened:
                    yield Stage(self, role, opened.id)

        class Authoring(FakeAuthoring):
            def stage(self, role, **kwargs):
                return Stage(self.backend, role, self.id)

        class Stage(FakeStage):
            async def run(self, request, outbox, prompt, *, paper=None):
                if self.role in (AUDIT, BLIND_SOLVE, VERIFY):
                    owner.assertIsNone(paper)
                    owner.assertFalse((request / "inbox/paper").exists())
                else:
                    owner.assertEqual((request / "inbox/paper").resolve(), paper)
                    owner.assertTrue((request / "inbox/paper").is_symlink())
                pack(request, paper=paper)
                await super().run(request, outbox, prompt)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.mkdir()
            (source / "paper.txt").write_text("1, 2, 3")
            work = root / "agent_workspace"
            for run_id in ("run-one", "run-two"):
                layout = Workspace(work, "batch-one", run_id)
                backend = Backend(self)
                runner = Pipeline(backend, AsyncMock(), workspace=layout, **GATES)
                args = {"capability": "x5-1", "paper": source, "paper_id": "benign",
                        "run_dir": layout.run_dir}
                result = await runner.run(**args)
                self.assertEqual(result["status"], "passed", result)
                self.assertEqual(
                    [call[0] for call in backend.calls],
                    [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT],
                )
                self.assertFalse((layout.run_dir / "task").exists())
                task = layout.delivery / "task"
                self.assertEqual(Path(result["task"]), task)
                self.assertEqual(result["package_sha256"], release_digest(task))
                self.assertTrue((layout.run_dir / "result.json").is_file())
                self.assertEqual(await runner.run(**args, resume=True), result)
                self.assertEqual(len(backend.calls), 6)
            self.assertEqual(len(list((work / "papers").iterdir())), 1)
            self.assertEqual([path.name for path in (work / "papers").iterdir()], ["benign"])
            (layout.observability / "state").mkdir(parents=True)
            (layout.observability / "state" / "fixture.json").write_text("{}")
            script = work / "cleanup/batch-one.sh"
            self.assertTrue(script.is_file())
            subprocess.run([str(script), "--apply"], check=True, capture_output=True)
            self.assertFalse(layout.run_dir.exists())
            self.assertFalse(layout.observability.exists())
            self.assertEqual(len(list((work / "papers").iterdir())), 1)
            self.assertEqual([path.name for path in (work / "papers").iterdir()], ["benign"])
            self.assertTrue((layout.delivery / "task").is_dir())
