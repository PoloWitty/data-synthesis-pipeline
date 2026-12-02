"""Offline regressions for batch-scoped workspace cleanup.

Every fixture is synthetic and lives under a temporary directory.  The
generated shell script is executed as a separate process so its preview,
scope, symlink handling and lock behavior are exercised as real filesystem
operations.
"""

import fcntl
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from pipeline_runner.runtime.batch_cleanup import (
    BatchBusy,
    BatchCleanupError,
    batch_lock,
    prepare_batch_cleanup,
)


class CleanupFixture:
    """A harmless local workspace with two batches and one delivery."""

    def __init__(self, test):
        self.tmp = Path(test.enterContext(tempfile.TemporaryDirectory()))
        self.ws = self.tmp / "workspace"
        self.ws.mkdir()
        self.papers = self.ws / "papers" / "paper-1"
        self.papers.mkdir(parents=True)
        self.paper_file = self.papers / "paper.txt"
        self.paper_file.write_text("harmless synthetic paper")
        self.batch = self.ws / "intermediates" / "batch-one"
        self.run_a = self.batch / "run-a"
        (self.run_a / "private").mkdir(parents=True)
        (self.run_a / "private" / "output.txt").write_text("intermediate")
        self.run_b = self.batch / "run-b"
        (self.run_b / "outbox").mkdir(parents=True)
        (self.run_b / "outbox" / "response.json").write_text("{}")
        self.observability = self.batch / "observability"
        self.observability.mkdir()
        (self.observability / "events.jsonl").write_text("{}\n")
        (self.batch / "notes.txt").write_text("keep")
        self.other_batch = self.ws / "intermediates" / "batch-two"
        self.run_c = self.other_batch / "run-c"
        self.run_c.mkdir(parents=True)
        (self.run_c / "keep.txt").write_text("other batch")
        self.delivery = self.ws / "deliverables" / "batch-one" / "run-a" / "task"
        self.delivery.mkdir(parents=True)
        (self.delivery / "task.toml").write_text('schema_version = "1.4"\n')
        self.script = prepare_batch_cleanup(self.ws, "batch-one")


class PreparationTest(unittest.TestCase):
    def test_generates_a_stable_executable_script_without_deleting_data(self):
        fixture = CleanupFixture(self)

        self.assertEqual(fixture.script, fixture.ws / "cleanup" / "batch-one.sh")
        self.assertTrue(fixture.script.is_file())
        self.assertEqual(fixture.script.stat().st_mode & 0o777, 0o700)
        first = fixture.script.read_bytes()
        self.assertIn(b"#!/bin/sh", first)
        self.assertIn(b"batch-one", first)

        self.assertEqual(prepare_batch_cleanup(fixture.ws, "batch-one"), fixture.script)
        self.assertEqual(fixture.script.read_bytes(), first)
        self.assertTrue(fixture.run_a.is_dir())
        self.assertTrue(fixture.paper_file.is_file())
        self.assertTrue(fixture.delivery.is_dir())

    def test_prepare_creates_a_missing_local_workspace(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workspace = tmp / "new-workspace"

        script = prepare_batch_cleanup(workspace, "batch-one")

        self.assertEqual(script, workspace / "cleanup" / "batch-one.sh")
        self.assertTrue(script.is_file())
        self.assertTrue((workspace / "cleanup").is_dir())

    def test_batch_names_are_single_safe_components(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workspace = tmp / "workspace"
        workspace.mkdir()
        self.assertTrue(prepare_batch_cleanup(workspace, "a" * 80).is_file())
        for batch in (
            "", ".", "..", ".hidden", "-leading", "_leading", "a/b", "a\\b",
            "a b", "a\n", "a" * 81, 7, None, b"batch",
        ):
            with self.subTest(batch=batch), self.assertRaises(BatchCleanupError):
                prepare_batch_cleanup(workspace, batch)

    def test_workspace_must_be_a_real_directory(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        regular = tmp / "regular"
        regular.write_text("not a directory")
        with self.assertRaises(BatchCleanupError):
            prepare_batch_cleanup(regular, "batch-one")

        real = tmp / "real"
        real.mkdir()
        linked = tmp / "linked"
        linked.symlink_to(real, target_is_directory=True)
        with self.assertRaises(BatchCleanupError):
            prepare_batch_cleanup(linked, "batch-one")

        linked_parent = tmp / "linked-parent"
        linked_parent.symlink_to(real, target_is_directory=True)
        with self.assertRaises(BatchCleanupError):
            prepare_batch_cleanup(linked_parent / "workspace", "batch-one")

    def test_refuses_symlinked_cleanup_directory_or_script(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workspace = tmp / "workspace"
        workspace.mkdir()
        outside = tmp / "outside"
        outside.mkdir()
        (workspace / "cleanup").symlink_to(outside, target_is_directory=True)
        with self.assertRaises(BatchCleanupError):
            prepare_batch_cleanup(workspace, "batch-one")
        self.assertEqual(list(outside.iterdir()), [])

        workspace2 = tmp / "workspace2"
        workspace2.mkdir()
        script = prepare_batch_cleanup(workspace2, "batch-one")
        outside_file = tmp / "outside.sh"
        outside_file.write_text("keep")
        script.unlink()
        script.symlink_to(outside_file)
        with self.assertRaises(BatchCleanupError):
            prepare_batch_cleanup(workspace2, "batch-one")
        self.assertEqual(outside_file.read_text(), "keep")


class BatchLockTest(unittest.TestCase):
    def test_shared_locks_coexist_and_exclusive_locks_conflict(self):
        fixture = CleanupFixture(self)

        with batch_lock(fixture.ws, "batch-one") as lock_path:
            self.assertEqual(lock_path, fixture.ws / "cleanup" / "batch-one.lock")
            self.assertEqual(lock_path.stat().st_mode & 0o777, 0o600)
            with batch_lock(fixture.ws, "batch-one"):
                pass
            with self.assertRaises(BatchBusy):
                with batch_lock(fixture.ws, "batch-one", exclusive=True):
                    pass

        with batch_lock(fixture.ws, "batch-one", exclusive=True):
            with self.assertRaises(BatchBusy):
                with batch_lock(fixture.ws, "batch-one"):
                    pass

    def test_creates_missing_workspace_and_lock_directories(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workspace = tmp / "missing" / "workspace"

        with batch_lock(workspace, "batch-one") as lock_path:
            self.assertTrue(workspace.is_dir())
            self.assertTrue(lock_path.is_file())

        self.assertEqual(lock_path.stat().st_mode & 0o777, 0o600)
        self.assertTrue((workspace / "cleanup").is_dir())

    def test_refuses_symlinked_lock_or_cleanup_directory(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workspace = tmp / "workspace"
        workspace.mkdir()
        outside = tmp / "outside"
        outside.write_text("keep")
        (workspace / "cleanup").mkdir()
        (workspace / "cleanup" / "batch-one.lock").symlink_to(outside)
        with self.assertRaises(BatchCleanupError):
            with batch_lock(workspace, "batch-one"):
                pass
        self.assertEqual(outside.read_text(), "keep")

        workspace2 = tmp / "workspace2"
        workspace2.mkdir()
        outside_dir = tmp / "outside-dir"
        outside_dir.mkdir()
        (workspace2 / "cleanup").symlink_to(outside_dir, target_is_directory=True)
        with self.assertRaises(BatchCleanupError):
            with batch_lock(workspace2, "batch-one"):
                pass
        self.assertEqual(list(outside_dir.iterdir()), [])

    def test_exclusive_requires_a_bool(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workspace = tmp / "workspace"
        for value in (1, 0, "yes", None):
            with self.subTest(value=value), self.assertRaises(TypeError):
                with batch_lock(workspace, "batch-one", exclusive=value):
                    pass


class GeneratedScriptTest(unittest.TestCase):
    def run_script(self, script, *arguments):
        return subprocess.run(
            [os.fspath(script), *arguments],
            capture_output=True, text=True, timeout=30, check=False,
        )

    def report(self, result):
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    @staticmethod
    def escaped_mount(path):
        return (
            path.replace("\\", "\\134").replace(" ", "\\040")
            .replace("\t", "\\011").replace("\n", "\\012")
        )

    def mountinfo(self, entries):
        lines = []
        for index, (point, kind) in enumerate(entries, 1):
            lines.append(
                f"{index} 1 0:{index} / {self.escaped_mount(point)} rw - "
                f"{kind} /dev/x rw\n"
            )
        return "".join(lines)

    def script_with_mountinfo(self, fixture, name, entries):
        """Point a copy of the generated script at synthetic mountinfo."""
        mountinfo = fixture.tmp / f"{name}.mountinfo"
        mountinfo.write_text(self.mountinfo(entries))
        source = fixture.script.read_text()
        self.assertEqual(source.count('"/proc/self/mountinfo"'), 1)
        patched = fixture.ws / "cleanup" / f"{name}.sh"
        patched.write_text(
            source.replace('"/proc/self/mountinfo"', repr(str(mountinfo))),
        )
        patched.chmod(0o700)
        return patched

    def test_preview_is_the_default_and_lists_batch_intermediates(self):
        fixture = CleanupFixture(self)

        result = self.run_script(fixture.script)

        report = self.report(result)
        self.assertFalse(report["apply"])
        self.assertEqual(report["batch"], "batch-one")
        self.assertEqual(report["scope"], "intermediates/batch-one/")
        self.assertEqual(
            {run["name"]: run["status"] for run in report["entries"]},
            {
                "observability": "would-remove",
                "run-a": "would-remove",
                "run-b": "would-remove",
            },
        )
        skipped = {item["name"]: item["reason"] for item in report["skipped"]}
        self.assertEqual(skipped, {"notes.txt": "not-a-directory"})
        self.assertIn("--apply", report["note"])
        self.assertTrue(fixture.run_a.is_dir())
        self.assertTrue(fixture.run_b.is_dir())
        self.assertTrue(fixture.observability.is_dir())
        self.assertTrue((fixture.ws / "cleanup" / "batch-one.lock").is_file())

    def test_apply_removes_batch_intermediates_only(self):
        fixture = CleanupFixture(self)

        report = self.report(self.run_script(fixture.script, "--apply"))

        self.assertTrue(report["apply"])
        self.assertEqual(report["batch_lock"], "exclusive")
        self.assertEqual(
            {run["name"]: run["status"] for run in report["entries"]},
            {
                "observability": "removed",
                "run-a": "removed",
                "run-b": "removed",
            },
        )
        self.assertFalse(fixture.run_a.exists())
        self.assertFalse(fixture.run_b.exists())
        self.assertFalse(fixture.observability.exists())
        self.assertEqual(report["removed_files"], 3)
        self.assertGreater(report["removed_bytes"], 0)

        self.assertTrue(fixture.batch.is_dir())
        self.assertTrue((fixture.batch / "notes.txt").is_file())
        self.assertTrue(fixture.paper_file.is_file())
        self.assertTrue((fixture.delivery / "task.toml").is_file())
        self.assertTrue((fixture.run_c / "keep.txt").is_file())
        self.assertTrue(fixture.script.is_file())
        self.assertTrue((fixture.ws / "cleanup" / "batch-one.lock").is_file())

        again = self.report(self.run_script(fixture.script, "--apply"))
        self.assertEqual(again["entries"], [])
        self.assertEqual(again["removed_files"], 0)

    def test_apply_never_follows_symlinks(self):
        fixture = CleanupFixture(self)
        (fixture.run_a / "paper-link").symlink_to(fixture.paper_file)
        (fixture.run_a / "papers-dir").symlink_to(fixture.papers, target_is_directory=True)
        (fixture.batch / "run-link").symlink_to(fixture.run_a, target_is_directory=True)

        report = self.report(self.run_script(fixture.script, "--apply"))

        run_a = next(run for run in report["entries"] if run["name"] == "run-a")
        self.assertEqual(run_a["status"], "removed")
        self.assertEqual(run_a["symlinks"], 2)
        self.assertEqual(run_a["removed_symlinks"], 2)
        self.assertEqual(
            {item["name"]: item["reason"] for item in report["skipped"]}["run-link"],
            "symlink",
        )
        self.assertFalse(fixture.run_a.exists())
        self.assertTrue((fixture.batch / "run-link").is_symlink())
        self.assertEqual(fixture.paper_file.read_text(), "harmless synthetic paper")
        self.assertTrue((fixture.papers / "paper.txt").is_file())

    def test_apply_is_refused_without_the_exact_flag(self):
        fixture = CleanupFixture(self)

        result = self.run_script(fixture.script, "--apply=yes")

        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)["error"], "usage")
        self.assertTrue(fixture.run_a.is_dir())
        self.assertTrue(fixture.run_b.is_dir())

    def test_active_batch_lock_allows_preview_but_blocks_apply(self):
        fixture = CleanupFixture(self)

        with batch_lock(fixture.ws, "batch-one"):
            preview = self.report(self.run_script(fixture.script))
            self.assertFalse(preview["apply"])
            self.assertEqual(
                {run["status"] for run in preview["entries"]}, {"would-remove"},
            )

            blocked = self.run_script(fixture.script, "--apply")
            self.assertEqual(blocked.returncode, 3)
            report = json.loads(blocked.stdout)
            self.assertEqual(report["batch_lock"], "busy")
            self.assertEqual(report["error"], "batch-lock-active")
            self.assertTrue(fixture.run_a.is_dir())
            self.assertTrue(fixture.run_b.is_dir())

    def test_active_controller_lock_blocks_the_whole_apply(self):
        fixture = CleanupFixture(self)
        lock_path = fixture.run_a / ".run.lock"
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

            preview = self.report(self.run_script(fixture.script))
            statuses = {run["name"]: (run["status"], run["reason"])
                        for run in preview["entries"]}
            self.assertEqual(statuses["run-a"], ("blocked", "controller-lock-active"))
            self.assertEqual(statuses["run-b"][0], "would-remove")

            blocked = self.run_script(fixture.script, "--apply")
            self.assertEqual(blocked.returncode, 4)
            self.assertEqual(json.loads(blocked.stdout)["error"], "run-lock-active")
            self.assertTrue(fixture.run_a.is_dir())
            self.assertTrue(fixture.run_b.is_dir())
        finally:
            os.close(lock_fd)

        report = self.report(self.run_script(fixture.script, "--apply"))
        self.assertEqual(
            {run["name"]: run["status"] for run in report["entries"]},
            {
                "observability": "removed",
                "run-a": "removed",
                "run-b": "removed",
            },
        )

    def test_refuses_symlinked_intermediates_or_batch_directory(self):
        for level in ("intermediates", "batch"):
            with self.subTest(level=level):
                fixture = CleanupFixture(self)
                if level == "intermediates":
                    moved = fixture.tmp / "real-intermediates"
                    fixture.ws.joinpath("intermediates").rename(moved)
                    fixture.ws.joinpath("intermediates").symlink_to(
                        moved, target_is_directory=True,
                    )
                    expected = moved / "batch-one" / "run-a" / "private" / "output.txt"
                else:
                    moved = fixture.tmp / "real-batch"
                    fixture.batch.rename(moved)
                    fixture.batch.symlink_to(moved, target_is_directory=True)
                    expected = moved / "run-a" / "private" / "output.txt"

                result = self.run_script(fixture.script, "--apply")

                self.assertEqual(result.returncode, 2)
                self.assertEqual(json.loads(result.stdout)["error"], "unsafe-entry")
                self.assertEqual(expected.read_text(), "intermediate")
                self.assertTrue(fixture.paper_file.is_file())
                self.assertTrue((fixture.delivery / "task.toml").is_file())

    def test_generated_script_refuses_a_network_workspace(self):
        fixture = CleanupFixture(self)
        script = self.script_with_mountinfo(
            fixture, "nfs-check",
            [("/", "xfs"), (str(fixture.ws), "nfs4")],
        )

        result = self.run_script(script, "--apply")

        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)["error"], "network-workspace")
        self.assertTrue(fixture.run_a.is_dir())
        self.assertTrue(fixture.observability.is_dir())
        self.assertTrue(fixture.paper_file.is_file())
        self.assertTrue((fixture.delivery / "task.toml").is_file())

    def test_refuses_extra_mounts_at_or_below_the_target_batch(self):
        for label, mount in (
            ("ancestor", "{ws}/intermediates"),
            ("batch", "{ws}/intermediates/batch-one"),
            ("descendant", "{ws}/intermediates/batch-one/run-a/nested"),
        ):
            with self.subTest(label=label):
                fixture = CleanupFixture(self)
                point = mount.format(ws=fixture.ws)
                script = self.script_with_mountinfo(
                    fixture, f"mount-{label}",
                    [("/", "xfs"), (str(fixture.ws), "xfs"), (point, "xfs")],
                )

                result = self.run_script(script, "--apply")

                self.assertEqual(result.returncode, 2)
                report = json.loads(result.stdout)
                self.assertEqual(report["error"], "nested-mount")
                self.assertIn(
                    point, {item["path"] for item in report["mountpoints"]},
                )
                self.assertTrue(fixture.run_a.is_dir())
                self.assertTrue(fixture.run_b.is_dir())
                self.assertTrue(fixture.observability.is_dir())
                self.assertTrue(fixture.paper_file.is_file())
                self.assertTrue((fixture.delivery / "task.toml").is_file())
                self.assertTrue((fixture.run_c / "keep.txt").is_file())

    def test_mounts_outside_the_target_batch_do_not_block_cleanup(self):
        fixture = CleanupFixture(self)
        script = self.script_with_mountinfo(
            fixture, "outside-mounts",
            [
                ("/", "xfs"),
                (str(fixture.ws), "xfs"),
                (str(fixture.ws / "papers"), "xfs"),
                (str(fixture.ws / "deliverables"), "xfs"),
                (str(fixture.other_batch), "xfs"),
            ],
        )

        report = self.report(self.run_script(script, "--apply"))

        self.assertEqual(
            {run["name"]: run["status"] for run in report["entries"]},
            {
                "observability": "removed",
                "run-a": "removed",
                "run-b": "removed",
            },
        )
        self.assertFalse(fixture.run_a.exists())
        self.assertTrue(fixture.paper_file.is_file())
        self.assertTrue((fixture.delivery / "task.toml").is_file())
        self.assertTrue((fixture.run_c / "keep.txt").is_file())

    def test_missing_batch_is_a_successful_noop(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        workspace = tmp / "workspace"
        workspace.mkdir()
        script = prepare_batch_cleanup(workspace, "batch-one")

        report = self.report(self.run_script(script, "--apply"))

        self.assertEqual(report["entries"], [])
        self.assertEqual(report["skipped"], [])
        self.assertEqual(report["removed_files"], 0)
        self.assertTrue(script.is_file())


if __name__ == "__main__":
    unittest.main()
