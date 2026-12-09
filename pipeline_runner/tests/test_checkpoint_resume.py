"""Offline regressions for run manifests, stage checkpoints, resume and scratch state."""

import json
import re
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from pipeline_runner.artifacts import ArtifactError, read_json, release_digest, write_json
from pipeline_runner.observability.dashboard import snapshots
from pipeline_runner.pipeline import AUDIT, BLIND_SOLVE, BUILD, QUALIFY, RECONCILE, VERIFY, Pipeline
from pipeline_runner.runtime.checkpoints import Checkpoints, run_lock
from pipeline_runner.tests.test_pipeline import FakeAuthoring, FakeBackend, FakeStage, GATES, use_test_skills


class Interruption(BaseException):
    """Stand-in for controller exit: not a stage verdict and not an artifact error."""


class InterruptStage(FakeStage):
    async def run(self, request, outbox, prompt, **kwargs):
        if self.role == AUDIT and self.backend.interrupt_audit:
            raise Interruption()
        if self.role == VERIFY and self.backend.interrupt_verify:
            self.backend.interrupt_verify = False
            # Leave an uncommitted partial response behind: resume must not reuse it.
            outbox.mkdir()
            (outbox / "verification.json").write_text("{")
            raise Interruption()
        return await super().run(request, outbox, prompt, **kwargs)


class InterruptAuthoring(FakeAuthoring):
    def stage(self, role, **kwargs):
        return InterruptStage(self.backend, role, self.id)


class CheckpointBackend(FakeBackend):
    """Fake backend that records how scratch state is passed to sessions."""

    def __init__(self, test, *, interrupt_verify=False, interrupt_audit=False, scratch_required=False, **kwargs):
        super().__init__(test, **kwargs)
        self.interrupt_verify = interrupt_verify
        self.interrupt_audit = interrupt_audit
        self.scratch_required = scratch_required
        self.authoring_calls = []
        self.session_calls = []

    @asynccontextmanager
    async def authoring_session(self, private, **kwargs):
        self.authoring_calls.append(kwargs)
        if self.scratch_required:
            self.test.assertIn("scratch", kwargs)
            self.test.assertIsNotNone(kwargs["scratch"])
        else:
            self.test.assertEqual(kwargs, {})
        async with super().authoring_session(private) as authoring:
            yield InterruptAuthoring(self, authoring.id)

    @asynccontextmanager
    async def verification_session(self, private):
        async with super().verification_session(private) as verification:
            yield InterruptAuthoring(self, verification.id)

    @asynccontextmanager
    async def session(self, role, private, **kwargs):
        self.session_calls.append((role, kwargs))
        # Audit is a separate VM and must never inherit the authoring scratch stash.
        self.test.assertEqual(kwargs, {})
        async with super().session(role, private) as stage:
            yield InterruptStage(self, role, stage.id)


class ScratchStore:
    """Minimal stand-in for the controller's persistent scratch store."""

    def __init__(self, batch):
        self.batch = batch
        self.opened = []
        self.closed = []

    @asynccontextmanager
    async def session(self, checkpoint_id):
        stash = SimpleNamespace(checkpoint_id=checkpoint_id, batch=self.batch)
        self.opened.append(stash)
        try:
            yield stash
        finally:
            self.closed.append(stash)


def completion_marker(target):
    return target.with_name(f".{target.name}.complete.json")


class CheckpointResumeTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        use_test_skills(self)

    def case(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        paper = root / "paper"
        paper.mkdir()
        (paper / "paper.txt").write_text("A harmless synthetic bench fixture.")
        return root, paper, root / "run"

    async def invoke(self, backend, *, paper, run_dir, resume=False, scratch_store=None,
                     capability="x5-1", paper_id="checkpoint-fixture", lint=None, **gates):
        return await Pipeline(
            backend, lint if lint is not None else AsyncMock(), scratch_store=scratch_store, **(GATES | gates),
        ).run(
            capability=capability, paper=paper, paper_id=paper_id, run_dir=run_dir, resume=resume,
        )

    async def interrupted(self, paper, run_dir, *, scratch_store=None):
        backend = CheckpointBackend(
            self, interrupt_verify=True, scratch_required=scratch_store is not None,
        )
        with self.assertRaises(Interruption):
            await self.invoke(backend, paper=paper, run_dir=run_dir, scratch_store=scratch_store)
        self.assertFalse((run_dir / "result.json").exists())
        return backend

    async def assert_rejected(self, coroutine, *needles):
        """Rejection may surface at the call boundary or as a failed stage artifact."""
        try:
            result = await coroutine
        except ArtifactError as exc:
            message = str(exc)
        else:
            self.assertEqual(result["status"], "failed")
            self.assertEqual(result["reason"], "invalid_stage_artifact")
            message = result.get("detail", "")
        self.assertTrue(
            any(needle.lower() in message.lower() for needle in needles), message,
        )

    def markers(self, run_dir):
        found = {}
        for marker in sorted((run_dir / "private").rglob(".*.complete.json")):
            name = marker.name.removeprefix(".").removesuffix(".complete.json")
            found[name] = (marker.with_name(name), read_json(marker))
        return found

    async def test_new_run_writes_manifest_and_digest_completion_markers(self):
        _, paper, run_dir = self.case()
        backend = CheckpointBackend(self)

        result = await self.invoke(backend, paper=paper, run_dir=run_dir)

        self.assertEqual((result["status"], result["reason"]), ("passed", "audit_passed"))
        manifest = read_json(run_dir / "run.json")
        self.assertEqual(manifest["capability"], "x5-1")
        self.assertEqual(manifest["paper_id"], "checkpoint-fixture")
        self.assertEqual(manifest["paper_sha256"], release_digest(paper))
        self.assertIn("scratch_batch", manifest)
        self.assertIsNone(manifest["scratch_batch"])
        self.assertRegex(manifest["contract"], r"^[0-9a-f]{64}$")
        self.assertRegex(manifest["checkpoint_id"], r"^[0-9a-f]{32}$")

        targets = {
            QUALIFY: run_dir / "private" / "qualification",
            BUILD: run_dir / "private" / "round-1" / "attempt-1" / "construction",
            BLIND_SOLVE: run_dir / "private" / "round-1" / "attempt-1" / "blind-solve",
            RECONCILE: run_dir / "private" / "round-1" / "attempt-1" / "reconcile",
            VERIFY: run_dir / "private" / "round-1" / "attempt-1" / "verifier",
            AUDIT: run_dir / "private" / "round-1" / "audit",
        }
        for role, target in targets.items():
            with self.subTest(role=role):
                marker = completion_marker(target)
                self.assertTrue(marker.is_file())
                record = read_json(marker)
                response = target / "response"
                self.assertTrue(response.is_dir())
                self.assertEqual(record["attempt"], target.name)
                self.assertEqual(record["sha256"], release_digest(response))
                self.assertTrue(record["inputs"])
                self.assertTrue(record["sandbox"])
                for digest in record["inputs"].values():
                    self.assertRegex(digest, r"^[0-9a-f]{64}$")

        records = {role: read_json(completion_marker(target)) for role, target in targets.items()}
        authoring = {records[role]["sandbox"] for role in (QUALIFY, BUILD)}
        self.assertEqual(len(authoring), 1)
        self.assertNotIn(records[BLIND_SOLVE]["sandbox"], authoring)
        self.assertNotIn(records[RECONCILE]["sandbox"], authoring)
        self.assertEqual(records[RECONCILE]["sandbox"], records[VERIFY]["sandbox"])
        self.assertNotIn(records[AUDIT]["sandbox"], authoring)

        audit = read_json(targets[AUDIT] / "response" / "hack-audit.json")
        self.assertEqual(records[AUDIT]["inputs"]["task"], audit["package_sha256"])
        self.assertIn("regression-report.json", records[AUDIT]["inputs"])
        self.assertEqual(audit["package_sha256"], result["package_sha256"])
        self.assertEqual(release_digest(run_dir / "task"), result["package_sha256"])
        self.assertEqual(backend.authoring_calls, [{}])
        self.assertEqual([role for role, _ in backend.session_calls], [AUDIT])

    async def test_resume_reuses_completed_stages_and_retries_in_new_directory(self):
        _, paper, run_dir = self.case()
        await self.interrupted(paper, run_dir)
        manifest = read_json(run_dir / "run.json")
        qualification = run_dir / "private" / "qualification"
        qualification_marker = completion_marker(qualification)
        preserved = (
            release_digest(qualification / "response"),
            qualification_marker.read_bytes(),
        )
        old_verify = run_dir / "private" / "round-1" / "attempt-1" / "verifier"
        self.assertEqual((old_verify / "response" / "verification.json").read_text(), "{")

        backend = CheckpointBackend(self)
        result = await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True)

        self.assertEqual((result["status"], result["reason"]), ("passed", "audit_passed"))
        self.assertEqual([call[0] for call in backend.calls], [VERIFY, AUDIT])
        self.assertEqual(read_json(run_dir / "run.json")["checkpoint_id"], manifest["checkpoint_id"])
        self.assertEqual(
            (release_digest(qualification / "response"), qualification_marker.read_bytes()),
            preserved,
        )

        resumed = [
            response.parent for response in (run_dir / "private").rglob("response")
            if response.parent.name.startswith("verifier-")
        ]
        self.assertEqual(len(resumed), 1)
        self.assertRegex(
            resumed[0].name, rf"^{re.escape(old_verify.name)}-resume-[0-9a-f]{{32}}$",
        )
        self.assertNotEqual(resumed[0], old_verify)
        self.assertEqual((old_verify / "response" / "verification.json").read_text(), "{")

        record = read_json(completion_marker(old_verify))
        self.assertEqual(record["attempt"], resumed[0].name)
        self.assertEqual(record["sha256"], release_digest(resumed[0] / "response"))
        self.assertEqual(result["package_sha256"], release_digest(run_dir / "task"))

    async def test_resume_records_checkpoint_origin_for_duration_and_trace(self):
        root, paper, run_dir = self.case()
        observability = root / "observability"
        with self.assertRaises(Interruption):
            await self.invoke(
                CheckpointBackend(self, interrupt_verify=True),
                paper=paper, run_dir=run_dir, observability=observability,
            )
        [previous] = snapshots(observability)

        result = await self.invoke(
            CheckpointBackend(self), paper=paper, run_dir=run_dir, resume=True,
            observability=observability,
        )
        self.assertEqual((result["status"], result["reason"]), ("passed", "audit_passed"))

        rows = {row["stage"]: row for row in read_json(run_dir / "private" / "events.json")["events"]}
        self.assertEqual(rows[QUALIFY]["origin_run_id"], previous["run_id"])
        self.assertEqual(rows[BUILD]["origin_run_id"], previous["run_id"])
        self.assertGreaterEqual(rows[BUILD]["duration_sec"], 0)
        self.assertEqual(rows[VERIFY]["origin_run_id"], result["run_id"])
        self.assertEqual(rows[AUDIT]["origin_run_id"], result["run_id"])

    async def test_resume_before_audit_rebuilds_candidate_without_opening_authoring(self):
        _, paper, run_dir = self.case()
        first = CheckpointBackend(self, interrupt_audit=True)
        with self.assertRaises(Interruption):
            await self.invoke(first, paper=paper, run_dir=run_dir)
        self.assertFalse((run_dir / "task").exists())
        backend = CheckpointBackend(self)
        lint = AsyncMock()
        result = await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True, lint=lint)
        self.assertEqual((result["status"], result["reason"]), ("passed", "audit_passed"))
        self.assertEqual([call[0] for call in backend.calls], [AUDIT])
        self.assertEqual(backend.authoring_calls, [])
        lint.assert_awaited_once()

    async def test_resume_during_calibration_reuses_audit_and_committed_regression(self):
        _, paper, run_dir = self.case()
        regress = AsyncMock(return_value={"verdict": "pass", "cases": []})
        with self.assertRaises(Interruption):
            await self.invoke(
                CheckpointBackend(self), paper=paper, run_dir=run_dir, regression=regress,
                calibrate=AsyncMock(side_effect=Interruption),
            )
        self.assertFalse((run_dir / "task").exists())
        second = CheckpointBackend(self)
        result = await self.invoke(second, paper=paper, run_dir=run_dir, resume=True, regression=regress)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(second.calls, [])
        regress.assert_awaited_once()

    async def test_format_repair_exhaustion_leaves_only_unfinished_stage_for_resume(self):
        _, paper, run_dir = self.case()
        first = CheckpointBackend(self)
        result = await self.invoke(
            first, paper=paper, run_dir=run_dir, lint=AsyncMock(side_effect=ArtifactError("fixture lint")),
        )
        self.assertEqual((result["status"], result["reason"]), ("error", "stage_artifact_repair_exhausted"))
        self.assertIs(result["retryable"], True)
        self.assertEqual([call[0] for call in first.calls], [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY])
        from pipeline_runner.runtime.pipeline import ARTIFACT_REPAIR_LIMIT
        self.assertEqual(len(first.repairs), ARTIFACT_REPAIR_LIMIT)
        self.assertEqual(set(self.markers(run_dir)), {"qualification", "construction", "blind-solve", "reconcile"})
        before = self.markers(run_dir)

        next_backend = CheckpointBackend(self)
        result = await self.invoke(next_backend, paper=paper, run_dir=run_dir, resume=True)
        self.assertEqual(result["reason"], "audit_passed")
        self.assertEqual([call[0] for call in next_backend.calls], [VERIFY, AUDIT])
        self.assertEqual({key: self.markers(run_dir)[key] for key in before}, before)

    async def test_non_retryable_audit_error_cannot_be_resumed(self):
        _, paper, run_dir = self.case()
        first = CheckpointBackend(self, audit_error="fatal_audit_error", audit_error_retryable=False)
        failed = await self.invoke(first, paper=paper, run_dir=run_dir)
        self.assertEqual((failed["status"], failed["reason"]), ("error", "audit_stage_error"))
        self.assertIs(failed["retryable"], False)
        self.assertFalse(first.repairs)
        backend = CheckpointBackend(self)
        self.assertEqual(await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True), failed)
        self.assertEqual(backend.calls, [])

    async def test_audit_stage_error_is_resumed_without_a_rework_round(self):
        _, paper, run_dir = self.case()
        first = CheckpointBackend(self, audit_error="workflow_unavailable")
        failed = await self.invoke(first, paper=paper, run_dir=run_dir)

        self.assertEqual((failed["status"], failed["reason"]), ("error", "audit_stage_error"))
        self.assertIs(failed["retryable"], True)
        self.assertEqual(failed["outer"], 1)
        digest = failed["package_sha256"]
        audit_target = run_dir / "private" / "round-1" / "audit"
        self.assertTrue((audit_target / "response" / "audit-error.json").is_file())
        self.assertFalse(completion_marker(audit_target).exists())
        self.assertFalse((run_dir / "task").exists())

        backend = CheckpointBackend(self)
        result = await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True)

        self.assertEqual((result["status"], result["reason"]), ("passed", "audit_passed"))
        self.assertEqual(result["outer"], 1)
        self.assertEqual(result["package_sha256"], digest)
        self.assertEqual([call[0] for call in backend.calls], [AUDIT])
        self.assertEqual(backend.authoring_calls, [])
        audits = list((run_dir / "private" / "round-1").glob("audit*/response/hack-audit.json"))
        self.assertEqual(len(audits), 1)
        self.assertEqual(read_json(audits[0])["package_sha256"], digest)

    async def test_scratch_store_batch_and_checkpoint_id_scope_authoring_only(self):
        _, paper, run_dir = self.case()
        store = ScratchStore("fixture-batch")
        backend = CheckpointBackend(self, scratch_required=True)

        result = await self.invoke(backend, paper=paper, run_dir=run_dir, scratch_store=store)

        self.assertEqual(result["status"], "passed")
        manifest = read_json(run_dir / "run.json")
        self.assertEqual(manifest["scratch_batch"], "fixture-batch")
        self.assertEqual(len(store.opened), 1)
        self.assertEqual(store.opened, store.closed)
        self.assertEqual(store.opened[0].checkpoint_id, manifest["checkpoint_id"])
        self.assertEqual(backend.authoring_calls, [{"scratch": store.opened[0]}])
        self.assertEqual([role for role, _ in backend.session_calls], [AUDIT])
        self.assertTrue(all(not kwargs for _, kwargs in backend.session_calls))

    async def test_resume_reuses_scratch_checkpoint_id_without_passing_it_to_audit(self):
        _, paper, run_dir = self.case()
        first_store = ScratchStore("fixture-batch")
        await self.interrupted(paper, run_dir, scratch_store=first_store)
        checkpoint_id = read_json(run_dir / "run.json")["checkpoint_id"]
        self.assertEqual({stash.checkpoint_id for stash in first_store.opened}, {checkpoint_id})
        self.assertEqual(first_store.opened, first_store.closed)

        second_store = ScratchStore("fixture-batch")
        backend = CheckpointBackend(self, scratch_required=True)
        result = await self.invoke(
            backend, paper=paper, run_dir=run_dir, resume=True, scratch_store=second_store,
        )

        self.assertEqual(result["status"], "passed")
        self.assertEqual({stash.checkpoint_id for stash in second_store.opened}, {checkpoint_id})
        self.assertEqual(second_store.closed, second_store.opened)
        self.assertEqual(backend.authoring_calls, [])
        self.assertEqual([role for role, _ in backend.session_calls], [AUDIT])

    async def test_authoring_session_gets_no_scratch_without_a_store(self):
        _, paper, run_dir = self.case()
        backend = CheckpointBackend(self)

        result = await self.invoke(backend, paper=paper, run_dir=run_dir)

        self.assertEqual(result["status"], "passed")
        self.assertEqual(backend.authoring_calls, [{}])
        self.assertEqual(backend.session_calls, [(AUDIT, {})])

    async def test_resume_rejects_legacy_directory_without_manifest(self):
        _, paper, run_dir = self.case()
        run_dir.mkdir()
        (run_dir / "private").mkdir()
        (run_dir / "private" / "qualification.json").write_text("{}")
        backend = CheckpointBackend(self)

        await self.assert_rejected(
            self.invoke(backend, paper=paper, run_dir=run_dir, resume=True),
            "manifest", "resume",
        )
        self.assertEqual(backend.calls, [])
        self.assertEqual(backend.opened, [])

    async def test_resume_rejects_legacy_manifest_shape(self):
        _, paper, run_dir = self.case()
        run_dir.mkdir()
        write_json(run_dir / "run.json", {
            "capability": "x5-1", "paper_id": "checkpoint-fixture", "checkpoint_id": "0" * 32,
        })
        backend = CheckpointBackend(self)

        await self.assert_rejected(
            self.invoke(backend, paper=paper, run_dir=run_dir, resume=True),
            "resume", "manifest", "original",
        )
        self.assertEqual(backend.calls, [])

    async def test_resume_rejects_changed_paper_identity(self):
        _, paper, run_dir = self.case()
        await self.interrupted(paper, run_dir)
        (paper / "paper.txt").write_text("Different fixture contents after interruption.")
        backend = CheckpointBackend(self)

        await self.assert_rejected(
            self.invoke(backend, paper=paper, run_dir=run_dir, resume=True), "resume", "original",
        )
        self.assertEqual(backend.calls, [])

    async def test_resume_rejects_changed_scratch_batch(self):
        _, paper, run_dir = self.case()
        await self.interrupted(paper, run_dir, scratch_store=ScratchStore("batch-a"))
        other = ScratchStore("batch-b")
        backend = CheckpointBackend(self, scratch_required=True)

        await self.assert_rejected(
            self.invoke(backend, paper=paper, run_dir=run_dir, resume=True, scratch_store=other),
            "scratch", "resume",
        )
        self.assertEqual(other.opened, [])
        self.assertEqual(backend.calls, [])

    async def test_resume_rejects_tampered_completed_response(self):
        _, paper, run_dir = self.case()
        await self.interrupted(paper, run_dir)
        write_json(
            run_dir / "private" / "qualification" / "response" / "qualification.json",
            {"decision": "accept", "direction": "tampered"},
        )
        backend = CheckpointBackend(self)

        await self.assert_rejected(
            self.invoke(backend, paper=paper, run_dir=run_dir, resume=True),
            "checkpoint", "changed", "response",
        )
        self.assertEqual(backend.calls, [])

    async def test_resume_rejects_tampered_completion_digest(self):
        _, paper, run_dir = self.case()
        await self.interrupted(paper, run_dir)
        marker = completion_marker(run_dir / "private" / "qualification")
        record = read_json(marker)
        record["sha256"] = "0" * 64
        write_json(marker, record)
        backend = CheckpointBackend(self)

        await self.assert_rejected(
            self.invoke(backend, paper=paper, run_dir=run_dir, resume=True),
            "checkpoint", "changed",
        )
        self.assertEqual(backend.calls, [])

    async def test_resume_terminal_pass_is_idempotent(self):
        _, paper, run_dir = self.case()
        first = await self.invoke(CheckpointBackend(self), paper=paper, run_dir=run_dir)
        self.assertEqual(first["status"], "passed")
        result_before = (run_dir / "result.json").read_bytes()
        markers_before = {
            marker: marker.read_bytes()
            for marker in (run_dir / "private").rglob(".*.complete.json")
        }
        backend = CheckpointBackend(self)

        second = await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True)

        self.assertEqual(second, first)
        self.assertEqual((run_dir / "result.json").read_bytes(), result_before)
        self.assertEqual([call[0] for call in backend.calls], [])
        self.assertEqual(backend.opened, [])
        self.assertEqual(
            {marker: marker.read_bytes() for marker in markers_before}, markers_before,
        )

    async def test_resume_repairs_missing_result_after_publication_rename(self):
        _, paper, run_dir = self.case()
        first = await self.invoke(CheckpointBackend(self), paper=paper, run_dir=run_dir)
        self.assertEqual((first["status"], first["reason"]), ("passed", "audit_passed"))
        pending = read_json(run_dir / ".publication.json")
        self.assertEqual(pending, first)
        self.assertEqual(pending["package_sha256"], release_digest(run_dir / "task"))

        # Simulate a controller exit after candidate rename but before result.json.
        (run_dir / "result.json").unlink()
        backend = CheckpointBackend(self)

        restored = await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True)

        self.assertEqual(restored, first)
        self.assertEqual(read_json(run_dir / "result.json"), first)
        self.assertEqual(release_digest(run_dir / "task"), first["package_sha256"])
        self.assertEqual([call[0] for call in backend.calls], [])
        self.assertEqual(backend.opened, [])

    async def test_resume_rejects_a_second_controller(self):
        _, paper, run_dir = self.case()
        await self.interrupted(paper, run_dir)
        backend = CheckpointBackend(self)
        with run_lock(run_dir), self.assertRaisesRegex(ArtifactError, "already in use"):
            await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True)
        self.assertEqual(backend.opened, [])

    async def test_resume_terminal_failure_is_idempotent(self):
        _, paper, run_dir = self.case()
        first_backend = CheckpointBackend(self, decision="reject")
        first = await self.invoke(first_backend, paper=paper, run_dir=run_dir)
        self.assertEqual((first["status"], first["reason"]), ("failed", "qualification_reject"))
        backend = CheckpointBackend(self)

        second = await self.invoke(backend, paper=paper, run_dir=run_dir, resume=True)

        self.assertEqual(second, first)
        self.assertEqual([call[0] for call in backend.calls], [])
        self.assertEqual(backend.opened, [])


class CheckpointLedgerTest(unittest.TestCase):
    """The audit checkpoint is bound to the exact cleaned candidate digest."""

    def test_changed_candidate_invalidates_the_audit_checkpoint(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        paper = root / "paper"
        paper.mkdir()
        (paper / "paper.txt").write_text("A harmless synthetic bench fixture.")
        run_dir = root / "run"
        run_dir.mkdir()
        checkpoints = Checkpoints(
            run_dir, resume=False, capability="x5-1", paper_id="checkpoint-fixture",
            paper=paper, scratch_batch=None, contract="fixture",
        )
        candidate = root / "candidate"
        (candidate / "tests").mkdir(parents=True)
        (candidate / "task.toml").write_text('schema_version = "1.4"\n')
        (candidate / "tests" / "test.sh").write_text("#!/bin/bash\n")
        target = run_dir / "round-1" / "audit"
        target.mkdir(parents=True)
        response = target / "response"
        response.mkdir()
        write_json(response / "hack-audit.json", {
            "verdict": "pass", "package_sha256": release_digest(candidate),
            "cases": [], "unverified": [], "findings": [],
        })
        inputs = {"task": candidate}
        digest = checkpoints.fingerprint(inputs)
        checkpoints.save(target, digest, response, "audit-vm")

        self.assertEqual(
            checkpoints.load(target, checkpoints.fingerprint(inputs)), (response, "audit-vm", None),
        )
        self.assertEqual(digest["task"], release_digest(candidate))

        origin = {
            "origin_run_id": "a" * 32, "origin_execution": "02-task-construction",
            "started_at": "2026-11-30T08:07:03.215414+00:00",
            "finished_at": "2026-11-30T08:37:17.831090+00:00",
            "trial": "02-task-construction", "trace_status": "available",
        }
        checkpoints.save(target, digest, response, "audit-vm", origin)
        self.assertEqual(
            checkpoints.load(target, checkpoints.fingerprint(inputs)), (response, "audit-vm", origin),
        )

        (candidate / "task.toml").write_text('schema_version = "1.4"\n# changed\n')
        with self.assertRaisesRegex(ArtifactError, "Checkpoint inputs or response changed"):
            checkpoints.load(target, checkpoints.fingerprint(inputs))


if __name__ == "__main__":
    unittest.main()
