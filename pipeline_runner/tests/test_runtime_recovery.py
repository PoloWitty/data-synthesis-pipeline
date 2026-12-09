"""Offline regressions for stage-local infrastructure recovery."""

import json
import tempfile
import unittest
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.artifacts import ArtifactError, release_digest
from pipeline_runner.pipeline import (
    AUDIT, BLIND_SOLVE, BUILD, QUALIFY, RECONCILE, VERIFY, Pipeline,
)
from pipeline_runner.runtime.failures import InfrastructureFailure
from pipeline_runner.tests.test_pipeline import FakeAuthoring, FakeBackend, FakeStage, GATES, use_test_skills


FAILURE_TEXT = "private provider diagnostic: recovery-fixture-do-not-log"


@dataclass(frozen=True)
class Attempt:
    role: str
    sandbox: str
    target: Path
    handoff: tuple[bytes, ...]


class RecoveryStage(FakeStage):
    async def run(self, request, outbox, prompt, **kwargs):
        handoff = ()
        if self.role == VERIFY:
            handoff = tuple((request / "inbox" / name).read_bytes() for name in (
                "reconciled/reconcile.json", "reconciled/instruction.md", "reconciled/environment/Dockerfile",
            ))
        self.backend.attempts.append(Attempt(self.role, self.id, outbox.parent, handoff))
        if self.role == AUDIT:
            self.backend.test.assertFalse(self.backend.release.exists())
        if self.role == VERIFY and self.backend.verifier_failures:
            # Leave a partial response behind: the retry must not reuse its target.
            outbox.mkdir()
            (outbox / "verification.json").write_text("{")
            exc = self.backend.verifier_failures.popleft()(FAILURE_TEXT)
            raise InfrastructureFailure.wrap("commands.run", exc, sandbox=self.id) from exc
        return await super().run(request, outbox, prompt)


class RecoveryAuthoring(FakeAuthoring):
    def stage(self, role, **kwargs):
        return RecoveryStage(self.backend, role, self.id)


class RecoveryBackend(FakeBackend):
    def __init__(self, test, *, verifier_failures=(ConnectionError,), **kwargs):
        super().__init__(test, **kwargs)
        self.verifier_failures = deque(verifier_failures)
        self.attempts = []

    @asynccontextmanager
    async def authoring_session(self, private):
        async with super().authoring_session(private) as authoring:
            yield RecoveryAuthoring(self, authoring.id)

    @asynccontextmanager
    async def blind_solve_session(self, private):
        async with super().blind_solve_session(private) as stage:
            yield RecoveryStage(self, BLIND_SOLVE, stage.id)

    @asynccontextmanager
    async def verification_session(self, private):
        async with super().verification_session(private) as verification:
            yield RecoveryAuthoring(self, verification.id)

    @asynccontextmanager
    async def session(self, role, private):
        async with super().session(role, private) as stage:
            yield RecoveryStage(self, role, stage.id)


class RuntimeRecoveryTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        use_test_skills(self)
        self.enterContext(patch("pipeline_runner.runtime.sandbox.STAGE_RETRY_DELAY", 0))

    async def invoke(self, backend, *, lint=None):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        paper = root / "paper"
        paper.mkdir()
        (paper / "paper.txt").write_text("A harmless synthetic bench fixture.")
        run_dir = root / "run"
        observability = root / "observability"
        backend.release = run_dir / "task"
        result = await Pipeline(
            backend, lint if lint is not None else AsyncMock(), observability=observability, **GATES,
        ).run(capability="x5-1", paper=paper, paper_id="recovery-fixture", run_dir=run_dir)

        self.assertCountEqual(backend.opened, backend.closed)
        self.assertEqual(backend.release.exists(), result["status"] == "passed")
        run_id = result["run_id"]
        result_file = run_dir / "result.json"
        self.assertEqual(json.loads(result_file.read_text()), result)
        for path in (
            result_file,
            run_dir / "private" / "events.json",
            observability / "state" / f"{run_id}.json",
            observability / "state" / f"{run_id}.jsonl",
            observability / "loki" / f"{run_id}.jsonl",
        ):
            with self.subTest(log=path.relative_to(root)):
                contents = path.read_text()
                self.assertTrue(contents)
                self.assertNotIn("recovery-fixture-do-not-log", contents)
        return result

    def assert_roles(self, backend, *roles):
        self.assertEqual([attempt.role for attempt in backend.attempts], list(roles))

    def assert_verifier_retried_in_isolation(self, backend):
        qualify, build, blind, reconcile, first, retry = backend.attempts[:6]
        self.assertEqual(
            [a.role for a in (qualify, build, blind, reconcile, first, retry)],
            [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, VERIFY],
        )
        self.assertEqual(qualify.sandbox, build.sandbox)
        self.assertNotEqual(build.sandbox, blind.sandbox)
        self.assertNotEqual(blind.sandbox, first.sandbox)
        self.assertNotEqual(build.sandbox, first.sandbox)
        self.assertNotEqual(first.sandbox, retry.sandbox)
        self.assertIn(("verification", retry.sandbox), backend.opened)
        self.assertNotEqual(first.target, retry.target)
        self.assertEqual(first.handoff, retry.handoff)

    async def test_transient_verifier_retries_only_the_stage_then_publishes(self):
        backend = RecoveryBackend(self)
        lint = AsyncMock()

        result = await self.invoke(backend, lint=lint)

        self.assertEqual((result["status"], result["reason"]), ("passed", "audit_passed"))
        self.assertEqual(result["outer"], 1)
        self.assert_roles(backend, QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, VERIFY, AUDIT)
        self.assert_verifier_retried_in_isolation(backend)
        self.assertNotIn(backend.attempts[-1].sandbox, {a.sandbox for a in backend.attempts[:-1]})
        lint.assert_awaited_once()
        self.assertEqual(release_digest(backend.release), result["package_sha256"])

    async def test_two_transient_verifier_failures_report_infrastructure_error(self):
        backend = RecoveryBackend(self, verifier_failures=(ConnectionError, ConnectionError))
        lint = AsyncMock()

        result = await self.invoke(backend, lint=lint)

        self.assertEqual((result["status"], result["reason"]), ("error", "infrastructure_error"))
        self.assertIs(result["retryable"], True)
        self.assert_roles(backend, QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, VERIFY)
        self.assert_verifier_retried_in_isolation(backend)
        lint.assert_not_awaited()

    async def test_non_retryable_verifier_failure_does_not_reopen_authoring(self):
        backend = RecoveryBackend(self, verifier_failures=(ValueError,))
        lint = AsyncMock()

        result = await self.invoke(backend, lint=lint)

        self.assertEqual((result["status"], result["reason"]), ("error", "infrastructure_error"))
        self.assertIs(result["retryable"], False)
        self.assert_roles(backend, QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY)
        self.assertEqual(backend.opened, [("authoring", backend.attempts[0].sandbox),
                                          (BLIND_SOLVE, backend.attempts[2].sandbox),
                                          ("verification", backend.attempts[4].sandbox)])
        lint.assert_not_awaited()

    async def test_failing_audit_still_blocks_release_after_recovery(self):
        backend = RecoveryBackend(
            self, verdicts=("pass",) * 3, audits=("fail",) * 3,
            audit_owners=("construction", "construction"),
        )

        result = await self.invoke(backend)

        self.assertEqual((result["status"], result["reason"]), ("failed", "audit_attempts_exhausted"))
        self.assert_roles(
            backend,
            QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, VERIFY, AUDIT,
            BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT,
            BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT,
        )
        self.assert_verifier_retried_in_isolation(backend)
        self.assertFalse(backend.release.exists())

    async def test_recovery_does_not_bypass_lint(self):
        backend = RecoveryBackend(self)
        lint = AsyncMock(side_effect=ArtifactError("candidate failed fixture lint"))

        result = await self.invoke(backend, lint=lint)

        self.assertEqual((result["status"], result["reason"]), ("error", "stage_artifact_repair_exhausted"))
        self.assert_roles(backend, QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, VERIFY)
        from pipeline_runner.runtime.pipeline import ARTIFACT_REPAIR_LIMIT
        self.assertEqual(
            [entry[:2] for entry in backend.repairs],
            [(VERIFY, backend.attempts[-1].sandbox)] * ARTIFACT_REPAIR_LIMIT,
        )
        self.assert_verifier_retried_in_isolation(backend)
        self.assertEqual(lint.await_count, ARTIFACT_REPAIR_LIMIT + 1)
        self.assertFalse(backend.release.exists())

    async def test_audit_pass_with_wrong_digest_cannot_publish_after_recovery(self):
        backend = RecoveryBackend(self, bad_digest=True)

        result = await self.invoke(backend)

        self.assertEqual((result["status"], result["reason"]), ("error", "stage_artifact_repair_exhausted"))
        self.assertIs(result["retryable"], True)
        self.assertEqual(result["phase"], AUDIT)
        self.assert_roles(backend, QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, VERIFY, AUDIT)
        self.assert_verifier_retried_in_isolation(backend)
        self.assertFalse(backend.release.exists())
