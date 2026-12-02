import io
import re
import shutil
import tarfile
import tempfile
import unittest
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pipeline_runner.artifacts import ArtifactError, clean_release, read_json, release_digest, unpack, write_json
from pipeline_runner.pipeline import AUDIT, BUILD, CAPABILITIES, QUALIFY, VERIFY, Pipeline, _runs, stage_files
from pipeline_runner.runtime.pipeline import AUDIT_ASSETS, HARBOR_TEMPLATE


REGRESSIONS = [
    {"kind": kind, "status": "pass", "evidence": f"test {kind}"}
    for kind in ("positive", "negative")
]
FINDING = {"id": "boundary-rule", "issue": "Missing boundary rule",
           "evidence": "tests/test.sh", "action": "Clarify and retest"}


def package(path, *, user="analyst", separate="separate", difficulty="medium"):
    for folder in ("environment", "tests"):
        (path / folder).mkdir(parents=True, exist_ok=True)
    (path / "task.toml").write_text(
        f'schema_version = "1.4"\n[agent]\nuser = "{user}"\n'
        f'[verifier]\nenvironment_mode = "{separate}"\n[metadata]\ndifficulty = "{difficulty}"\n',
    )
    (path / "instruction.md").write_text("Calculate a sample mean.")
    (path / "environment/Dockerfile").write_text("FROM python:3.12-slim\n")
    (path / "tests/test.sh").write_text("#!/bin/bash\n")
    return ["task.toml", "instruction.md", "environment/Dockerfile", "tests/test.sh"]


def construction(outbox, status="ready"):
    record = {"status": status}
    if status == "ready":
        rows = []
        for i, (tier, minutes) in enumerate([("easy", 10), ("hard", 120)] + [("medium", 60)] * 8):
            cid = f"candidate-{i}"
            draft = outbox / "candidates" / cid
            package(draft / "task", difficulty=tier)
            write_json(draft / "task-spec.json", {"task_id": cid})
            rows.append({"id": cid, "difficulty": tier, "expert_minutes": minutes})
        record["candidates"] = rows
    else:
        record["findings"] = [FINDING]
    write_json(outbox / "construction.json", record)


async def regression_ok(candidate, verified, work_dir, *, previous=None):
    return {"verdict": "pass", "cases": []}


async def calibration_ok(candidate, work_dir):
    return {"verdict": "pass", "mean_reward": 0.5}


GATES = {"regression": regression_ok, "calibrate": calibration_ok}


def use_test_skills(test, capabilities=("x5-1",)):
    """Create synthetic skill files for testing staging without private inputs."""
    root = Path(test.enterContext(tempfile.TemporaryDirectory()))
    (root / "shared").mkdir()
    (root / "shared/harbor-authoring.md").write_text("# Test-only Harbor guide\n")
    for capability in capabilities:
        references = root / capability / "references"
        references.mkdir(parents=True)
        (references / "example.md").write_text("# Synthetic test reference\n")
        for role in (QUALIFY, BUILD, VERIFY, AUDIT):
            name = f"{capability}-{role}"
            skill = root / capability / name / "SKILL.md"
            skill.parent.mkdir()
            skill.write_text(
                f"---\nname: {name}\ndescription: Test fixture only\n---\n"
                "See [example](../references/example.md).\n"
            )
    test.enterContext(patch("pipeline_runner.runtime.pipeline.skills_directory", return_value=root))
    return root


class FakeStage:
    can_repair = False

    def __init__(self, backend, role, ref):
        self.backend = backend
        self.role = role
        self.id = ref

    async def run(self, request, outbox, prompt, **kwargs):
        inbox = request / "inbox"
        self.backend.calls.append((self.role, self.id, sorted(p.name for p in inbox.iterdir())))
        self.backend.assertions[self.role](request)
        outbox.mkdir()
        self.outbox = outbox
        self.can_repair = True
        if self.role == QUALIFY:
            write_json(outbox / "qualification.json", {
                "decision": self.backend.decision, "direction": self.backend.direction,
                "sources": [{"locator": "paper.txt"}], "reference_route": "sum and divide",
            })
        if self.role == BUILD:
            status = self.backend.build_statuses.popleft() if self.backend.build_statuses else "ready"
            construction(outbox, status)
        if self.role == VERIFY:
            self.backend.test.assertFalse((inbox / "draft/candidates/candidate-0").exists())
            self.backend.test.assertEqual(
                len(read_json(inbox / "draft/construction.json")["candidates"]), 9,
            )
            verdict = self.backend.verdicts.popleft()
            write_json(outbox / "verification.json", {
                "verdict": verdict, "findings": [FINDING] if verdict != "pass" else [],
                "cases": REGRESSIONS, "selected_candidate_id": "candidate-2",
            })
            if verdict == "pass":
                write_json(outbox / "scoring-plan.json", {"task_id": "example"})
                files = package(outbox / "task", separate=self.backend.verifier_mode)
                (outbox / "task" / "scratch.log").write_text("must not leave original sandbox")
                write_json(outbox / "release-files.json", {"files": files})
        if self.role == AUDIT:
            self.backend.test.assertIn("/x5-release-review", prompt)
            self.backend.test.assertIn("outbox/audit-error.json", prompt)
            self.backend.test.assertIn("not as a revision round", prompt)
            self.backend.test.assertTrue({"task", "regression-report.json", "harbor-authoring.md"} <=
                                         {p.name for p in inbox.iterdir()})
            self.backend.test.assertFalse((inbox / "task/scratch.log").exists())
            digest = release_digest(inbox / "task")
            self.backend.test.assertIn(digest, prompt)
            if self.backend.audit_error:
                write_json(outbox / "audit-error.json", {
                    "reason": self.backend.audit_error, "retryable": True,
                })
                return
            verdict = self.backend.audits.popleft()
            feedback = inbox / "audit-feedback.json"
            write_json(outbox / "hack-audit.json", {
                "verdict": verdict,
                "package_sha256": digest if not self.backend.bad_digest else "incorrect",
                "cases": REGRESSIONS if self.backend.audit_runs else [],
                "unverified": [] if self.backend.audit_runs else ["runner report"],
                "findings": [FINDING] if verdict != "pass" else [],
                "resolved_findings": [{"id": f["id"], "evidence": "Reviewed current package."}
                                      for f in read_json(feedback)["findings"]] if feedback.exists() else [],
            })

    async def repair(self, outbox, feedback, **kwargs):
        self.backend.test.assertTrue(self.can_repair)
        self.backend.test.assertNotIn(self.id, {sid for _, sid in self.backend.closed})
        self.backend.repairs.append((self.role, self.id, feedback))
        shutil.copytree(self.outbox, outbox)
        self.outbox = outbox
        self.backend.repair_response(self.role, outbox, feedback)


class FakeAuthoring:
    def __init__(self, backend, sid):
        self.backend = backend
        self.id = sid

    def stage(self, role, **kwargs):
        return FakeStage(self.backend, role, self.id)


class FakeBackend:
    def __init__(self, test, *, decision="accept", verdicts=("pass",), audits=("pass",),
                 bad_digest=False, audit_runs=True, audit_error=None, verifier_mode="separate",
                 direction="calculate a mean", build_statuses=()):
        self.test = test
        self.decision = decision
        self.direction = direction
        self.verdicts, self.audits = deque(verdicts), deque(audits)
        self.build_statuses = deque(build_statuses)
        self.bad_digest, self.audit_runs, self.audit_error = bad_digest, audit_runs, audit_error
        self.verifier_mode = verifier_mode
        self.calls, self.opened, self.closed = [], [], []
        self.repairs = []
        self.repair_response = lambda *_: None
        self.assertions = dict.fromkeys((QUALIFY, BUILD, VERIFY, AUDIT), lambda _: None)

    @asynccontextmanager
    async def authoring_session(self, private):
        sid = f"vm-{len(self.opened)}"
        self.opened.append(("authoring", sid))
        try:
            yield FakeAuthoring(self, sid)
        finally:
            self.closed.append(("authoring", sid))

    @asynccontextmanager
    async def session(self, role, private):
        sid = f"vm-{len(self.opened)}"
        self.opened.append((role, sid))
        try:
            yield FakeStage(self, role, sid)
        finally:
            self.closed.append((role, sid))

    def verification_session(self, private):
        return self.session(VERIFY, private)


class PipelineTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        use_test_skills(self)

    async def invoke(self, backend, **gates):
        stack = tempfile.TemporaryDirectory()
        self.addCleanup(stack.cleanup)
        path = Path(stack.name)
        paper = path / "paper"
        paper.mkdir()
        (paper / "paper.txt").write_text("A harmless synthetic bench fixture.")
        output = path / "output"

        async def lint(candidate):
            self.assertTrue((candidate / "task.toml").is_file())

        result = await Pipeline(backend, lint, **(GATES | gates)).run(
            capability="x5-1", paper_id="fixture", paper=paper, run_dir=output,
        )
        self.assertCountEqual(backend.opened, backend.closed)
        self.assertEqual((output / "task").exists(), result["status"] == "passed")
        return result, output

    async def test_qualification_stop(self):
        backend = FakeBackend(self, decision="reject")
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "qualification_reject")
        self.assertEqual([x[0] for x in backend.calls], [QUALIFY])
        self.assertEqual([role for role, _ in backend.opened], ["authoring"])
        self.assertEqual(backend.opened, backend.closed)
        self.assertFalse(backend.repairs)

    async def test_scoped_accept_routes_without_a_third_decision(self):
        backend = FakeBackend(self, direction={
            "summary": "Calculate the mean for the observed subset only",
            "limits": "Missing covariates rule out adjusted comparisons",
        })
        result, _ = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(backend.calls[0][0], QUALIFY)
        self.assertFalse(backend.repairs)

    async def test_old_qualification_block_requires_explicit_agent_reclassification(self):
        for decision in ("accept", "reject"):
            with self.subTest(decision=decision):
                backend = FakeBackend(self, decision="blocked")

                def repair(role, outbox, feedback):
                    self.assertEqual(role, QUALIFY)
                    self.assertIn("expected accept or reject", feedback)
                    write_json(outbox / "qualification.json", {"decision": decision})

                backend.repair_response = repair
                result, _ = await self.invoke(backend)
                self.assertEqual(result["reason"], "qualification_reject" if decision == "reject" else "audit_passed")
                self.assertEqual(len(backend.repairs), 1)
                self.assertEqual(backend.repairs[0][:2], backend.calls[0][:2])

    async def test_build_and_verifier_share_one_template(self):
        backend = FakeBackend(self)
        template = HARBOR_TEMPLATE.read_bytes()

        def assert_template(request):
            self.assertEqual((request / "inbox/harbor-task.toml").read_bytes(), template)

        backend.assertions[BUILD] = backend.assertions[VERIFY] = assert_template
        result, _ = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertNotIn("harbor-task.toml", backend.calls[0][2])
        self.assertTrue(all("fixtures.example.json" not in inputs for _, _, inputs in backend.calls))
        self.assertEqual(backend.calls[-1][2], ["harbor-authoring.md", "regression-report.json", "task"])

    async def test_invalid_construction_is_not_forwarded(self):
        class MinimalStage(FakeStage):
            async def run(self, request, outbox, prompt):
                await super().run(request, outbox, prompt)
                if self.role == QUALIFY:
                    write_json(outbox / "qualification.json", {"decision": "accept"})
                elif self.role == BUILD:
                    dockerfile = outbox / "candidates/candidate-2/task/environment/Dockerfile"
                    dockerfile.write_text(dockerfile.read_text() + "COPY environment/data/ /app/data/\n")
                elif self.role == VERIFY:
                    self.backend.test.assertIn('{"files":["task.toml"', prompt)
                    self.backend.test.assertIn("not objects or hashes", prompt)
                    self.backend.test.assertFalse((request / "inbox/draft/task-spec.json").exists())

        class Authoring(FakeAuthoring):
            def stage(self, role, **kwargs):
                return MinimalStage(self.backend, role, self.id)

        backend = FakeBackend(self, verdicts=("revise",) * 3)

        @asynccontextmanager
        async def authoring_session(private):
            yield Authoring(backend, "fixture-vm")

        backend.authoring_session = authoring_session
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "stage_artifact_repair_exhausted")
        self.assertIn("Remove the leading environment/", result["detail"])
        self.assertEqual([role for role, *_ in backend.calls], [QUALIFY, BUILD])

    async def test_inner_retry_limit(self):
        backend = FakeBackend(self, verdicts=("revise",) * 3)
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "verification_attempts_exhausted")
        self.assertEqual([x[0] for x in backend.calls], [QUALIFY, BUILD, VERIFY, BUILD, VERIFY, BUILD, VERIFY])
        builder = [x for x in backend.calls if x[0] == BUILD]
        self.assertEqual(len({x[1] for x in builder}), 1)
        self.assertIn("feedback.json", builder[1][2])
        self.assertEqual(len({x[1] for x in backend.calls if x[0] == VERIFY}), 3)
        self.assertNotIn(backend.opened[0][1], {x[1] for x in backend.calls if x[0] == VERIFY})
        self.assertFalse(backend.repairs)

    async def test_construction_and_verification_format_errors_repair_on_the_same_stage(self):
        class InvalidHandoff(FakeStage):
            async def run(self, request, outbox, prompt, **kwargs):
                await super().run(request, outbox, prompt, **kwargs)
                if self.role == BUILD:
                    (outbox / "construction.json").write_text("{")
                elif self.role == VERIFY:
                    write_json(outbox / "verification.json", {"decision": "pass"})
                    self.backend.test.assertIn("top-level cases array", prompt)

        class Authoring(FakeAuthoring):
            def stage(self, role, **kwargs):
                return InvalidHandoff(self.backend, role, self.id)

        backend = FakeBackend(self)

        @asynccontextmanager
        async def authoring_session(private):
            async with FakeBackend.authoring_session(backend, private) as value:
                yield Authoring(backend, value.id)

        def repair(role, outbox, feedback):
            if role == BUILD:
                self.assertIn("Invalid JSON record: construction.json", feedback)
                construction(outbox)
            elif "missing verdict" in feedback:
                write_json(outbox / "verification.json", {"verdict": "pass"})
            else:
                self.assertIn("Missing scoring regression cases", feedback)
                write_json(outbox / "verification.json", {
                    "verdict": "pass", "cases": REGRESSIONS, "selected_candidate_id": "candidate-2",
                })

        backend.authoring_session = authoring_session
        @asynccontextmanager
        async def verification_session(private):
            async with backend.session(VERIFY, private) as stage:
                yield InvalidHandoff(backend, VERIFY, stage.id)

        backend.verification_session = verification_session
        backend.repair_response = repair
        result, output = await self.invoke(backend)
        self.assertEqual(result["reason"], "audit_passed")
        self.assertEqual([call[0] for call in backend.calls], [QUALIFY, BUILD, VERIFY, AUDIT])
        self.assertEqual([entry[:2] for entry in backend.repairs],
                         [backend.calls[i][:2] for i in (1, 2, 2)])
        attempt = output / "private/round-1/attempt-1"
        verify = attempt / "verifier"
        self.assertFalse((attempt.parent / "attempt-2").exists())
        self.assertEqual(read_json(verify / "response-initial/verification.json"), {"decision": "pass"})
        self.assertEqual(read_json(verify / "response/verification.json")["cases"], REGRESSIONS)
        self.assertEqual(read_json(attempt / ".verifier.complete.json")["sha256"],
                         release_digest(verify / "response"))

    async def test_only_post_turn_export_artifact_errors_are_given_to_agent(self):
        for ended in (False, True):
            with self.subTest(ended=ended):
                root = Path(self.enterContext(tempfile.TemporaryDirectory()))
                request_input = root / "paper"
                request_input.mkdir()
                target = root / "qualification"
                sandbox = AsyncMock()
                sandbox.can_repair = ended
                sandbox.run.side_effect = ArtifactError("Invalid stage archive")

                async def repair(outbox, feedback):
                    self.assertIn("Invalid stage archive", feedback)
                    outbox.mkdir()
                    write_json(outbox / "qualification.json", {"decision": "reject"})

                sandbox.repair.side_effect = repair
                runner = Pipeline(object(), AsyncMock())

                async def validate(outbox):
                    return read_json(outbox / "qualification.json")["decision"]

                run = runner._execute_stage(
                    sandbox, target, "x5-1", QUALIFY, "fixture", {"paper": request_input},
                    None, None, None, validate=validate,
                )
                if not ended:
                    with self.assertRaisesRegex(ArtifactError, "Invalid stage archive"):
                        await run
                    sandbox.repair.assert_not_awaited()
                else:
                    response, decision = await run
                    self.assertEqual((response, decision), (target / "response", "reject"))
                    sandbox.repair.assert_awaited_once()

    async def test_audit_format_repair_can_pass_without_new_review_sandbox(self):
        backend = FakeBackend(self, bad_digest=True)

        def repair(role, outbox, feedback):
            self.assertEqual(role, AUDIT)
            self.assertIn("package_sha256", feedback)
            record = outbox / "hack-audit.json"
            write_json(record, dict(read_json(record),
                                    package_sha256=release_digest(outbox.parent / "request/inbox/task")))

        backend.repair_response = repair
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "audit_passed")
        self.assertEqual(result["outer"], 1)
        self.assertEqual([role for role, _ in backend.opened], ["authoring", VERIFY, AUDIT])
        self.assertEqual([x[:2] for x in backend.repairs], [backend.calls[-1][:2]])

    async def test_unavailable_session_is_not_reported_as_business_failure(self):
        class NoSession(FakeStage):
            async def run(self, request, outbox, prompt, **kwargs):
                await super().run(request, outbox, prompt, **kwargs)
                self.can_repair = False

        class Authoring(FakeAuthoring):
            def stage(self, role, **kwargs):
                return NoSession(self.backend, role, self.id)

        backend = FakeBackend(self, decision="blocked")

        @asynccontextmanager
        async def authoring_session(private):
            async with FakeBackend.authoring_session(backend, private) as value:
                yield Authoring(backend, value.id)

        backend.authoring_session = authoring_session
        result, output = await self.invoke(backend)
        self.assertEqual((result["status"], result["reason"]), ("error", "stage_artifact_repair_unavailable"))
        self.assertEqual(result["artifact_repairs"], 0)
        self.assertFalse(backend.repairs)
        self.assertFalse((output / "private/.qualification.complete.json").exists())

    async def test_audit_feedback_reaches_both_agents_with_isolated_verification(self):
        backend = FakeBackend(self, verdicts=("revise", "pass", "pass", "pass"),
                              audits=("fail", "fail", "pass"))
        result, output = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["outer"], 3)
        self.assertEqual(release_digest(output / "task"), result["package_sha256"])
        self.assertEqual(len({x[1] for x in backend.calls if x[0] == AUDIT}), 3)
        authoring = {x[1] for x in backend.calls if x[0] in (QUALIFY, BUILD)}
        self.assertEqual(len(authoring), 1)
        self.assertTrue(authoring.isdisjoint({x[1] for x in backend.calls if x[0] == AUDIT}))
        for role in (BUILD, VERIFY):
            calls = [x for x in backend.calls if x[0] == role]
            self.assertEqual(len({x[1] for x in calls}), 1 if role == BUILD else len(calls))
            self.assertEqual(sum("audit-feedback.json" in x[2] for x in calls), 2)

    async def test_audit_retry_limit(self):
        backend = FakeBackend(self, verdicts=("pass",) * 3, audits=("fail",) * 3)
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "audit_attempts_exhausted")
        self.assertEqual(sum(x[0] == AUDIT for x in backend.calls), 3)
        self.assertEqual(len({x[1] for x in backend.calls if x[0] in (QUALIFY, BUILD)}), 1)
        self.assertEqual(len({x[1] for x in backend.calls if x[0] == AUDIT}), 3)

    async def test_calibration_feedback_reenters_construction_and_only_then_publishes(self):
        backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("pass", "pass"))
        check = AsyncMock(side_effect=[{"verdict": "fail", "mean_reward": 1.0},
                                       {"verdict": "pass", "mean_reward": 0.5}])
        seen = []

        def feedback(request):
            path = request / "inbox/calibration-feedback.json"
            if path.exists():
                seen.append(read_json(path))

        backend.assertions[BUILD] = backend.assertions[VERIFY] = feedback
        result, output = await self.invoke(backend, calibrate=check)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["calibration_round"], 2)
        self.assertEqual(check.await_count, 2)
        self.assertEqual([record["mean_reward"] for record in seen], [1.0, 1.0])
        self.assertIn("previous-calibrated-task", [x[2] for x in backend.calls if x[0] == BUILD][1])
        self.assertTrue((output / "private/calibration-2/.calibration.complete.json").exists())
        self.assertEqual([x[0] for x in backend.calls], [QUALIFY, BUILD, VERIFY, AUDIT, BUILD, VERIFY, AUDIT])

    async def test_three_nested_limits_allow_at_most_twenty_seven_constructions(self):
        backend = FakeBackend(self, verdicts=("revise", "revise", "pass") * 9,
                              audits=("fail", "fail", "pass") * 3)
        check = AsyncMock(return_value={"verdict": "fail", "mean_reward": 1.0})
        result, _ = await self.invoke(backend, calibrate=check)
        self.assertEqual(result["reason"], "difficulty_attempts_exhausted")
        self.assertEqual(sum(x[0] == BUILD for x in backend.calls), 27)
        self.assertEqual(sum(x[0] == VERIFY for x in backend.calls), 27)
        self.assertEqual(sum(x[0] == AUDIT for x in backend.calls), 9)
        self.assertEqual(check.await_count, 3)

    async def test_previous_machine_case_cannot_disappear_from_next_report(self):
        backend = FakeBackend(self, verdicts=("pass",) * 3)
        report = AsyncMock(side_effect=[
            {"verdict": "fail", "findings": [{**FINDING, "case_id": "wrong"}],
             "cases": [{"id": "wrong", "status": "fail"}]},
            {"verdict": "pass", "cases": []},
            {"verdict": "pass", "cases": [{"id": "wrong", "status": "pass"}]},
        ])
        result, _ = await self.invoke(backend, regression=report)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["outer"], 3)
        self.assertEqual(sum(x[0] == AUDIT for x in backend.calls), 1)

    async def test_audit_pass_cannot_ignore_an_outstanding_finding(self):
        class ForgetfulAudit(FakeStage):
            async def run(self, request, outbox, prompt, **kwargs):
                await super().run(request, outbox, prompt, **kwargs)
                path = outbox / "hack-audit.json"
                audit = read_json(path)
                audit.pop("resolved_findings")
                write_json(path, audit)

        backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("fail", "pass"))
        original = backend.session

        @asynccontextmanager
        async def session(role, private):
            async with original(role, private) as stage:
                yield ForgetfulAudit(backend, role, stage.id) if role == AUDIT else stage

        backend.session = session
        check = AsyncMock()
        result, _ = await self.invoke(backend, calibrate=check)
        self.assertEqual(result["reason"], "stage_artifact_repair_exhausted")
        self.assertIn("resolved_findings", result["detail"])
        check.assert_not_called()

    async def test_audit_incomplete_is_a_retryable_stage_error_not_a_verdict(self):
        cases = (
            {"bad_digest": True},
            {"audit_runs": False},
            {"audits": ("static_only",)},
            {"audits": ("blocked",)},
            {"audit_error": "workflow_unavailable"},
        )
        for options in cases:
            with self.subTest(**options):
                backend = FakeBackend(self, **options)
                result, output = await self.invoke(backend)
                self.assertEqual(result["status"], "error")
                self.assertIs(result["retryable"], True)
                if "audit_error" in options:
                    self.assertEqual(result["reason"], "audit_stage_error")
                    self.assertEqual(result["outer"], 1)
                    self.assertEqual(result["audit_error"]["reason"], "workflow_unavailable")
                    self.assertFalse(backend.repairs)
                else:
                    self.assertEqual(result["reason"], "stage_artifact_repair_exhausted")
                    self.assertEqual(result["phase"], AUDIT)
                    self.assertEqual(result["artifact_repairs"], 2)
                    self.assertEqual([x[:2] for x in backend.repairs], [backend.calls[-1][:2]] * 2)
                self.assertEqual([x[0] for x in backend.calls], [QUALIFY, BUILD, VERIFY, AUDIT])
                self.assertFalse((output / "task").exists())
                self.assertFalse((output / "private/round-1/.audit.complete.json").exists())
                self.assertEqual(sum(1 for path in (output / "private").rglob("response")), 4)

    async def test_explicit_failure_is_terminal_without_repair(self):
        for role, options, reason, calls in (
            (BUILD, {"build_statuses": ("fail",)}, "construction_failed", [QUALIFY, BUILD]),
            (VERIFY, {"verdicts": ("fail",)}, "verifier_failed", [QUALIFY, BUILD, VERIFY]),
        ):
            with self.subTest(role=role):
                backend = FakeBackend(self, **options)
                result, _ = await self.invoke(backend)
                self.assertEqual((result["status"], result["reason"]), ("failed", reason))
                self.assertEqual([call[0] for call in backend.calls], calls)
                self.assertFalse(backend.repairs)

    async def test_legacy_block_requires_same_session_format_repair(self):
        for role, options, filename, field, reason in (
            (BUILD, {"build_statuses": ("blocked",)}, "construction.json", "status", "construction_failed"),
            (VERIFY, {"verdicts": ("blocked",)}, "verification.json", "verdict", "verifier_failed"),
        ):
            with self.subTest(role=role):
                backend = FakeBackend(self, **options)

                def repair(actual_role, outbox, feedback):
                    self.assertEqual(actual_role, role)
                    self.assertIn(filename, feedback)
                    self.assertIn("revise | fail", feedback)
                    write_json(outbox / filename, {field: "fail", "findings": [FINDING]})

                backend.repair_response = repair
                result, _ = await self.invoke(backend)
                self.assertEqual((result["status"], result["reason"]), ("failed", reason))
                self.assertEqual([entry[:2] for entry in backend.repairs], [backend.calls[-1][:2]])
                self.assertEqual(result["inner"], 1)

    async def test_construction_revision_receives_findings_on_next_attempt(self):
        backend = FakeBackend(self, build_statuses=("revise", "ready"))
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "audit_passed")
        self.assertEqual([call[0] for call in backend.calls], [QUALIFY, BUILD, BUILD, VERIFY, AUDIT])
        self.assertIn("feedback.json", backend.calls[2][2])
        self.assertFalse(backend.repairs)

    async def test_shared_verifier_rejected_before_audit(self):
        backend = FakeBackend(self, verifier_mode="shared")
        result, output = await self.invoke(backend)
        self.assertEqual(result["reason"], "stage_artifact_repair_exhausted")
        self.assertEqual([x[:2] for x in backend.repairs], [backend.calls[-1][:2]] * 2)
        self.assertFalse((output / "private/round-1/attempt-1/.verifier.complete.json").exists())
        self.assertTrue(all(x[0] != AUDIT for x in backend.calls))
        self.assertEqual(len({x[1] for x in backend.calls}), 2)

    async def test_renamed_transcript_never_reaches_audit(self):
        class LeakyStage(FakeStage):
            async def run(self, request, outbox, prompt):
                await super().run(request, outbox, prompt)
                if self.role == VERIFY:
                    name = "environment/data.jsonl"
                    write_json(outbox / "task" / name, {
                        "sessionId": "fixture", "uuid": "sample", "type": "assistant",
                        "message": {"content": "synthetic fixture"},
                    })
                    manifest = outbox / "release-files.json"
                    write_json(manifest, {"files": [*package(outbox / "task"), name]})

        backend = FakeBackend(self)

        @asynccontextmanager
        async def verification_session(private):
            async with backend.session(VERIFY, private) as stage:
                yield LeakyStage(backend, VERIFY, stage.id)

        backend.verification_session = verification_session
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "stage_artifact_repair_exhausted")
        self.assertNotIn(AUDIT, [role for role, _, _ in backend.calls])
        self.assertIn("agent execution transcript", backend.repairs[0][2])

    async def test_audit_handoff_rejects_extra_inputs_before_running(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        sandbox = AsyncMock()
        pipeline = Pipeline(object(), AsyncMock())
        target = root / "audit"
        with self.assertRaisesRegex(ArtifactError, "cleaned candidate"):
            await pipeline._execute_stage(
                sandbox, target, "x5-1", AUDIT, "fixture",
                {"task": root / "candidate", "history": root / "trace.jsonl"},
                1, None, "a" * 64,
            )
        self.assertFalse(target.exists())
        sandbox.run.assert_not_awaited()

    async def test_missing_private_skills_fails_before_creating_run(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        backend = FakeBackend(self)
        runner = Pipeline(backend, AsyncMock(), skills_dir=root / "missing")
        with self.assertRaisesRegex(ArtifactError, "Supply an authorized skills directory"):
            await runner.run(
                capability="x5-1", paper=root / "paper", paper_id="fixture", run_dir=root / "run",
            )
        self.assertFalse((root / "run").exists())
        self.assertEqual(backend.opened, [])


class RegressionEvidenceTest(unittest.TestCase):
    def test_structured_evidence_accepted(self):
        _runs({"cases": [
            {"kind": "positive", "status": "pass",
             "evidence": {"command": "answer.sh", "observed": "exit 0; reward 1.0"}},
            {"kind": "negative", "status": "pass", "evidence": "exit 1; reward 0.4"},
        ]})

    def test_empty_evidence_rejected(self):
        with self.assertRaises(ArtifactError):
            _runs({"cases": [
                {"kind": "positive", "status": "pass", "evidence": {}},
                {"kind": "negative", "status": "pass", "evidence": ""},
            ]})


class LayoutAndTransferTest(unittest.TestCase):
    def test_stage_installs_one_skill_and_all_relative_references(self):
        root = use_test_skills(self, CAPABILITIES)
        for capability in CAPABILITIES:
            for role in (QUALIFY, BUILD, VERIFY, AUDIT):
                with self.subTest(capability=capability, role=role), tempfile.TemporaryDirectory() as td:
                    target = Path(td)
                    name = stage_files(capability, role, target)
                    skills = target / ".claude/skills"
                    paths = list(skills.rglob("SKILL.md"))
                    self.assertEqual(paths, [skills / name / "SKILL.md"])
                    self.assertTrue(
                        (target / ".claude/workflows/x5-release-review.js").exists() == (role == AUDIT)
                    )
                    self.assertTrue(
                        (target / ".claude/agents/x5-release-inspector.md").exists() == (role == AUDIT)
                    )
                    self.assertEqual(list((skills / "references").glob("*.md")),
                                     [skills / "references/example.md"])
                    self.assertFalse((target / "task-cases").exists())
                    text = paths[0].read_text()
                    self.assertEqual(text, (root / capability / name / "SKILL.md").read_text())
                    self.assertTrue(text.startswith(f"---\nname: {name}\ndescription:"))
                    for link in re.findall(r"\]\(([^)#]+\.md)(?:#[^)]*)?\)", text):
                        if "://" not in link:
                            self.assertTrue((paths[0].parent / link).is_file(), link)

    def test_release_review_splits_subagents_and_caps_their_output(self):
        text = (AUDIT_ASSETS / "workflows/x5-release-review.js").read_text()
        self.assertEqual(text.count("agentType: 'x5-release-inspector'"), 4)
        self.assertEqual(text.count("() => agent("), 4)
        self.assertIn("at most 5 findings", text)
        self.assertIn("under 180 words", text)
        self.assertIn("Do not write a verdict", text)
        self.assertNotIn("record blocked", text)

    def test_transfer_refuses_non_regular_or_invalid_entries(self):
        with tempfile.TemporaryDirectory() as td:
            for i, (name, kind) in enumerate((("../outside", tarfile.REGTYPE), ("file", tarfile.SYMTYPE))):
                buf = io.BytesIO()
                with tarfile.open(fileobj=buf, mode="w") as tar:
                    item = tarfile.TarInfo(name=name)
                    item.type = kind
                    tar.addfile(item)
                with self.assertRaises(ArtifactError):
                    unpack(buf.getvalue(), Path(td) / str(i))
            self.assertFalse((Path(td) / "outside").exists())

    def test_unpack_accepts_gzip_archive(self):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tar:
            payload = b"gzip trace fixture"
            item = tarfile.TarInfo(name="sessions/projects/-app/session.jsonl")
            item.size = len(payload)
            tar.addfile(item, io.BytesIO(payload))
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "native"
            unpack(buf.getvalue(), root)
            self.assertEqual(
                (root / "sessions/projects/-app/session.jsonl").read_bytes(), payload,
            )

    def test_release_refuses_credential_even_at_allowed_path(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            files = package(root / "task")
            (root / "task/environment/observations.csv").write_text("test-credential-fixture")
            files.append("environment/observations.csv")
            write_json(root / "release-files.json", {"files": files})
            with patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-credential-fixture"}):
                with self.assertRaisesRegex(ArtifactError, "runtime credentials"):
                    clean_release(root, root / "candidate")
            self.assertFalse((root / "candidate").exists())
