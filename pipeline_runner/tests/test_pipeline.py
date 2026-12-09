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
from pipeline_runner.pipeline import (
    AUDIT, BLIND_SOLVE, BUILD, CAPABILITIES, QUALIFY, RECONCILE, REPO, VERIFY,
    Pipeline, _runs, stage_files,
)
from pipeline_runner.runtime.candidates import CANDIDATE_COUNT, validate_assessments, validate_candidates
from pipeline_runner.runtime.pipeline import (
    ARTIFACT_REPAIR_LIMIT, AUDIT_ASSETS, CONSTRUCTION_CONTRACT, HARBOR_DOCKERFILE, HARBOR_TEMPLATE,
    INSTRUCTIONS, PACKAGING_RHA_CONTRACT, RECONCILE_CONTRACT,
)

CANONICAL_DOCKERFILE = HARBOR_DOCKERFILE.read_text(encoding="utf-8")

REGRESSIONS = [
    {"kind": kind, "status": "pass", "evidence": f"test {kind}"}
    for kind in ("positive", "negative")
]
FINDING = {"id": "boundary-rule", "owner": "verifier", "issue": "Missing boundary rule",
           "evidence": "tests/test.sh", "action": "Clarify and retest"}
CANDIDATE_ASSESSMENTS = [
    {"id": f"candidate-{i}", "difficulty_score": 8 if i == 1 else 6,
     "solvable": True, "rationale": "Fixture assessment"}
    for i in range(CANDIDATE_COUNT)
]


def package(path, *, user="analyst", separate="separate", difficulty="hard", include_data=True):
    for folder in ("environment", "tests"):
        (path / folder).mkdir(parents=True, exist_ok=True)
    if include_data:
        (path / "environment/data").mkdir(parents=True, exist_ok=True)
        (path / "environment/data/input.csv").write_text("x\n1\n2\n", encoding="utf-8")
    (path / "task.toml").write_text(
        f'schema_version = "1.4"\nartifacts = ["/app/answer.json"]\n'
        f'[agent]\nuser = "{user}"\n'
        f'[verifier]\nenvironment_mode = "{separate}"\n[metadata]\ndifficulty = "{difficulty}"\n',
        encoding="utf-8",
    )
    (path / "instruction.md").write_text("Calculate a sample mean from /app/data/input.csv.", encoding="utf-8")
    (path / "environment/Dockerfile").write_text(CANONICAL_DOCKERFILE, encoding="utf-8")
    (path / "tests/test.sh").write_text("#!/bin/bash\n", encoding="utf-8")
    files = ["task.toml", "instruction.md", "environment/Dockerfile", "tests/test.sh"]
    if include_data:
        files.append("environment/data/input.csv")
    return files


def construction(outbox, status="ready"):
    record = {"status": status}
    if status == "ready":
        rows = []
        for i in range(CANDIDATE_COUNT):
            cid = f"candidate-{i}"
            draft = outbox / "candidates" / cid
            (draft / "data").mkdir(parents=True, exist_ok=True)
            (draft / "instruction.md").write_text("Calculate a sample mean from /app/data/input.csv.", encoding="utf-8")
            (draft / "data/input.csv").write_text("x\n1\n2\n", encoding="utf-8")
            write_json(draft / "task-spec.json", {"task_id": cid, "answer_artifacts": ["/app/answer.json"]})
            rows.append({"id": cid, "difficulty": "hard", "expert_minutes": 20 + 5 * i})
        record["candidates"] = rows
    else:
        record["findings"] = [FINDING]
    write_json(outbox / "construction.json", record)


def write_blind_solve(outbox, cids):
    rows = []
    for cid in cids:
        cdir = outbox / "candidates" / cid
        (cdir / "answer/app").mkdir(parents=True)
        (cdir / "solve.py").write_text("print('ok')\n", encoding="utf-8")
        write_json(cdir / "answer/app/answer.json", {"mean": 1.5})
        rows.append({"id": cid, "status": "solved", "computed_summary": "mean=1.5", "ambiguities": []})
    write_json(outbox / "blind-report.json", {"candidates": rows})


def write_reconcile(outbox, verdict="ready", selected="candidate-1", assessments=None, instruction=None):
    if verdict != "ready":
        record = {"verdict": verdict, "findings": [FINDING]}
        if assessments is not None:
            record["candidate_assessments"] = assessments
        write_json(outbox / "reconcile.json", record)
        return
    write_json(outbox / "reconcile.json", {
        "verdict": "ready",
        "selected_candidate_id": selected,
        "difficulty": "hard",
        "answer_artifacts": ["/app/answer.json"],
        "extra_pip_packages": [],
        "extra_apt_packages": [],
        "candidate_assessments": assessments if assessments is not None else CANDIDATE_ASSESSMENTS,
        "reconciliation_summary": "Blind solve and reference agree.",
    })
    (outbox / "instruction.md").write_text(
        instruction or "Calculate a sample mean from /app/data/input.csv.", encoding="utf-8",
    )
    (outbox / "data").mkdir(parents=True, exist_ok=True)
    (outbox / "data/input.csv").write_text("x\n1\n2\n", encoding="utf-8")
    write_json(outbox / "reference.json", {"mean": 1.5})
    write_json(outbox / "scoring-blueprint.json", {"components": [{"id": "science", "weight": 1.0}]})
    (outbox / "solve.py").write_text("print('ok')\n", encoding="utf-8")
    (outbox / "oracle/app").mkdir(parents=True, exist_ok=True)
    write_json(outbox / "oracle/app/answer.json", {"mean": 1.5})


async def regression_ok(candidate, verified, work_dir, *, previous=None):
    return {"verdict": "pass", "cases": []}


async def calibration_ok(candidate, work_dir):
    return {"verdict": "pass", "mean_reward": 0.5}


GATES = {"regression": regression_ok, "calibrate": calibration_ok}


def use_test_skills(test, capabilities=("x5-1",)):
    """Create synthetic skill files for testing staging without private inputs."""
    root = Path(test.enterContext(tempfile.TemporaryDirectory()))
    (root / "shared").mkdir()
    for name in (CONSTRUCTION_CONTRACT, RECONCILE_CONTRACT, PACKAGING_RHA_CONTRACT):
        (root / name).write_text(f"# Test-only {name.name}\n", encoding="utf-8")
    for capability in capabilities:
        references = root / capability / "references"
        references.mkdir(parents=True)
        (references / f"{capability}-delivery-contract.md").write_text("# Synthetic contract\n", encoding="utf-8")
        (references / f"{capability}-task-examples.md").write_text("# Synthetic examples\n", encoding="utf-8")
        for role in (QUALIFY, BUILD, VERIFY, AUDIT):
            name = f"{capability}-{role}"
            skill = root / capability / name / "SKILL.md"
            skill.parent.mkdir()
            extra = "\n## Capability-specific review\n- Check synthetic fixture rule.\n" if role == AUDIT else ""
            skill.write_text(
                f"---\nname: {name}\ndescription: Test fixture only\n---\n"
                f"See [contract](../references/{capability}-delivery-contract.md).\n{extra}",
                encoding="utf-8",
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
        if self.role == BLIND_SOLVE:
            self.backend.test.assertFalse((inbox / "paper").exists())
            self.backend.test.assertFalse((inbox / "task-external").exists())
            self.backend.test.assertFalse(any(inbox.rglob("task-spec.json")))
            cids = [c["id"] for c in read_json(inbox / "candidates.json")["candidates"]]
            write_blind_solve(outbox, cids)
        if self.role == RECONCILE:
            self.backend.test.assertTrue((inbox / "draft/candidates/candidate-0/task-spec.json").is_file())
            self.backend.test.assertTrue((inbox / "blind-solve/blind-report.json").is_file())
            self.backend.test.assertTrue((inbox / "reconcile-contract.md").is_file())
            verdict = self.backend.reconcile_verdicts.popleft() if self.backend.reconcile_verdicts else "ready"
            write_reconcile(outbox, verdict=verdict)
        if self.role == VERIFY:
            self.backend.test.assertNotIn("/x5-verifier-blind-solve", prompt)
            self.backend.test.assertIn("packaging-and-rha-contract.md", prompt)
            self.backend.test.assertIn("Apply these capability-specific hackCheck criteria", prompt)
            self.backend.test.assertTrue((inbox / "reconciled/reconcile.json").is_file())
            self.backend.test.assertTrue((inbox / "reconciled/environment/Dockerfile").is_file())
            verdict = self.backend.verdicts.popleft()
            record = {
                "verdict": verdict,
                "findings": [FINDING] if verdict != "pass" else [],
                "cases": REGRESSIONS,
            }
            if verdict == "revise" and self.backend.verify_revise_owners:
                record["owner"] = self.backend.verify_revise_owners.popleft()
            write_json(outbox / "verification.json", record)
            if verdict == "pass":
                write_json(outbox / "scoring-plan.json", {"components": [{"id": "science", "weight": 1.0}]})
                files = package(outbox / "task", separate=self.backend.verifier_mode)
                (outbox / "task" / "scratch.log").write_text("must not leave original sandbox")
                write_json(outbox / "release-files.json", {"files": files})
        if self.role == AUDIT:
            self.backend.test.assertIn("/x5-release-review", prompt)
            self.backend.test.assertIn("outbox/audit-error.json", prompt)
            self.backend.test.assertIn("not as a revision round", prompt)
            self.backend.test.assertTrue({"task", "regression-report.json", "packaging-and-rha-contract.md"} <=
                                         {p.name for p in inbox.iterdir()})
            self.backend.test.assertFalse((inbox / "task/scratch.log").exists())
            digest = release_digest(inbox / "task")
            self.backend.test.assertIn(digest, prompt)
            if self.backend.audit_error:
                write_json(outbox / "audit-error.json", {
                    "reason": self.backend.audit_error, "retryable": self.backend.audit_error_retryable,
                })
                return
            verdict = self.backend.audits.popleft()
            feedback = inbox / "audit-feedback.json"
            finding = dict(FINDING)
            if verdict != "pass" and self.backend.audit_owners:
                finding["owner"] = self.backend.audit_owners.popleft()
            write_json(outbox / "hack-audit.json", {
                "verdict": verdict,
                "package_sha256": digest if not self.backend.bad_digest else "incorrect",
                "cases": REGRESSIONS if self.backend.audit_runs else [],
                "unverified": [] if self.backend.audit_runs else ["runner report"],
                "findings": [finding] if verdict != "pass" else [],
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
                 reconcile_verdicts=(), audit_owners=(), verify_revise_owners=(),
                 bad_digest=False, audit_runs=True, audit_error=None, audit_error_retryable=True,
                 verifier_mode="separate", direction="calculate a mean", build_statuses=()):
        self.test = test
        self.decision = decision
        self.direction = direction
        self.verdicts, self.audits = deque(verdicts), deque(audits)
        self.reconcile_verdicts = deque(reconcile_verdicts)
        self.audit_owners = deque(audit_owners)
        self.verify_revise_owners = deque(verify_revise_owners)
        self.build_statuses = deque(build_statuses)
        self.bad_digest, self.audit_runs, self.audit_error = bad_digest, audit_runs, audit_error
        self.audit_error_retryable = audit_error_retryable
        self.verifier_mode = verifier_mode
        self.calls, self.opened, self.closed = [], [], []
        self.repairs = []
        self.repair_response = lambda *_: None
        self.assertions = dict.fromkeys((QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT), lambda _: None)

    @asynccontextmanager
    async def authoring_session(self, private):
        sid = f"vm-{len(self.opened)}"
        self.opened.append(("authoring", sid))
        try:
            yield FakeAuthoring(self, sid)
        finally:
            self.closed.append(("authoring", sid))

    @asynccontextmanager
    async def blind_solve_session(self, private):
        sid = f"vm-{len(self.opened)}"
        self.opened.append((BLIND_SOLVE, sid))
        try:
            yield FakeStage(self, BLIND_SOLVE, sid)
        finally:
            self.closed.append((BLIND_SOLVE, sid))

    @asynccontextmanager
    async def verification_session(self, private):
        sid = f"vm-{len(self.opened)}"
        self.opened.append(("verification", sid))
        try:
            yield FakeAuthoring(self, sid)
        finally:
            self.closed.append(("verification", sid))

    @asynccontextmanager
    async def session(self, role, private):
        sid = f"vm-{len(self.opened)}"
        self.opened.append((role, sid))
        try:
            yield FakeStage(self, role, sid)
        finally:
            self.closed.append((role, sid))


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

        async def default_lint(candidate):
            self.assertTrue((candidate / "task.toml").is_file())

        lint = gates.pop("lint", default_lint)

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
        dockerfile = HARBOR_DOCKERFILE.read_bytes()

        def assert_template(request):
            self.assertEqual((request / "inbox/harbor-task.toml").read_bytes(), template)

        backend.assertions[VERIFY] = assert_template
        result, _ = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertNotIn("harbor-task.toml", backend.calls[0][2])
        self.assertNotIn("harbor-Dockerfile", backend.calls[1][2])
        self.assertNotIn("harbor-task.toml", backend.calls[1][2])
        self.assertTrue(all("fixtures.example.json" not in inputs for _, _, inputs in backend.calls))
        self.assertEqual(backend.calls[-1][2], ["packaging-and-rha-contract.md", "regression-report.json", "task"])

    async def test_invalid_construction_is_not_forwarded(self):
        class MinimalStage(FakeStage):
            async def run(self, request, outbox, prompt):
                await super().run(request, outbox, prompt)
                if self.role == QUALIFY:
                    write_json(outbox / "qualification.json", {"decision": "accept"})
                elif self.role == BUILD:
                    (outbox / "candidates/candidate-1/data/run.log").write_text("residue\n", encoding="utf-8")
                elif self.role == VERIFY:
                    self.backend.test.assertIn('{"files":["task.toml"', prompt)
                    self.backend.test.assertIn("not objects or hashes", prompt)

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
        self.assertIn("disallowed suffix '.log'", result["detail"])
        self.assertEqual([role for role, *_ in backend.calls], [QUALIFY, BUILD])

    async def test_inner_retry_limit(self):
        backend = FakeBackend(
            self,
            verdicts=("revise",) * 3,
            verify_revise_owners=("construction",) * 3,
        )
        result, _ = await self.invoke(backend)
        self.assertEqual(result["reason"], "verification_attempts_exhausted")
        self.assertEqual(
            [x[0] for x in backend.calls],
            [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY,
             BUILD, BLIND_SOLVE, RECONCILE, VERIFY,
             BUILD, BLIND_SOLVE, RECONCILE, VERIFY],
        )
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
                    self.backend.test.assertIn("cases", prompt)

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
                write_json(outbox / "verification.json", {"verdict": "pass", "cases": REGRESSIONS})

        class InvalidAuthoring(FakeAuthoring):
            def stage(self, role, **kwargs):
                return InvalidHandoff(self.backend, role, self.id)

        backend.authoring_session = authoring_session
        @asynccontextmanager
        async def verification_session(private):
            async with FakeBackend.verification_session(backend, private) as verification:
                yield InvalidAuthoring(backend, verification.id)

        backend.verification_session = verification_session
        backend.repair_response = repair
        result, output = await self.invoke(backend)
        self.assertEqual(result["reason"], "audit_passed")
        self.assertEqual([call[0] for call in backend.calls], [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT])
        self.assertEqual([entry[:2] for entry in backend.repairs],
                         [backend.calls[i][:2] for i in (1, 4, 4)])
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
        self.assertEqual([role for role, _ in backend.opened], ["authoring", BLIND_SOLVE, "verification", AUDIT])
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

    async def test_audit_feedback_reaches_targeted_stages_and_construction_when_owned(self):
        backend = FakeBackend(
            self,
            verdicts=("revise", "pass", "pass", "pass"),
            audits=("fail", "fail", "pass"),
            verify_revise_owners=("construction",),
            audit_owners=("construction", "construction"),
        )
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
            self.assertEqual(sum("audit-feedback.json" in x[2] for x in calls), 2)

    async def test_rha_owner_routes_directly_to_verifier_or_reconcile_and_skips_build(self):
        with self.subTest(owner="verifier"):
            backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("fail", "pass"), audit_owners=("verifier",))
            result, _ = await self.invoke(backend)
            self.assertEqual(result["status"], "passed")
            self.assertEqual(
                [x[0] for x in backend.calls],
                [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT, VERIFY, AUDIT],
            )
            self.assertIn("audit-feedback.json", backend.calls[-2][2])

        with self.subTest(owner="reconcile"):
            backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("fail", "pass"), audit_owners=("reconcile",))
            result, _ = await self.invoke(backend)
            self.assertEqual(result["status"], "passed")
            self.assertEqual(
                [x[0] for x in backend.calls],
                [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT, RECONCILE, VERIFY, AUDIT],
            )
            self.assertIn("audit-feedback.json", backend.calls[-3][2])

        with self.subTest(mixed="verifier+reconcile->reconcile"):
            backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("fail", "pass"))
            orig_run = FakeStage.run

            async def mixed_audit(stage_self, request, outbox, prompt, **kwargs):
                await orig_run(stage_self, request, outbox, prompt, **kwargs)
                if stage_self.role == AUDIT and sum(1 for c in backend.calls if c[0] == AUDIT) == 1:
                    digest = release_digest(request / "inbox/task")
                    write_json(outbox / "hack-audit.json", {
                        "verdict": "fail", "package_sha256": digest,
                        "findings": [
                            {**FINDING, "id": "f-v", "owner": "verifier"},
                            {**FINDING, "id": "f-r", "owner": "reconcile"},
                        ],
                    })

            with patch.object(FakeStage, "run", mixed_audit):
                result, _ = await self.invoke(backend)
            self.assertEqual(
                [x[0] for x in backend.calls],
                [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT, RECONCILE, VERIFY, AUDIT],
            )

    async def test_t_revise_decoupled_from_inner_limit(self):
        # 2 BUILD self-revisions + 2 V2->BUILD revisions still succeed within INNER_LIMIT=3.
        backend = FakeBackend(
            self,
            build_statuses=("revise", "revise", "ready", "ready", "ready"),
            verdicts=("revise", "revise", "pass"),
            verify_revise_owners=("construction", "construction"),
        )
        result, _ = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(sum(x[0] == BUILD for x in backend.calls), 5)
        self.assertEqual(sum(x[0] == BLIND_SOLVE for x in backend.calls), 3)

    async def test_v3_revise_owned_by_reconcile_retries_v2_in_same_vm(self):
        backend = FakeBackend(
            self,
            verdicts=("revise", "pass"),
            verify_revise_owners=("reconcile",),
        )
        result, _ = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(
            [x[0] for x in backend.calls],
            [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, RECONCILE, VERIFY, AUDIT],
        )
        # Same verification VM id across V2 -> V3 -> V2 -> V3!
        v_vms = {x[1] for x in backend.calls if x[0] in (RECONCILE, VERIFY)}
        self.assertEqual(len(v_vms), 1)

    async def test_v2_in_place_clarification_propagates_and_v3_cannot_modify_it_or_dockerfile(self):
        clarified = "Clarified statement with explicit >= 0 boundary from /app/data/input.csv."

        class ReconcileAndV3(FakeStage):
            async def run(self, request, outbox, prompt, **kwargs):
                await super().run(request, outbox, prompt, **kwargs)
                if self.role == RECONCILE:
                    write_reconcile(outbox, instruction=clarified)
                elif self.role == VERIFY:
                    # V3 omits instruction.md, environment/data/, and environment/Dockerfile;
                    # controller injects all three deterministically.
                    (outbox / "task/instruction.md").unlink()
                    (outbox / "task/environment/Dockerfile").unlink()
                    shutil.rmtree(outbox / "task/environment/data")
                    write_json(outbox / "release-files.json", {"files": ["task.toml", "tests/test.sh"]})

        backend = FakeBackend(self)
        orig_verification = backend.verification_session

        @asynccontextmanager
        async def verification_session(private):
            async with orig_verification(private) as verification:
                class Wrapped:
                    id = verification.id
                    def stage(self, role, **kwargs):
                        return ReconcileAndV3(backend, role, verification.id)
                yield Wrapped()

        backend.verification_session = verification_session
        result, output = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertEqual((output / "task/instruction.md").read_text(encoding="utf-8"), clarified)
        self.assertTrue((output / "task/environment/Dockerfile").is_file())
        self.assertIn("COPY data/ /app/data/", (output / "task/environment/Dockerfile").read_text(encoding="utf-8"))
        self.assertTrue((output / "task/environment/data/input.csv").is_file())

    async def test_v2_refuses_revise_when_any_candidate_is_solvable(self):
        class StubbornV2(FakeStage):
            async def run(self, request, outbox, prompt, **kwargs):
                await super().run(request, outbox, prompt, **kwargs)
                if self.role == RECONCILE:
                    write_reconcile(outbox, verdict="revise", assessments=CANDIDATE_ASSESSMENTS)

        backend = FakeBackend(self)
        orig_verification = backend.verification_session

        @asynccontextmanager
        async def verification_session(private):
            async with orig_verification(private) as verification:
                class Wrapped:
                    id = verification.id
                    def stage(self, role, **kwargs):
                        return StubbornV2(backend, role, verification.id)
                yield Wrapped()

        def repair(role, outbox, feedback):
            self.assertEqual(role, RECONCILE)
            self.assertIn("Cannot return revise or fail", feedback)
            write_reconcile(outbox, verdict="ready")

        backend.verification_session = verification_session
        backend.repair_response = repair
        result, _ = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(len(backend.repairs), 1)

    async def test_construction_reference_reaches_reconcile_but_not_blind_solve_or_audit(self):
        class ReferenceBuild(FakeStage):
            async def run(self, request, outbox, prompt, **kwargs):
                await super().run(request, outbox, prompt, **kwargs)
                if self.role == BUILD:
                    private = outbox / "task-external/reference-candidate-1"
                    private.mkdir(parents=True)
                    write_json(private / "events.json", {"gold": [3, 8]})
                    (outbox / "stray.txt").write_text("not part of the draft")

        class ReferenceAuthoring(FakeAuthoring):
            def stage(self, role, **kwargs):
                return ReferenceBuild(self.backend, role, self.id)

        backend = FakeBackend(self)

        @asynccontextmanager
        async def authoring_session(private):
            async with FakeBackend.authoring_session(backend, private) as session:
                yield ReferenceAuthoring(backend, session.id)

        def assert_reconcile(request):
            draft = request / "inbox/draft"
            self.assertEqual(read_json(draft / "task-external/reference-candidate-1/events.json"), {"gold": [3, 8]})
            self.assertFalse((draft / "stray.txt").exists())
            self.assertFalse(any((draft / "candidates").rglob("events.json")))

        backend.authoring_session = authoring_session
        backend.assertions[RECONCILE] = assert_reconcile
        backend.assertions[BLIND_SOLVE] = lambda request: self.assertFalse(any((request / "inbox").rglob("events.json")))
        backend.assertions[AUDIT] = lambda request: self.assertFalse(any((request / "inbox").rglob("events.json")))
        result, output = await self.invoke(backend)
        self.assertEqual(result["status"], "passed")
        self.assertFalse(any((output / "task").rglob("events.json")))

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
        self.assertEqual(
            [x[0] for x in backend.calls],
            [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT,
             BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT],
        )

    async def test_three_nested_limits_allow_at_most_twenty_seven_constructions(self):
        backend = FakeBackend(
            self,
            verdicts=("revise", "revise", "pass") * 9,
            verify_revise_owners=("construction", "construction") * 9,
            audits=("fail", "fail", "pass") * 3,
            audit_owners=("construction", "construction") * 3,
        )
        check = AsyncMock(return_value={"verdict": "fail", "mean_reward": 1.0})
        result, _ = await self.invoke(backend, calibrate=check)
        self.assertEqual(result["reason"], "difficulty_attempts_exhausted")
        self.assertEqual(sum(x[0] == BUILD for x in backend.calls), 27)
        self.assertEqual(sum(x[0] == BLIND_SOLVE for x in backend.calls), 27)
        self.assertEqual(sum(x[0] == RECONCILE for x in backend.calls), 27)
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
        self.assertEqual(result["outer"], 1)
        self.assertEqual(sum(x[0] == BUILD for x in backend.calls), 1)
        self.assertEqual(sum(x[0] == VERIFY for x in backend.calls), 3)
        self.assertEqual(sum(x[0] == AUDIT for x in backend.calls), 1)

    async def test_rework_preflight_repairs_missing_case_before_regression(self):
        backend = FakeBackend(self, verdicts=("pass", "pass"))
        case_id = "mutation_prior"
        checked = []
        regressed = []

        def validate(candidate, response, *, previous):
            checked.append(list(previous))
            for cid in previous:
                if not (response / "fixtures" / cid).is_dir():
                    raise ArtifactError(f"Missing fixture directory: fixtures/{cid}/")

        async def regress(candidate, response, work_dir, *, previous):
            regressed.append(list(previous))
            if not previous:
                return {
                    "verdict": "fail", "findings": [{**FINDING, "case_id": case_id}],
                    "cases": [{"id": case_id, "status": "fail"}],
                }
            self.assertTrue((response / "fixtures" / case_id).is_dir())
            return {"verdict": "pass", "cases": [{"id": case_id, "status": "pass"}]}

        def repair(role, response, feedback):
            self.assertEqual(role, VERIFY)
            self.assertIn(f"Missing fixture directory: fixtures/{case_id}/", feedback)
            (response / "fixtures" / case_id).mkdir(parents=True)

        backend.repair_response = repair
        result, _ = await self.invoke(backend, validate_regression=validate, regression=regress)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(checked, [[], [case_id], [case_id]])
        self.assertEqual(regressed, [[], [case_id]])
        self.assertEqual(len(backend.repairs), 1)

    async def test_superseded_mutation_and_candidate_switch_unblock_audit(self):
        # Round 1 selects candidate-2 and fails mutation_old and duplicate_answer.
        # Round 2 selects candidate-0; superseded/candidate-specific cases do not block AUDIT,
        # while AUDIT still must resolve the prior finding IDs in resolved_findings.
        seen_validate, seen_regress = [], []

        backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("pass",))

        def validate(candidate, response, *, previous):
            seen_validate.append(list(previous))

        async def regress(candidate, response, work_dir, *, previous):
            seen_regress.append(list(previous))
            if len(seen_regress) == 1:
                return {
                    "verdict": "fail",
                    "findings": [
                        {**FINDING, "id": "gate-mut-old", "case_id": "mutation_old"},
                    ],
                    "cases": [
                        {"id": "oracle", "status": "pass"},
                        {"id": "mutation_old", "status": "fail"},
                    ],
                }
            return {
                "verdict": "pass",
                "superseded_cases": ["mutation_old"],
                "cases": [{"id": "oracle", "status": "pass"}],
            }

        result, _ = await self.invoke(backend, validate_regression=validate, regression=regress)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["outer"], 1)
        self.assertEqual(sum(x[0] == BUILD for x in backend.calls), 1)
        self.assertEqual(seen_validate, [[], ["mutation_old"]])
        self.assertEqual(seen_regress, [[], ["mutation_old"]])
        self.assertEqual(sum(x[0] == AUDIT for x in backend.calls), 1)

    async def test_superseded_component_report_does_not_keep_retests_failing(self):
        backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("pass",))
        report = AsyncMock(side_effect=[
            {"verdict": "fail",
             "findings": [{**FINDING, "id": "gate-mut-old_comp", "case_id": "mutation_old_comp"}],
             "cases": [{"id": "oracle", "status": "pass"}, {"id": "mutation_old_comp", "status": "fail"}]},
            {"verdict": "pass",
             "superseded_cases": ["mutation_old_comp"],
             "cases": [{"id": "oracle", "status": "pass"}, {"id": "mutation_new_comp", "status": "pass"}]},
        ])
        result, _ = await self.invoke(backend, regression=report)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["outer"], 1)
        self.assertEqual(sum(x[0] == BUILD for x in backend.calls), 1)
        self.assertEqual(sum(x[0] == AUDIT for x in backend.calls), 1)

    async def test_clean_room_gate_retries_verifier_before_escalating_to_outer(self):
        backend = FakeBackend(self, verdicts=("pass",) * 4, audits=("pass",))
        fail_report = {
            "verdict": "fail",
            "findings": [{**FINDING, "id": "gate-component-mutation", "rule": "gate-component-mutation",
                          "case_id": "mutation_science"}],
            "cases": [{"id": "oracle", "status": "pass"}, {"id": "mutation_science", "status": "fail"}],
        }
        pass_report = {
            "verdict": "pass",
            "cases": [{"id": "oracle", "status": "pass"}, {"id": "mutation_science", "status": "pass"}],
        }
        report = AsyncMock(side_effect=[fail_report, fail_report, fail_report, pass_report])
        result, _ = await self.invoke(backend, regression=report)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["outer"], 2)
        self.assertEqual(sum(x[0] == BUILD for x in backend.calls), 2)
        self.assertEqual(sum(x[0] == VERIFY for x in backend.calls), 4)
        self.assertEqual(sum(x[0] == AUDIT for x in backend.calls), 1)

    async def test_resolved_machine_gate_findings_are_pruned_before_audit(self):
        audit_inboxes = []
        backend = FakeBackend(self, verdicts=("pass", "pass"), audits=("pass",))
        backend.assertions[AUDIT] = lambda req: audit_inboxes.append(
            sorted(p.name for p in (req / "inbox").iterdir())
        )
        report = AsyncMock(side_effect=[
            {
                "verdict": "fail",
                "findings": [
                    {**FINDING, "id": "gate-component-mutation", "rule": "gate-component-mutation",
                     "case_id": "mutation_science"},
                    {**FINDING, "id": "gate-oracle-reward", "rule": "gate-oracle-reward",
                     "case_id": "oracle"},
                ],
                "cases": [{"id": "oracle", "status": "fail"}, {"id": "mutation_science", "status": "fail"}],
            },
            {
                "verdict": "pass",
                "cases": [{"id": "oracle", "status": "pass"}, {"id": "mutation_science", "status": "pass"}],
            },
        ])
        result, _ = await self.invoke(backend, regression=report)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["outer"], 1)
        self.assertEqual(len(audit_inboxes), 1)
        self.assertNotIn("audit-feedback.json", audit_inboxes[0])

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
                    self.assertEqual(result["artifact_repairs"], ARTIFACT_REPAIR_LIMIT)
                    self.assertEqual([x[:2] for x in backend.repairs], [backend.calls[-1][:2]] * ARTIFACT_REPAIR_LIMIT)
                self.assertEqual([x[0] for x in backend.calls], [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT])
                self.assertFalse((output / "task").exists())
                self.assertFalse((output / "private/round-1/.audit.complete.json").exists())
                self.assertEqual(sum(1 for path in (output / "private").rglob("response")), 6)

    async def test_verifier_aggregates_multiple_static_validation_errors(self):
        class BrokenVerifier(FakeStage):
            async def run(self, request, outbox, prompt, **kwargs):
                await super().run(request, outbox, prompt, **kwargs)
                if self.role == VERIFY:
                    write_json(outbox / "verification.json", {"verdict": "pass"})
                    (outbox / "scoring-plan.json").unlink()

        backend = FakeBackend(self)
        seen_feedback = []

        def repair(role, outbox, feedback):
            seen_feedback.append(feedback)
            write_json(outbox / "verification.json", {"verdict": "pass", "cases": REGRESSIONS})
            write_json(outbox / "scoring-plan.json", {"components": [{"id": "science", "weight": 1.0}]})

        @asynccontextmanager
        async def verification_session(private):
            async with FakeBackend.verification_session(backend, private) as verification:
                class Wrapped:
                    id = verification.id
                    def stage(self, role, **kwargs):
                        return BrokenVerifier(backend, role, verification.id)
                yield Wrapped()

        backend.verification_session = verification_session
        backend.repair_response = repair

        lint_calls = 0

        async def lint(candidate):
            nonlocal lint_calls
            lint_calls += 1
            if lint_calls == 1:
                raise ArtifactError("Harbor lint fixture issue")

        validate_calls = 0

        def validate_regression(candidate, response, previous=()):
            nonlocal validate_calls
            validate_calls += 1
            if validate_calls == 1:
                raise ArtifactError("outbox/fixtures/ contains unexpected entries (extra_case)")

        result, _ = await self.invoke(
            backend, lint=lint, validate_regression=validate_regression,
        )
        self.assertEqual(result["reason"], "audit_passed")
        self.assertEqual(len(seen_feedback), 1)
        self.assertIn("Multiple verifier validation errors:", seen_feedback[0])
        self.assertIn("Missing scoring regression cases", seen_feedback[0])
        self.assertIn("scoring-plan.json", seen_feedback[0])
        self.assertIn("Harbor lint fixture issue", seen_feedback[0])
        self.assertIn("extra_case", seen_feedback[0])

    async def test_explicit_failure_is_terminal_without_repair(self):
        for role, options, reason, calls in (
            (BUILD, {"build_statuses": ("fail",)}, "construction_failed", [QUALIFY, BUILD]),
            (VERIFY, {"verdicts": ("fail",)}, "verifier_failed", [QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY]),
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
        self.assertEqual([call[0] for call in backend.calls], [QUALIFY, BUILD, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT])
        self.assertIn("feedback.json", backend.calls[2][2])
        self.assertFalse(backend.repairs)

    async def test_shared_verifier_rejected_before_audit(self):
        backend = FakeBackend(self, verifier_mode="shared")
        result, output = await self.invoke(backend)
        self.assertEqual(result["reason"], "stage_artifact_repair_exhausted")
        self.assertEqual([x[:2] for x in backend.repairs], [backend.calls[-1][:2]] * ARTIFACT_REPAIR_LIMIT)
        self.assertFalse((output / "private/round-1/attempt-1/.verifier.complete.json").exists())
        self.assertTrue(all(x[0] != AUDIT for x in backend.calls))
        self.assertEqual(len({x[1] for x in backend.calls}), 3)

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
            async with FakeBackend.verification_session(backend, private) as verification:
                class Wrapped:
                    id = verification.id
                    def stage(self, role, **kwargs):
                        return LeakyStage(backend, role, verification.id)
                yield Wrapped()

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


class CandidateSelectionTest(unittest.TestCase):
    def test_all_candidates_must_meet_the_expert_minimum(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        construction(root)
        record = read_json(root / "construction.json")
        self.assertEqual(len(validate_candidates(root, record)), CANDIDATE_COUNT)
        # "medium" with expert_minutes >= 20 is accepted
        record["candidates"][0].update(difficulty="medium", expert_minutes=20)
        self.assertEqual(len(validate_candidates(root, record)), CANDIDATE_COUNT)
        # Below 20 expert minutes is rejected
        record["candidates"][0].update(expert_minutes=19)
        with self.assertRaisesRegex(ArtifactError, "candidate-0.*expert_minutes >= 20"):
            validate_candidates(root, record)
        # "easy" difficulty is still rejected
        record["candidates"][0].update(difficulty="easy", expert_minutes=20)
        with self.assertRaisesRegex(ArtifactError, "candidate-0.*difficulty in"):
            validate_candidates(root, record)

    def test_pass_selects_the_hardest_solvable_candidate_after_full_assessment(self):
        rows = [row.copy() for row in CANDIDATE_ASSESSMENTS]
        candidates = {row["id"] for row in rows}
        record = {"verdict": "ready", "candidate_assessments": rows, "selected_candidate_id": "candidate-1"}
        self.assertEqual(validate_assessments(record, candidates), "candidate-1")
        record["selected_candidate_id"] = "candidate-0"
        with self.assertRaisesRegex(ArtifactError, "highest difficulty_score among solvable"):
            validate_assessments(record, candidates)
        rows.pop()
        with self.assertRaisesRegex(ArtifactError, f"cover all {CANDIDATE_COUNT}"):
            validate_assessments(record, candidates)

        rows = [
            {**row, "solvable": row["id"] == "candidate-0",
             "difficulty_score": 1 if row["id"] == "candidate-0" else 10}
            for row in CANDIDATE_ASSESSMENTS
        ]
        record.update(candidate_assessments=rows, selected_candidate_id="candidate-0")
        self.assertEqual(validate_assessments(record, candidates), "candidate-0")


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
        skills_root = use_test_skills(self, CAPABILITIES)
        self.assertEqual(len(list(skills_root.rglob("SKILL.md"))), 36)
        for capability in CAPABILITIES:
            for role in (QUALIFY, BUILD, BLIND_SOLVE, RECONCILE, VERIFY, AUDIT):
                with self.subTest(capability=capability, role=role), tempfile.TemporaryDirectory() as td:
                    target = Path(td)
                    name = stage_files(capability, role, target)
                    skills = target / ".claude/skills"
                    paths = list(skills.rglob("SKILL.md")) if skills.exists() else []
                    if role == BLIND_SOLVE:
                        self.assertEqual(paths, [])
                    elif role == RECONCILE:
                        self.assertEqual(paths, [])
                        self.assertEqual(len(list((skills / "references").glob("*.md"))), 2)
                    else:
                        self.assertEqual(paths, [skills / name / "SKILL.md"])
                        self.assertEqual(len(list((skills / "references").glob("*.md"))), 2)
                        text = paths[0].read_text()
                        self.assertTrue(text.startswith(f"---\nname: {name}\ndescription:"))
                        for link in re.findall(r"\]\(([^)#]+\.md)(?:#[^)]*)?\)", text):
                            if "://" not in link:
                                self.assertTrue((paths[0].parent / link).is_file(), link)
                    self.assertFalse((target / ".claude/workflows/x5-verifier-blind-solve.js").exists())
                    self.assertFalse((target / ".claude/agents/x5-blind-solver.md").exists())
                    self.assertTrue(
                        (target / ".claude/workflows/x5-release-review.js").exists() == (role == AUDIT)
                    )
                    self.assertTrue(
                        (target / ".claude/agents/x5-release-inspector.md").exists() == (role == AUDIT)
                    )
                    self.assertFalse((target / "task-cases").exists())

    def test_release_review_splits_subagents_and_caps_their_output(self):
        text = (AUDIT_ASSETS / "workflows/x5-release-review.js").read_text()
        self.assertEqual(text.count("agentType: 'x5-release-inspector'"), 4)
        self.assertEqual(text.count("() => agent("), 4)
        self.assertIn("at most 5 findings", text)
        self.assertIn("under 180 words", text)
        self.assertIn("Do not write a verdict", text)
        self.assertNotIn("record blocked", text)

    def test_missing_private_skills_fails_before_creating_run(self):
        import asyncio

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        paper = root / "paper"
        paper.mkdir()
        (paper / "paper.txt").write_text("fixture")
        backend = FakeBackend(self)
        runner = Pipeline(backend, AsyncMock(), skills_dir=root / "missing")
        with self.assertRaisesRegex(ArtifactError, "Supply an authorized skills directory"):
            asyncio.run(runner.run(
                capability="x5-1", paper=paper, paper_id="fixture", run_dir=root / "run",
            ))
        self.assertFalse((root / "run").exists())
        self.assertEqual(backend.opened, [])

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
