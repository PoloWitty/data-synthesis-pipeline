import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pipeline_runner.packaging.artifacts import ArtifactError, read_json, write_json
from pipeline_runner.runtime.candidates import (
    CANDIDATE_COUNT, MAX_CANDIDATES, MIN_CANDIDATES, stage_blind_inputs,
    stage_candidates, validate_assessments, validate_candidates,
)


def candidate(outbox, cid):
    draft = outbox / "candidates" / cid
    (draft / "data").mkdir(parents=True)
    (draft / "instruction.md").write_text("Calculate a sample mean from /app/data/values.csv.\n", encoding="utf-8")
    (draft / "data" / "values.csv").write_text("x\n1\n2\n3\n", encoding="utf-8")
    write_json(draft / "task-spec.json", {
        "task_id": cid,
        "answer_artifacts": ["/app/answer.json"],
        "extra_pip_packages": ["statsmodels"],
    })
    return {"id": cid, "difficulty": "hard", "expert_minutes": 60}


def construction(outbox, count=CANDIDATE_COUNT):
    rows = [candidate(outbox, f"candidate-{index}") for index in range(count)]
    record = {"status": "ready", "candidates": rows}
    write_json(outbox / "construction.json", record)
    return record


def assessments(candidates, *, score=8, solvable=True):
    return [
        {"id": cid, "difficulty_score": score, "solvable": solvable, "rationale": "Fixture assessment"}
        for cid in candidates
    ]


class CandidateHandoffTest(unittest.TestCase):
    def root(self):
        return Path(self.enterContext(tempfile.TemporaryDirectory()))

    def test_ready_accepts_one_to_two_candidates(self):
        self.assertEqual((MIN_CANDIDATES, MAX_CANDIDATES, CANDIDATE_COUNT), (1, 2, 2))
        for count in range(MIN_CANDIDATES, MAX_CANDIDATES + 1):
            with self.subTest(count=count), tempfile.TemporaryDirectory() as td:
                other = Path(td)
                record = construction(other, count)
                self.assertEqual(
                    list(validate_candidates(other, record)),
                    [f"candidate-{i}" for i in range(count)],
                )
        for count in (0, 3):
            with self.subTest(count=count), tempfile.TemporaryDirectory() as td:
                other = Path(td)
                invalid = construction(other, count)
                with self.assertRaisesRegex(
                    ArtifactError, f"between {MIN_CANDIDATES} and {MAX_CANDIDATES} candidates"
                ):
                    validate_candidates(other, invalid)

    def test_candidate_rejects_residue_in_data_and_invalid_packages(self):
        root = self.root()
        record = construction(root, 1)
        (root / "candidates/candidate-0/data/run.log").write_text("bad\n", encoding="utf-8")
        with self.assertRaisesRegex(ArtifactError, "disallowed suffix"):
            validate_candidates(root, record)
        (root / "candidates/candidate-0/data/run.log").unlink()

        spec_path = root / "candidates/candidate-0/task-spec.json"
        spec = read_json(spec_path)
        spec["extra_pip_packages"] = ["foo; rm -rf /"]
        write_json(spec_path, spec)
        with self.assertRaisesRegex(ArtifactError, "Disallowed package spec"):
            validate_candidates(root, record)

    def test_private_references_are_staged_beside_the_draft_and_isolated_from_blind_solve(self):
        root = self.root()
        record = construction(root)
        external = root / "task-external"
        (external / "reference").mkdir(parents=True)
        (external / "SOURCE.md").write_text("Controlled provenance.\n", encoding="utf-8")
        (external / "controls.json").write_text("{}\n", encoding="utf-8")
        (external / "reference" / "derive.py").write_text("print('reference')\n", encoding="utf-8")
        (root / "stray.txt").write_text("not part of the handoff\n", encoding="utf-8")
        (root / "candidates" / "candidate-0" / "reference").mkdir()
        (root / "candidates" / "candidate-0" / "reference" / "private.txt").write_text(
            "candidate-private\n", encoding="utf-8"
        )
        before = (root / "candidates" / "candidate-0" / "instruction.md").read_bytes()

        validated = validate_candidates(root, record)
        staged = stage_candidates(root, validated, root / "draft")

        self.assertEqual(read_json(staged / "construction.json")["candidates"], record["candidates"])
        self.assertEqual((staged / "task-external" / "SOURCE.md").read_text(encoding="utf-8"),
                         "Controlled provenance.\n")
        self.assertEqual((staged / "task-external" / "reference" / "derive.py").read_text(encoding="utf-8"),
                         "print('reference')\n")
        self.assertEqual((staged / "task-external" / "controls.json").read_text(encoding="utf-8"), "{}\n")
        self.assertEqual((staged / "task-external" / "SOURCE.md").stat().st_mode & 0o777, 0o600)
        self.assertFalse((staged / "stray.txt").exists())
        self.assertFalse((staged / "task-external" / "stray.txt").exists())
        self.assertFalse((staged / "candidates" / "candidate-0" / "reference").exists())
        self.assertEqual((root / "candidates" / "candidate-0" / "instruction.md").read_bytes(), before)
        self.assertEqual((staged / "candidates" / "candidate-0" / "instruction.md").read_bytes(), before)

        blind_root = root / "blind-inputs"
        blind = stage_blind_inputs(staged, validated, blind_root)
        manifest = read_json(blind["candidates.json"])
        self.assertEqual([c["id"] for c in manifest["candidates"]], ["candidate-0", "candidate-1"])
        self.assertFalse(any((blind_root).rglob("task-spec.json")))
        self.assertFalse((blind_root / "task-external").exists())
        self.assertFalse((blind_root / "construction.json").exists())
        self.assertTrue((blind["candidates"] / "candidate-0" / "instruction.md").is_file())
        self.assertTrue((blind["candidates"] / "candidate-0" / "data" / "values.csv").is_file())

    def test_absent_or_empty_task_external_is_allowed(self):
        root = self.root()
        record = construction(root)
        staged = stage_candidates(root, validate_candidates(root, record), root / "draft")
        self.assertFalse((staged / "task-external").exists())
        (root / "task-external").mkdir()
        staged = stage_candidates(root, validate_candidates(root, record), root / "draft-with-empty-references")
        self.assertFalse((staged / "task-external").exists())

    def test_task_external_must_be_a_regular_tree(self):
        root = self.root()
        record = construction(root)
        external = root / "task-external"

        external.write_text("not a directory\n", encoding="utf-8")
        with self.assertRaisesRegex(ArtifactError, "Expected regular directory: task-external"):
            validate_candidates(root, record)

    def test_task_external_rejects_symlinked_roots_entries_and_files(self):
        root = self.root()
        record = construction(root)
        external = root / "task-external"
        outside = root / "outside"
        outside.mkdir()
        (outside / "secret.txt").write_text("secret\n", encoding="utf-8")

        external.symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(ArtifactError, "Expected regular directory: task-external"):
            validate_candidates(root, record)
        external.unlink()

        external.mkdir()
        (external / "SOURCE.md").write_text("provenance\n", encoding="utf-8")
        (external / "linked.txt").symlink_to(outside / "secret.txt")
        with self.assertRaisesRegex(ArtifactError, "Only regular files and directories are allowed"):
            validate_candidates(root, record)
        (external / "linked.txt").unlink()

        (external / "linked").symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(ArtifactError, "Only regular files and directories are allowed"):
            validate_candidates(root, record)

    def test_stage_rejects_an_invalid_private_tree_before_writing(self):
        root = self.root()
        record = construction(root)
        external = root / "task-external"
        external.mkdir()
        (external / "SOURCE.md").write_text("provenance\n", encoding="utf-8")
        (root / "outside").mkdir()
        (external / "linked.txt").symlink_to(root / "outside")
        target = root / "draft"
        candidates = {row["id"]: row for row in record["candidates"]}
        with self.assertRaises(ArtifactError):
            stage_candidates(root, candidates, target)
        self.assertFalse(target.exists())

    @unittest.skipUnless(hasattr(os, "mkfifo"), "requires FIFO support")
    def test_task_external_rejects_special_files(self):
        root = self.root()
        record = construction(root)
        external = root / "task-external"
        external.mkdir()
        (external / "SOURCE.md").write_text("provenance\n", encoding="utf-8")
        os.mkfifo(external / "pipe")
        with self.assertRaisesRegex(ArtifactError, "Only regular files and directories are allowed"):
            validate_candidates(root, record)

    def test_task_external_uses_the_existing_size_rules(self):
        root = self.root()
        record = construction(root)
        external = root / "task-external"
        external.mkdir()
        (external / "SOURCE.md").write_text("too large\n", encoding="utf-8")

        with patch("pipeline_runner.packaging.artifacts.MAX_BYTES", 4):
            with self.assertRaisesRegex(ArtifactError, "size limit"):
                validate_candidates(root, record)

        (external / "second.txt").write_text("second\n", encoding="utf-8")
        with patch("pipeline_runner.packaging.artifacts.MAX_FILES", 1):
            with self.assertRaisesRegex(ArtifactError, "Too many artifact entries"):
                validate_candidates(root, record)


class AssessmentHandoffTest(unittest.TestCase):
    def test_assessments_cover_the_passed_candidates_not_a_fixed_count(self):
        candidates = {f"candidate-{index}": {} for index in range(CANDIDATE_COUNT)}
        record = {
            "verdict": "ready",
            "candidate_assessments": assessments(candidates),
            "selected_candidate_id": "candidate-0",
        }
        self.assertEqual(validate_assessments(record, candidates), "candidate-0")

        subset = {"candidate-0": {}}
        record["candidate_assessments"] = assessments(subset)
        record["selected_candidate_id"] = "candidate-0"
        self.assertEqual(validate_assessments(record, subset), "candidate-0")

        record["candidate_assessments"] = []
        with self.assertRaisesRegex(ArtifactError, "cover all 1 candidates"):
            validate_assessments(record, subset)

    def test_nonpass_without_assessments_is_allowed(self):
        self.assertIsNone(validate_assessments({"verdict": "revise"}, {}))

    def test_revise_or_fail_rejected_when_any_candidate_is_solvable(self):
        candidates = {"candidate-0": {}, "candidate-1": {}}
        rows = assessments(candidates, score=9, solvable=False)
        rows[0].update(difficulty_score=5, solvable=True)
        for verdict in ("revise", "fail"):
            with self.subTest(verdict=verdict):
                record = {"verdict": verdict, "candidate_assessments": rows}
                with self.assertRaisesRegex(ArtifactError, "Cannot return revise or fail"):
                    validate_assessments(record, candidates)

    def test_pass_requires_a_highest_scoring_solvable_selection(self):
        candidates = {"candidate-0": {}, "candidate-1": {}}
        rows = assessments(candidates, score=9, solvable=False)
        rows[0].update(difficulty_score=6, solvable=True)
        rows[1].update(difficulty_score=4, solvable=True)
        record = {
            "verdict": "ready",
            "candidate_assessments": rows,
            "selected_candidate_id": "candidate-0",
        }
        self.assertEqual(validate_assessments(record, candidates), "candidate-0")
        record["selected_candidate_id"] = "candidate-1"
        with self.assertRaisesRegex(ArtifactError, "highest difficulty_score among solvable"):
            validate_assessments(record, candidates)

        # Unsolvable candidate scoring 10 does not block solvable candidate scoring 6.
        rows[1].update(difficulty_score=10, solvable=False)
        record["selected_candidate_id"] = "candidate-0"
        self.assertEqual(validate_assessments(record, candidates), "candidate-0")
