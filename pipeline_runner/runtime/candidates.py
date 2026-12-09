"""Validate candidate generation, private references, handoff and verifier selection."""

import json
import re
import shutil
import tomllib
from pathlib import PurePosixPath

from ..packaging.artifacts import (
    ArtifactError, read_json, relative, required_file, residue_reason, tree_files,
)
from ..packaging.build_templates import validate_extra_packages
from .checkpoints import atomic_json, directory, present

MIN_CANDIDATES = 1
MAX_CANDIDATES = 2
CANDIDATE_COUNT = MAX_CANDIDATES
MIN_EXPERT_MINUTES = 20
ALLOWED_DIFFICULTIES = {"medium", "hard"}
CANDIDATE_ID = re.compile(r"[a-z][a-z0-9_-]{0,63}")
TASK_EXTERNAL = "task-external"
FORBIDDEN_ARTIFACT_ROOTS = frozenset({"root", "home", "proc", "sys", "etc", "tests", "solution"})


def _task_external_files(response):
    """Apply the regular artifact rules to optional BUILD references."""
    root = response / TASK_EXTERNAL
    if not present(root):
        return []
    try:
        return list(tree_files(root))
    except ArtifactError as exc:
        raise ArtifactError(f"Invalid {TASK_EXTERNAL}/: {exc}") from exc


def task_difficulty(path):
    try:
        with required_file(path).open("rb") as stream:
            data = tomllib.load(stream)
        metadata = data.get("metadata")
        if isinstance(metadata, dict):
            return metadata.get("difficulty")
    except (ValueError, OSError) as exc:
        raise ArtifactError("Invalid task.toml in candidate") from exc


def validate_answer_artifacts(entries, *, label="answer_artifacts"):
    """Validate declared absolute container paths for task answer outputs."""
    if not isinstance(entries, list) or not entries:
        raise ArtifactError(f"{label} must be a non-empty array of absolute paths")
    paths = []
    for entry in entries:
        source = entry if isinstance(entry, str) else entry.get("source") if isinstance(entry, dict) else None
        if not isinstance(source, str) or not source.startswith("/"):
            raise ArtifactError(f"{label} entries must be explicit absolute container paths")
        source_path = relative(source[1:].removesuffix("/"))
        if source_path.parts[0] in FORBIDDEN_ARTIFACT_ROOTS or (
            source_path.parts[0] == "logs" and source_path.parts[:2] != ("logs", "artifacts")
        ):
            raise ArtifactError(f"{label} is restricted to declared answer outputs")
        paths.append(source)
    return paths


def validate_candidates(response, record):
    rows = record.get("candidates")
    if not isinstance(rows, list) or not MIN_CANDIDATES <= len(rows) <= MAX_CANDIDATES:
        raise ArtifactError(
            f"construction.json must list between {MIN_CANDIDATES} and {MAX_CANDIDATES} candidates"
        )
    root = response / "candidates"
    directory(root)
    candidates = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ArtifactError("Invalid candidate entry")
        cid, tier, minutes = (row.get(name) for name in ("id", "difficulty", "expert_minutes"))
        if not isinstance(cid, str) or not CANDIDATE_ID.fullmatch(cid) or cid in candidates:
            raise ArtifactError("Each candidate needs a unique safe id")
        if tier not in ALLOWED_DIFFICULTIES or type(minutes) is not int or minutes < MIN_EXPERT_MINUTES:
            raise ArtifactError(
                f"Candidate {cid} must have difficulty in ('medium', 'hard') and expert_minutes >= {MIN_EXPERT_MINUTES}"
            )
        draft = root / cid
        directory(draft)
        spec = read_json(draft / "task-spec.json")
        validate_extra_packages(spec.get("extra_pip_packages"), "pip")
        validate_extra_packages(spec.get("extra_apt_packages"), "apt")
        if "answer_artifacts" in spec and spec["answer_artifacts"] is not None:
            validate_answer_artifacts(spec["answer_artifacts"], label=f"candidates/{cid}/task-spec.json.answer_artifacts")
        instruction = required_file(draft / "instruction.md")
        if not instruction.stat().st_size:
            raise ArtifactError(f"Candidate {cid} instruction.md must not be empty")
        data_dir = draft / "data"
        if present(data_dir):
            directory(data_dir)
            for path in tree_files(data_dir):
                rel = path.relative_to(data_dir).as_posix()
                reason = residue_reason(PurePosixPath("environment/data") / rel)
                if reason:
                    raise ArtifactError(f"Candidate {cid} data/{rel}: {reason}")
        # Reject symlinks/special files anywhere in the candidate directory.
        list(tree_files(draft))
        candidates[cid] = {"id": cid, "difficulty": tier, "expert_minutes": minutes}
    if {path.name for path in root.iterdir()} != candidates.keys():
        raise ArtifactError("candidates/ must contain exactly the registered candidate directories")
    _task_external_files(response)
    return candidates


def stage_candidates(response, candidates, target):
    # Validate before creating the handoff so a rejected tree leaves nothing.
    paths = _task_external_files(response)
    target.mkdir(mode=0o700)
    atomic_json(target / "construction.json", {"status": "ready", "candidates": list(candidates.values())})
    for cid in candidates:
        draft = response / "candidates" / cid
        dst = target / "candidates" / cid
        dst.mkdir(mode=0o700, parents=True)
        shutil.copyfile(draft / "instruction.md", dst / "instruction.md")
        shutil.copyfile(draft / "task-spec.json", dst / "task-spec.json")
        if present(draft / "data"):
            shutil.copytree(draft / "data", dst / "data")
    # Private BUILD references go beside the candidate handoff for RECONCILE only.
    # They never enter a candidate task package, blind-solve, or the public release.
    root = response / TASK_EXTERNAL
    for path in paths:
        dst = target / TASK_EXTERNAL / path.relative_to(root)
        dst.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        shutil.copyfile(path, dst)
        dst.chmod(0o600)
    return target


def stage_blind_inputs(staged, candidates, target):
    """Build a physically isolated input tree for V1 blind-solve (no specs or references)."""
    target.mkdir(mode=0o700)
    entries = []
    candidates_dir = target / "candidates"
    candidates_dir.mkdir(mode=0o700)
    for cid in candidates:
        src = staged / "candidates" / cid
        dst = candidates_dir / cid
        dst.mkdir(mode=0o700)
        shutil.copyfile(src / "instruction.md", dst / "instruction.md")
        has_data = present(src / "data")
        if has_data:
            shutil.copytree(src / "data", dst / "data")
        spec = read_json(src / "task-spec.json")
        artifacts = spec.get("answer_artifacts")
        if not isinstance(artifacts, list) or not artifacts:
            artifacts = ["/app/answer.json"]
        entries.append({
            "id": cid,
            "instruction": f"candidates/{cid}/instruction.md",
            "data_dir": f"candidates/{cid}/data" if has_data else None,
            "answer_artifacts": artifacts,
        })
    manifest = target / "candidates.json"
    manifest.write_text(json.dumps({"candidates": entries}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return {"candidates.json": manifest, "candidates": candidates_dir}


def validate_assessments(record, candidates, *, passing_verdict="ready"):
    passing = record.get("verdict") == passing_verdict
    if not passing and "candidate_assessments" not in record:
        return None
    rows = record.get("candidate_assessments")
    if not isinstance(rows, list) or len(rows) != len(candidates):
        raise ArtifactError(
            f"candidate_assessments must cover all {len(candidates)} candidates"
        )
    seen, solvable = set(), {}
    for row in rows:
        if not isinstance(row, dict):
            raise ArtifactError("Each candidate assessment must be an object")
        cid = row.get("id")
        if not isinstance(cid, str) or cid not in candidates or cid in seen:
            raise ArtifactError("Each assessment needs a distinct id from construction.json")
        score, can_solve, rationale = (row.get(key) for key in ("difficulty_score", "solvable", "rationale"))
        if (type(score) is not int or not 1 <= score <= 10 or type(can_solve) is not bool
                or not isinstance(rationale, str) or not rationale.strip()):
            raise ArtifactError(f"Assessment {cid} needs an integer difficulty_score (1–10), a boolean "
                                "solvable and a non-empty rationale")
        seen.add(cid)
        if can_solve:
            solvable[cid] = score
    if not passing:
        if solvable:
            raise ArtifactError(
                "Cannot return revise or fail when at least one candidate has solvable == true; "
                "select a solvable candidate with the highest difficulty_score and proceed"
            )
        return None
    selected = record.get("selected_candidate_id")
    if (not isinstance(selected, str) or selected not in solvable
            or solvable[selected] != max(solvable.values())):
        raise ArtifactError(
            "selected_candidate_id must identify a candidate with solvable == true that has "
            "the highest difficulty_score among solvable candidates"
        )
    return selected
