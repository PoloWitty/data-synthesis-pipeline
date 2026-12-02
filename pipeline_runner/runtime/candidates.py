"""Validate generation and project a clean, verifier-eligible handoff."""

import re
import shutil
import tomllib

from ..packaging.artifacts import ArtifactError, read_json, required_file, tree_files
from ..packaging.build_templates import validate_build_context
from .checkpoints import atomic_json, directory

TIERS = {"easy", "medium", "hard"}
CANDIDATE_ID = re.compile(r"[a-z][a-z0-9_-]{0,63}")


def task_difficulty(path):
    try:
        with required_file(path).open("rb") as stream:
            data = tomllib.load(stream)
        metadata = data.get("metadata")
        if isinstance(metadata, dict):
            return metadata.get("difficulty")
    except (ValueError, OSError) as exc:
        raise ArtifactError("Invalid task.toml in candidate") from exc


def eligible_candidates(response, record):
    rows = record.get("candidates")
    if not isinstance(rows, list) or len(rows) != 10:
        raise ArtifactError("construction.json must list exactly 10 candidates")
    root = response / "candidates"
    directory(root)
    tiers, ids, eligible, issues = set(), set(), {}, []
    for row in rows:
        if not isinstance(row, dict):
            raise ArtifactError("Invalid candidate entry")
        cid, tier, minutes = (row.get(name) for name in ("id", "difficulty", "expert_minutes"))
        if not isinstance(cid, str) or not CANDIDATE_ID.fullmatch(cid) or cid in ids:
            raise ArtifactError("Each candidate needs a unique safe id")
        if (not isinstance(tier, str) or tier not in TIERS or type(minutes) is not int
                or not {"easy": 1 <= minutes <= 10, "medium": minutes == 60,
                        "hard": minutes >= 120}[tier]):
            raise ArtifactError("Candidate difficulty and expert_minutes disagree")
        ids.add(cid)
        tiers.add(tier)
        draft = root / cid
        directory(draft)
        read_json(draft / "task-spec.json")
        task = draft / "task"
        directory(task)
        required_file(task / "instruction.md")
        required_file(task / "environment" / "Dockerfile")
        if task_difficulty(task / "task.toml") != tier:
            raise ArtifactError("Candidate task.toml metadata.difficulty must match construction.json")
        # Reject symlinks/special files before copying even in an injected backend.
        list(tree_files(task))
        if tier != "easy":
            try:
                validate_build_context(task)
            except ArtifactError as exc:
                issues.append(f"candidates/{cid}/task: {exc}")
            eligible[cid] = {"id": cid, "difficulty": tier, "expert_minutes": minutes}
    if tiers != TIERS:
        raise ArtifactError("The ten candidates must include easy, medium and hard")
    if {path.name for path in root.iterdir()} != ids:
        raise ArtifactError("candidates/ must contain exactly the registered candidate directories")
    if issues:
        raise ArtifactError("Invalid draft build contexts:\n" + "\n".join(issues)[:6800])
    return eligible


def stage_eligible(response, eligible, target):
    target.mkdir(mode=0o700)
    atomic_json(target / "construction.json", {"status": "ready", "candidates": list(eligible.values())})
    for cid in eligible:
        draft = response / "candidates" / cid
        dst = target / "candidates" / cid
        shutil.copytree(draft / "task", dst / "task")
        shutil.copyfile(draft / "task-spec.json", dst / "task-spec.json")
    return target
