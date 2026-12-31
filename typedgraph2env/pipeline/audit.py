"""Offline Table 2 quality auditor and benchmark decontamination checker (v2)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from typedgraph2env.compiler.blueprint import CompiledTaskBlueprint
from typedgraph2env.hackcheck.static_checks import (
    HackFinding,
    check_contract_alignment,
    check_dockerfile_and_env_hygiene,
    check_py310_ast_compat,
    check_seed_and_paper_leakage,
    check_streaming_leakage,
    scan_solve_solvability,
)
from typedgraph2env.runtime.config import TERMINAL_BENCH_CANARY_GUID

_CANARY_RE = re.compile(re.escape(TERMINAL_BENCH_CANARY_GUID), re.IGNORECASE)
_WORD_RE = re.compile(r"[a-z0-9]+")


def _check_i1_solvability(task_dir: Path) -> dict[str, Any]:
    return scan_solve_solvability(task_dir)


def _summarize_findings(findings: list[HackFinding]) -> dict[str, Any]:
    errors = [f for f in findings if f.severity == "error"]
    return {
        "ok": len(errors) == 0,
        "error_count": len(errors),
        "warning_count": len(findings) - len(errors),
        "findings": [f.to_dict() for f in findings],
    }


def resolve_blueprint_path_for_task(
    task_dir: Path,
    explicit_blueprint: Path | None = None,
) -> Path | None:
    """Locate blueprint.json for offline auditing without requiring it inside the Harbor task package.

    Search order:
      1. Explicit ``--blueprint`` path (if provided and exists).
      2. Sibling sidecar ``<run_dir>/deliverables_meta/<seed_id>/blueprint.json`` when under ``deliverables/``.
      3. Sibling work fallback ``<run_dir>/work/<seed_id>/step2_compile/blueprint.json`` when under ``deliverables/``.
      4. Legacy in-package fallback ``<task_dir>/blueprint.json``.
    """
    if explicit_blueprint is not None:
        exp = Path(explicit_blueprint)
        if exp.is_file():
            return exp

    raw_td = Path(task_dir)
    td = raw_td.resolve()
    if td.parent.name == "deliverables":
        run_root = td.parent.parent
        seed_name = td.name
        sidecar = run_root / "deliverables_meta" / seed_name / "blueprint.json"
        if sidecar.is_file():
            return sidecar
        work_bp = run_root / "work" / seed_name / "step2_compile" / "blueprint.json"
        if work_bp.is_file():
            return work_bp

    legacy = raw_td / "blueprint.json"
    if legacy.is_file():
        return legacy
    return None


def audit_task_dir(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> dict[str, Any]:
    """Run offline Table 2 quality audit over a generated Harbor task directory."""
    task_dir = Path(task_dir)

    i1_solvability = _check_i1_solvability(task_dir)
    i2_leakage = _summarize_findings(
        check_streaming_leakage(task_dir, blueprint)
        + check_seed_and_paper_leakage(task_dir, blueprint)
        + check_dockerfile_and_env_hygiene(task_dir, blueprint)
    )
    i3_findings = check_py310_ast_compat(task_dir) + check_contract_alignment(task_dir, blueprint)
    i3_contract = _summarize_findings(i3_findings)
    i4_difficulty = (
        blueprint.difficulty_profile.to_dict()
        if blueprint is not None and blueprint.difficulty_profile is not None
        else None
    )

    ok = bool(i1_solvability["ok"] and i2_leakage["ok"] and i3_contract["ok"])
    return {
        "ok": ok,
        "task_dir": str(task_dir),
        "blueprint_id": blueprint.blueprint_id if blueprint is not None else None,
        "i1_solvability": i1_solvability,
        "i2_leakage": i2_leakage,
        "i3_contract": i3_contract,
        "i4_difficulty": i4_difficulty,
    }


def compute_ngrams(text: str, n: int = 13) -> set[str]:
    """Compute word-normalized n-grams from text."""
    if n <= 0:
        raise ValueError(f"n must be positive, got {n}")
    words = _WORD_RE.findall(text.lower())
    if len(words) < n:
        return set()
    return {" ".join(words[i : i + n]) for i in range(len(words) - n + 1)}


def _normalize_doi_or_repo(val: str) -> str:
    s = val.strip().lower()
    for prefix in ("https://doi.org/", "http://doi.org/", "doi:"):
        if s.startswith(prefix):
            s = s[len(prefix):]
    return s.strip("/")


def check_decontamination(
    texts: dict[str, str],
    *,
    reference_ngrams_13: set[str] | None = None,
    blacklisted_dois: set[str] | None = None,
) -> dict[str, Any]:
    """Check texts for 13-gram overlap, blacklisted DOI/repo matches, and canary GUIDs."""
    ngram_hits: dict[str, list[str]] = {}
    doi_hits: dict[str, list[str]] = {}
    canary_hits: dict[str, int] = {}

    norm_dois: list[tuple[str, re.Pattern[str]]] = []
    if blacklisted_dois:
        for raw_doi in sorted(blacklisted_dois):
            norm = _normalize_doi_or_repo(raw_doi)
            if not norm:
                continue
            pat = re.compile(rf"(?<![a-z0-9_]){re.escape(norm)}(?![a-z0-9_-])", re.IGNORECASE)
            norm_dois.append((raw_doi, pat))

    for name, text in texts.items():
        if not text:
            continue

        if reference_ngrams_13:
            overlap = sorted(compute_ngrams(text, 13) & reference_ngrams_13)
            if overlap:
                ngram_hits[name] = overlap

        if norm_dois:
            lowered = text.lower()
            matched: list[str] = []
            for raw_doi, pat in norm_dois:
                if pat.search(lowered) or raw_doi.strip().lower() == lowered.strip():
                    matched.append(raw_doi)
            if matched:
                doi_hits[name] = sorted(set(matched))

        c_count = len(_CANARY_RE.findall(text))
        if c_count > 0:
            canary_hits[name] = c_count

    ok = not ngram_hits and not doi_hits and not canary_hits
    return {
        "ok": ok,
        "ngram_hits": ngram_hits,
        "doi_hits": doi_hits,
        "canary_hits": canary_hits,
    }
