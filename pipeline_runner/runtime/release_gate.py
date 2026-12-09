"""Executable clean-room release gate for a cleaned Harbor task package.

``gate(candidate, verified_response, work_dir, previous=None)`` runs the
shipped ``tests/test.sh`` from ``/`` with only the declared artifacts restored
under ``/app``.  It does not execute the agent image, does not use the network,
does not inherit model credentials, and never trusts a fixture's own claim
about its score.

The return value is a JSON-compatible report.  Recoverable verifier artifact
format problems raise :class:`ArtifactError`; controller/isolation failures
raise :class:`InfrastructureFailure`.  A report with ``verdict == "fail"`` is a
normal package failure and is routed to the rework loop by the runner.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import math
import os
import posixpath
import re
import shlex
import shutil
import signal
import sys
import time
import tomllib
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from ..packaging.artifacts import (
    ArtifactError, read_json, relative, release_digest, required_file, tree_files,
)
from ..packaging.build_templates import materialize, read_template
from .failures import InfrastructureFailure

SCHEMA_VERSION = 1
FIXTURE_SCHEMA_VERSION = 1
CASE_ID = re.compile(r"[a-z][a-z0-9_-]{0,63}")
# Leave room for the deterministic ``mutation_<component>`` fixture id.
COMPONENT_ID = re.compile(r"[a-z][a-z0-9_-]{0,53}")
MAX_FIXTURE_BYTES = 64 * 1024 * 1024
MAX_FIXTURES = 48
MAX_FINDINGS = 32
MAX_STATIC_FILES = 4096
MAX_STATIC_BYTES = 2 * 1024 * 1024
MAX_CASE_SECONDS = 600
REWARD_NUMBER = re.compile(
    r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?\Z"
)
REQUIRED_IDS = ("oracle", "missing", "wrong_science")
ANSWER_CHECKS = ("duplicate_answer", "extra_answer", "contradictory_answer")
MUTATION_PREFIX = {"component_mutation": "mutation_", "subitem_mutation": "subitem_"}
STANDARD_KINDS = {*REQUIRED_IDS, *ANSWER_CHECKS, *MUTATION_PREFIX}
CASE_FIELDS = {"id", "kind", "component", "files", "expected"}
EXPECTED_FIELDS = {"min_reward", "max_reward", "exit_zero"}

HARBOR_RULES = (
    "agent-image-test-leak",
    "artifact-log-overlap",
    "invalid-task-config",
    "invalid-task-files",
    "overlapping-artifacts",
    "root-agent",
    "shared-verifier",
    "verifier-network-download",
)
GATE_RULES = (
    "gate-answer-contract",
    "gate-component-mutation",
    "gate-fixture-coverage",
    "gate-missing-reward",
    "gate-oracle-reward",
    "gate-preserved-case",
    "gate-reward-format",
    "gate-test-shebang",
    "gate-verifier-credentials",
    "gate-verifier-exit",
    "gate-verifier-timeout",
    "gate-wrong-science",
)
RULES = tuple(sorted({*HARBOR_RULES, *GATE_RULES}))

_NETWORK_COMMAND = re.compile(
    r"(?:^|[;&|({]\s*|\b(?:sudo|env)\s+)(?:curl|wget|nc|ncat|netcat|telnet|ssh|scp|sftp|"
    r"ftp|ping|dig|nslookup|host)\b(?=[\s;&|)]|$)"
)
_NETWORK_ARGV = re.compile(
    r"[\"'](?:curl|wget|nc|ncat|netcat|telnet|ssh|scp|sftp|ftp|ping|dig|nslookup)[\"']"
)
_NETWORK_INSTALL = re.compile(
    r"\b(?:pip3?|python3?\s+-m\s+pip|apt-get|apt|conda|npm|yum|apk)\s+"
    r"(?:install|add|update|create)\b|\bgit\s+(?:clone|fetch|pull|submodule)\b"
)
_NETWORK_IMPORT = re.compile(
    r"\b(?:import|from)\s+(?:requests|httpx|aiohttp|urllib3|urllib\.request|http\.client|"
    r"socket|ftplib|smtplib|telnetlib|websocket|websockets|boto3|openai|anthropic)\b|"
    r"\b(?:requests|httpx|aiohttp|urllib3)\.(?:get|post|put|delete|request|Session)\b|"
    r"\burlopen\s*\("
)
_NETWORK_URL = re.compile(r"https?://")
_CREDENTIAL = re.compile(
    r"\b(?:ANTHROPIC_(?:API_KEY|AUTH_TOKEN)|OPENAI_API_KEY|AWS_(?:ACCESS_KEY_ID|SECRET_ACCESS_KEY)|"
    r"GOOGLE_APPLICATION_CREDENTIALS|CLAUDE_CODE_OAUTH_TOKEN|HARBOR_(?:API_KEY|TOKEN))\b"
)
_SHELL_SHEBANG = re.compile(
    r"#!\s*(?:\S*/)?(?:env\s+)?(?:-S\s+)?(?:ba|da|a|k)?sh\b"
)
_STDERR_DIAGNOSTIC = re.compile(
    r"(?:ModuleNotFoundError|ImportError|SyntaxError|FileNotFoundError|PermissionError|"
    r"OSError|Permission denied|command not found|No such file|not writable|unreadable|"
    r"no python|python3?\s+unavailable|cannot open shared object file|cannot create|"
    r"verifier(?:[- ]|\s+infrastructure\s+)error|verification\s+(?:error|failure))",
    re.IGNORECASE,
)


def _finding(rule, issue, evidence, action, case_id=None, finding_id=None):
    item = {
        "id": finding_id or rule,
        "rule": rule,
        "issue": issue,
        "evidence": evidence,
        "action": action,
    }
    if case_id:
        item["case_id"] = case_id
    return item


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


@dataclass(frozen=True)
class Component:
    id: str
    weight: float


@dataclass(frozen=True)
class Expected:
    min_reward: float
    max_reward: float
    exit_zero: bool


@dataclass(frozen=True)
class Fixture:
    id: str
    kind: str
    component: str | None
    files: tuple[tuple[str, str], ...]
    expected: Expected
    preserved: bool = False


@dataclass(frozen=True)
class Suite:
    cases: tuple[Fixture, ...]
    digest: str
    manifest: dict
    answer_checks: dict
    preserved: tuple[str, ...] = ()
    superseded: tuple[str, ...] = ()


@dataclass
class CaseRun:
    case: Fixture
    case_root: Path
    tests_dir: Path
    logs_dir: Path
    work_dir: Path
    timeout_sec: float


@dataclass
class CaseResult:
    exit_code: int | None
    timed_out: bool
    duration_ms: int
    reward: float | None
    reward_error: str | None
    stderr_hint: str | None = None


def _task_config(candidate):
    path = candidate / "task.toml"
    if path.is_symlink() or not path.is_file():
        raise ArtifactError("Missing regular task.toml")
    try:
        with path.open("rb") as stream:
            config = tomllib.load(stream)
    except (OSError, ValueError, RecursionError) as exc:
        raise ArtifactError("Invalid task.toml") from exc
    if not isinstance(config, dict):
        raise ArtifactError("Invalid task.toml")
    return config


def _artifact_paths(config):
    entries = config.get("artifacts")
    if not isinstance(entries, list) or not entries:
        raise ArtifactError("task.toml must declare at least one answer artifact")
    paths = set()
    for entry in entries:
        source = entry if isinstance(entry, str) else entry.get("source") if isinstance(entry, dict) else None
        if not isinstance(source, str) or not source.startswith("/"):
            raise ArtifactError("Harbor artifacts must use absolute source paths")
        parts = PurePosixPath(source).parts
        if ".." in parts:
            raise ArtifactError("Harbor artifact paths must not contain '..'")
        normalized = posixpath.normpath(source)
        if normalized == "/":
            raise ArtifactError("Harbor artifact paths must name an answer file or directory")
        paths.add(normalized)
    return tuple(sorted(paths))


def _load_scoring_plan(response, *, legacy):
    plan = read_json(response / "scoring-plan.json")
    raw = plan.get("components")
    if isinstance(raw, dict):
        rows = [{"id": key, "weight": value} for key, value in raw.items()]
    elif isinstance(raw, list):
        rows = raw
    else:
        raise ArtifactError("scoring-plan.json must declare a components array or object")
    if not 1 <= len(rows) <= 32:
        raise ArtifactError("scoring-plan.json must declare between 1 and 32 components")
    components, seen, total = [], set(), 0.0
    for row in rows:
        if not isinstance(row, dict):
            raise ArtifactError("Each scoring-plan component must be an object")
        cid = row.get("id", row.get("name"))
        weight = row.get("weight")
        if not isinstance(cid, str) or not COMPONENT_ID.fullmatch(cid) or cid in seen:
            raise ArtifactError("Scoring component ids must be unique lowercase identifiers")
        if not _finite(weight) or not 0 <= weight <= 1:
            raise ArtifactError(f"Scoring component {cid} needs a finite weight between 0 and 1")
        seen.add(cid)
        total += weight
        components.append(Component(cid, float(weight)))
    if abs(total - 1.0) > 1e-6:
        raise ArtifactError(
            "scoring-plan.json component weights must sum to 1.0 "
            f"(observed {total:.6f}); do not leave a silently dropped component"
        )
    checks = plan.get("answer_contract_checks")
    if checks is None:
        return tuple(components), {}
    if not isinstance(checks, dict) or set(checks) - set(ANSWER_CHECKS):
        raise ArtifactError(
            "scoring-plan.json answer_contract_checks may only declare duplicate_answer, extra_answer "
            "and contradictory_answer"
        )
    scored = {component.id for component in components if component.weight > 0}
    for name, entry in checks.items():
        if isinstance(entry, dict) and set(entry) == {"component"}:
            component = entry["component"]
            if isinstance(component, str) and component in scored:
                continue
        if isinstance(entry, dict) and set(entry) == {"not_applicable"}:
            reason = entry["not_applicable"]
            if isinstance(reason, str) and reason.strip() and len(reason) <= 400:
                continue
        raise ArtifactError(
            f"answer_contract_checks.{name} must name a positive-weight component via component "
            "or explain why the case cannot apply via not_applicable (max 400 characters)"
        )
    return tuple(components), checks


def _declared_artifact(destination, artifacts):
    for path in artifacts:
        if destination == path or destination.startswith(path.rstrip("/") + "/"):
            return path
    return None


def _fixture_source(response, source):
    if not isinstance(source, str):
        raise ArtifactError("Fixture files values must be relative path strings")
    try:
        rel = relative(source)
    except ArtifactError as exc:
        raise ArtifactError("Fixture files values must be safe relative paths") from exc
    if rel.parts[0] != "fixtures":
        raise ArtifactError("Fixture files must live under outbox/fixtures/")
    path = response / rel
    try:
        if path.is_symlink():
            raise ArtifactError("Fixture files must not be symlinks")
        if path.is_dir():
            total = 0
            for item in tree_files(path):
                total += item.stat().st_size
            if total > MAX_FIXTURE_BYTES:
                raise ArtifactError("Fixture directory exceeds the size limit")
        else:
            required_file(path)
            if path.stat().st_size > MAX_FIXTURE_BYTES:
                raise ArtifactError("Fixture file exceeds the size limit")
    except ArtifactError:
        raise
    except OSError as exc:
        raise ArtifactError("Fixture file is unreadable") from exc
    return path


def _expected(kind, component, value, weight):
    if value is None:
        value = {}
    if not isinstance(value, dict):
        raise ArtifactError("Fixture expected must be an object")
    if set(value) - EXPECTED_FIELDS:
        raise ArtifactError("Fixture expected has unknown fields")
    if kind == "oracle":
        low, high, exit_zero = 0.99, 1.0, True
    elif kind == "missing":
        low, high, exit_zero = 0.0, 0.0, False
    elif kind == "wrong_science":
        low, high, exit_zero = 0.0, 0.5, False
    elif kind == "component_mutation":
        low = 0.0
        high = 1.0 - max(0.005, 0.25 * weight)
        exit_zero = False
    else:
        low, high, exit_zero = 0.0, 1.0, False
    low = value.get("min_reward", low)
    high = value.get("max_reward", high)
    exit_zero = value.get("exit_zero", exit_zero)
    if not _finite(low) or not _finite(high) or not 0 <= low <= high <= 1:
        raise ArtifactError("Fixture expected rewards must be ordered finite numbers in [0, 1]")
    if type(exit_zero) is not bool:
        raise ArtifactError("Fixture expected.exit_zero must be a boolean")
    if kind == "oracle" and low < 0.99:
        raise ArtifactError("The oracle must expect a reward of at least 0.99")
    if kind == "missing" and high > 0.01:
        raise ArtifactError("The missing fixture must expect a zero reward")
    if kind == "wrong_science" and high > 0.5:
        raise ArtifactError("A schema-valid wrong-science answer must score at most 0.5")
    if kind == "component_mutation":
        cap = 1.0 - max(0.005, 0.25 * weight)
        if high > cap + 1e-12:
            raise ArtifactError(
                "A component mutation must lower the reward by at least a quarter of the component weight"
            )
    return Expected(float(low), float(high), exit_zero)


def _json_shape(value):
    if isinstance(value, dict):
        return {key: _json_shape(item) for key, item in value.items()}
    if isinstance(value, list):
        return ["list", _json_shape(value[0]) if value else None]
    if isinstance(value, bool):
        return "bool"
    if value is None:
        return "null"
    if type(value) in (int, float):
        return "number"
    return "string"


def _shape_mismatch(expected, actual, path="$"):
    """Return a concise path mismatch string if JSON shapes differ, or None.

    Empty lists are compatible with any list, and ``null`` is compatible with
    any JSON type so nullable fields in oracle or mutated fixtures do not cause
    false schema rejections.
    """
    if expected == "null" or actual == "null":
        return None
    if isinstance(expected, dict) and isinstance(actual, dict):
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        if missing or extra:
            parts = []
            if missing:
                parts.append(f"missing keys {missing[:6]}")
            if extra:
                parts.append(f"extra keys {extra[:6]}")
            return f"at {path}: " + ", ".join(parts)
        for key in expected:
            diff = _shape_mismatch(expected[key], actual[key], f"{path}.{key}")
            if diff is not None:
                return diff
        return None
    if isinstance(expected, list) and isinstance(actual, list):
        if expected[1] is None or actual[1] is None:
            return None
        return _shape_mismatch(expected[1], actual[1], f"{path}[0]")
    if expected != actual:
        return f"at {path}: expected {expected}, got {actual}"
    return None


def _shapes_compatible(expected, actual):
    """Compare JSON shapes while allowing empty lists and nullable fields."""
    return _shape_mismatch(expected, actual) is None


def _json_document(path):
    try:
        if path.stat().st_size > 8 * 1024 * 1024:
            return None
        return json.loads(
            path.read_text(encoding="utf-8"),
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError("non-finite")),
        )
    except (OSError, ValueError, UnicodeDecodeError):
        return None


def _validate_fixture_shapes(by_id):
    """A wrong-science or mutation fixture must keep the oracle's JSON shape."""
    oracle = by_id["oracle"]
    oracle_files = dict(oracle.files)
    for case in by_id.values():
        if case.kind == "missing":
            continue
        if case.kind in ANSWER_CHECKS:
            # These cases intentionally may violate the answer shape.
            if {destination for destination, _ in case.files} != oracle_files.keys():
                raise ArtifactError(f"Fixture {case.id} must provide the same artifact paths as the oracle")
            if all(_same_artifact(source, oracle_files[destination]) for destination, source in case.files):
                raise ArtifactError(f"Fixture {case.id} must differ from the oracle")
            continue
        for destination, source in case.files:
            reference = oracle_files.get(destination)
            if reference is None or source.is_dir() or reference.is_dir():
                continue
            expected = _json_document(reference)
            if expected is None:
                continue
            actual = _json_document(source)
            if actual is None:
                raise ArtifactError(
                    f"Fixture {case.id} is not valid finite JSON at {destination}; "
                    "a wrong-science or mutation answer must be schema-valid"
                )
            mismatch = _shape_mismatch(_json_shape(expected), _json_shape(actual))
            if mismatch is not None:
                raise ArtifactError(
                    f"Fixture {case.id} does not keep the oracle JSON schema at {destination} "
                    f"({mismatch}); a wrong-science or mutation answer must be schema-valid"
                )


def _same_artifact(source, reference):
    if source.is_dir() and reference.is_dir():
        return release_digest(source) == release_digest(reference)
    if not source.is_file() or not reference.is_file() or source.stat().st_size != reference.stat().st_size:
        return False
    with source.open("rb") as actual, reference.open("rb") as expected:
        return hashlib.file_digest(actual, "sha256").digest() == hashlib.file_digest(expected, "sha256").digest()


def _check_fixture_fields(manifest, rows, weights, preserved):
    """Report independent schema errors together, before inspecting fixture data."""
    issues = []
    if type(manifest.get("schema_version")) is not int or manifest["schema_version"] != FIXTURE_SCHEMA_VERSION:
        issues.append("fixtures.json schema_version must be 1")
    seen = set()
    for index, row in enumerate(rows):
        loc = f"cases[{index}]"
        if not isinstance(row, dict):
            issues.append(f"{loc}: expected an object")
            continue
        cid, kind, component = (row.get(key) for key in ("id", "kind", "component"))
        if isinstance(cid, str) and CASE_ID.fullmatch(cid):
            loc += f" ({cid})"
            if cid in seen:
                issues.append(f"{loc}: duplicate fixture id")
            seen.add(cid)
        else:
            issues.append(f"{loc}.id: expected a lowercase fixture id")
            cid = None
        extra = set(row) - CASE_FIELDS
        if extra:
            # Quote only safe short field names, not model-controlled data.
            names = sorted(name for name in extra if re.fullmatch(r"[a-zA-Z0-9_-]{1,40}", name))[:8]
            suffix = f" ({', '.join(names)})" if names else ""
            issues.append(f"{loc}: unknown fields{suffix}")
        expected_kind = _fixture_kind(cid)
        if expected_kind and kind != expected_kind:
            issues.append(f"{loc}.kind: use {expected_kind!r} (not an id or positive/negative)")
        elif not isinstance(kind, str) or kind not in STANDARD_KINDS:
            issues.append(f"{loc}.kind: use a documented fixture kind")
        mutation_kind = expected_kind if expected_kind in MUTATION_PREFIX else (
            kind if isinstance(kind, str) and kind in MUTATION_PREFIX else None
        )
        if mutation_kind:
            if not isinstance(component, str) or not COMPONENT_ID.fullmatch(component):
                issues.append(f"{loc}.component: required scoring-plan component id")
            elif cid not in preserved and component not in weights:
                issues.append(f"{loc}.component: not in scoring-plan.json")
            elif cid and cid != f"{MUTATION_PREFIX[mutation_kind]}{component}":
                issues.append(f"{loc}.id: use {MUTATION_PREFIX[mutation_kind]}{component}")
        elif component is not None:
            issues.append(f"{loc}.component: only allowed for component mutations")
        files = row.get("files")
        if not isinstance(files, dict):
            issues.append(f"{loc}.files: expected an object mapping answer paths to fixture paths")
        elif cid == "missing" and files:
            issues.append(f"{loc}.files: use an empty object for missing")
        elif expected_kind and cid != "missing" and not files:
            issues.append(f"{loc}.files: supply at least one answer artifact")
        expected = row.get("expected")
        if expected is not None:
            if not isinstance(expected, dict) or set(expected) - EXPECTED_FIELDS:
                issues.append(f"{loc}.expected: omit it or use only min_reward, max_reward, exit_zero")
    if issues:
        message = "\n".join(issues[:40])
        if len(issues) > 40:
            message += f"\n… and {len(issues) - 40} more issues"
        raise ArtifactError("Invalid fixture manifest:\n" + message)


def _fixture_kind(case_id):
    if case_id in REQUIRED_IDS or case_id in ANSWER_CHECKS:
        return case_id
    return next((kind for kind, prefix in MUTATION_PREFIX.items()
                 if case_id and case_id.startswith(prefix)), None)


def _fixture_ids(components, preserved, answer_checks):
    return set(REQUIRED_IDS) | set(preserved) | {
        f"mutation_{item.id}" for item in components if item.weight > 0
    } | {name for name, entry in answer_checks.items() if "component" in entry}


def _sample_manifest(response, components, preserved, artifacts, answer_checks):
    """Build the fixed manifest from cases containing only task answer files."""
    root = response / "fixtures"
    if root.is_symlink() or not root.is_dir():
        raise ArtifactError("Deliver answer samples under outbox/fixtures/<case-id>/<artifact-path>")
    list(tree_files(root))  # Reject symlinks, special files and oversized trees before reading.
    required = _fixture_ids(components, preserved, answer_checks)
    optional = {f"subitem_{item.id}" for item in components if item.weight > 0}
    found = {path.name: path for path in root.iterdir()}
    unexpected = sorted(set(found) - required - optional)
    if unexpected:
        sample = ", ".join(unexpected[:12])
        extra = f" (+{len(unexpected) - 12} more)" if len(unexpected) > 12 else ""
        raise ArtifactError(
            f"outbox/fixtures/ contains unexpected entries ({sample}{extra}); "
            "use only the documented case directories"
        )
    cases, issues = [], []
    for cid in sorted(required | (optional & found.keys())):
        kind = _fixture_kind(cid)
        if kind is None:
            raise ArtifactError(f"Cannot generate fixture for preserved case {cid}")
        row = {"id": cid, "kind": kind, "files": {}}
        if kind in MUTATION_PREFIX:
            row["component"] = cid.removeprefix(MUTATION_PREFIX[kind])
        folder = found.get(cid)
        if cid == "missing":
            if folder is not None and (not folder.is_dir() or any(folder.iterdir())):
                issues.append("fixtures/missing must be omitted or empty")
        elif folder is None or not folder.is_dir():
            issues.append(f"Missing fixture directory: fixtures/{cid}/")
        else:
            for path in tree_files(folder):
                destination = "/" + path.relative_to(folder).as_posix()
                if not _declared_artifact(destination, artifacts):
                    issues.append(f"fixtures/{cid} has a file outside the declared artifact paths")
                    break
            for artifact in artifacts:
                if (folder / artifact.lstrip("/")).exists():
                    row["files"][artifact] = f"fixtures/{cid}{artifact}"
                else:
                    issues.append(f"Missing sample: fixtures/{cid}{artifact}")
        cases.append(row)
    if issues:
        raise ArtifactError("Invalid fixture samples:\n" + "\n".join(issues[:40]))
    return {"schema_version": FIXTURE_SCHEMA_VERSION, "cases": cases}


def _read_fixtures(response, preserved, artifacts, *, samples_only=False):
    path = response / "fixtures.json"
    legacy = not samples_only and (path.exists() or path.is_symlink())
    components, answer_checks = _load_scoring_plan(response, legacy=legacy)
    weights = {item.id: item.weight for item in components}
    scored_ids = {item.id for item in components if item.weight > 0}
    active_preserved, superseded = _scope_preserved(preserved, scored_ids)
    # Archived verifier handoffs used an explicit manifest. New runs request
    # samples only; both routes retain the same executable scoring checks.
    manifest = read_json(path) if legacy else _sample_manifest(
        response, components, active_preserved, artifacts, answer_checks,
    )
    rows = manifest.get("cases")
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_FIXTURES:
        raise ArtifactError("fixtures.json cases must be a non-empty array")
    by_id, cases, total = {}, [], 0
    for case_id in ANSWER_CHECKS:
        if case_id in active_preserved and case_id in answer_checks and "component" not in answer_checks[case_id]:
            raise ArtifactError(f"answer_contract_checks.{case_id} must name a scored component for the preserved case")
    _check_fixture_fields(manifest, rows, weights, active_preserved)
    for row in rows:
        case_id = row["id"]
        kind = row["kind"]
        component = row.get("component")
        files = row["files"]
        entries = []
        for destination, source in files.items():
            if not isinstance(destination, str) or not destination.startswith("/"):
                raise ArtifactError(f"Fixture {case_id} destinations must be absolute paths")
            parts = PurePosixPath(destination).parts
            if ".." in parts or posixpath.normpath(destination) == "/":
                raise ArtifactError(f"Fixture {case_id} has an unsafe destination")
            normalized = posixpath.normpath(destination)
            if _declared_artifact(normalized, artifacts) is None:
                raise ArtifactError(
                    f"Fixture {case_id} destination {normalized} is not a declared task artifact"
                )
            item = _fixture_source(response, source)
            entries.append((normalized, item))
            total += item.stat().st_size if item.is_file() else sum(
                path.stat().st_size for path in tree_files(item)
            )
            if total > MAX_FIXTURE_BYTES:
                raise ArtifactError("Fixtures exceed the total size limit")
        if kind == "missing" and entries:
            raise ArtifactError(f"Fixture {case_id} is missing and must not provide files")
        if kind != "missing" and not entries:
            raise ArtifactError(f"Fixture {case_id} must provide at least one answer file")
        if kind in ANSWER_CHECKS:
            component = answer_checks.get(kind, {}).get("component")
        weight = weights.get(component, 0.0)
        case = Fixture(
            case_id, kind, component, tuple(entries),
            _expected(kind, component, row.get("expected"), weight),
            case_id in active_preserved,
        )
        by_id[case_id] = case
        cases.append(case)

    required = _fixture_ids(components, active_preserved, answer_checks)
    missing = sorted(required - set(by_id))
    if missing:
        raise ArtifactError(
            "fixtures.json is missing required cases: " + ", ".join(missing)
        )
    optional = {f"subitem_{item.id}" for item in components if item.weight > 0}
    unexpected = sorted(set(by_id) - required - optional)
    if unexpected:
        raise ArtifactError(
            "fixtures.json has cases that are not part of the standard set: "
            + ", ".join(unexpected)
        )

    oracle = by_id["oracle"]
    provided = {destination for destination, _ in oracle.files}
    uncovered = [
        artifact for artifact in artifacts
        if not any(
            destination == artifact or destination.startswith(artifact.rstrip("/") + "/")
            for destination in provided
        )
    ]
    if uncovered:
        raise ArtifactError(
            "The oracle fixture does not provide every declared artifact path: "
            + ", ".join(uncovered)
        )
    _validate_fixture_shapes(by_id)

    digest = hashlib.sha256()
    digest.update(path.read_bytes() if legacy else json.dumps(
        manifest, sort_keys=True, separators=(",", ":"),
    ).encode())
    if answer_checks:
        digest.update(json.dumps(answer_checks, sort_keys=True, separators=(",", ":")).encode())
    for case in sorted(cases, key=lambda item: item.id):
        for destination, source in sorted(case.files):
            if source.is_file():
                digest.update(f"file\0{case.id}\0{destination}\0".encode("ascii"))
                with source.open("rb") as stream:
                    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                        digest.update(chunk)
            else:
                for item in sorted(tree_files(source)):
                    rel = item.relative_to(source).as_posix()
                    digest.update(f"dir\0{case.id}\0{destination}\0{rel}\0".encode("ascii"))
                    with item.open("rb") as stream:
                        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                            digest.update(chunk)
    return Suite(
        tuple(cases), digest.hexdigest(), manifest, answer_checks,
        active_preserved, superseded,
    )


def _preserved(previous):
    if previous is None:
        return ()
    if isinstance(previous, (str, os.PathLike)):
        path = Path(previous)
        if not path.exists():
            raise ArtifactError("Previous regression report is missing")
        previous = read_json(path)
    if isinstance(previous, dict) and isinstance(previous.get("report"), dict):
        previous = previous["report"]
    if isinstance(previous, dict):
        ids = set()
        rows = previous.get("cases")
        if isinstance(rows, list):
            for row in rows:
                if isinstance(row, dict) and row.get("status") != "pass":
                    ids.add(row.get("id"))
        for key in ("preserve_cases", "preserved_cases"):
            rows = previous.get(key)
            if isinstance(rows, list):
                ids.update(rows)
        findings = previous.get("findings")
        if isinstance(findings, list):
            for item in findings:
                if isinstance(item, dict) and item.get("case_id"):
                    ids.add(item["case_id"])
    elif isinstance(previous, (list, tuple, set)):
        ids = set()
        for row in previous:
            if isinstance(row, dict):
                ids.add(row.get("case_id") or row.get("id"))
            else:
                ids.add(row)
    else:
        raise ArtifactError("Previous regression evidence must be a report, path or case id list")
    result = []
    for case_id in sorted(ids):
        if not isinstance(case_id, str) or not CASE_ID.fullmatch(case_id):
            raise ArtifactError("Previous regression report contains an invalid case id")
        result.append(case_id)
    return tuple(result)


def _scope_preserved(preserved, scored_components):
    """Drop prior mutation cases whose component IDs no longer exist in scoring-plan.json."""
    active, superseded = [], []
    for case_id in preserved:
        kind = _fixture_kind(case_id)
        if kind in MUTATION_PREFIX:
            component = case_id.removeprefix(MUTATION_PREFIX[kind])
            if component not in scored_components:
                superseded.append(case_id)
                continue
        active.append(case_id)
    return tuple(active), tuple(superseded)


def _static_config_findings(config, artifacts):
    findings = []
    agent = config.get("agent") if isinstance(config.get("agent"), dict) else {}
    verifier = config.get("verifier") if isinstance(config.get("verifier"), dict) else {}
    user = agent.get("user")
    if user == 0 or user == "root" or user == "0":
        findings.append(_finding(
            "root-agent", "The agent image runs as root.", "[agent].user",
            "Create and use an explicit non-root agent account.",
        ))
    if verifier.get("environment_mode") != "separate":
        findings.append(_finding(
            "shared-verifier", "The verifier is not explicitly isolated.",
            "[verifier].environment_mode",
            "Set environment_mode = \"separate\" and keep grading files in tests/.",
        ))
    environment = verifier.get("environment") if isinstance(verifier.get("environment"), dict) else {}
    if environment.get("docker_image"):
        findings.append(_finding(
            "invalid-task-files",
            "A prebuilt verifier image cannot be checked by this clean-room gate.",
            "[verifier.environment].docker_image",
            "Use the task environment image with the shipped tests/ tree.",
        ))
    for first, second in zip(artifacts, artifacts[1:]):
        if second.startswith(first.rstrip("/") + "/"):
            findings.append(_finding(
                "overlapping-artifacts",
                "Two artifact paths overlap.",
                f"{first} and {second}",
                "Collect a single file or directory root instead of both.",
            ))
    for path in artifacts:
        if path == "/logs" or (
            path.startswith("/logs/")
            and path != "/logs/artifacts"
            and not path.startswith("/logs/artifacts/")
        ):
            findings.append(_finding(
                "artifact-log-overlap",
                "An artifact is collected from the verifier log tree.",
                path,
                "Keep answers under /app or /logs/artifacts only.",
            ))
    return findings


def _test_script(candidate):
    path = candidate / "tests" / "test.sh"
    if path.is_symlink() or not path.is_file():
        raise ArtifactError("Missing regular tests/test.sh")
    if path.stat().st_size <= 0:
        raise ArtifactError("tests/test.sh is empty")
    try:
        with path.open("rb") as stream:
            head = stream.read(256).decode("utf-8", "replace")
    except OSError as exc:
        raise ArtifactError("tests/test.sh is unreadable") from exc
    first = head.splitlines()[0] if head.splitlines() else ""
    if not _SHELL_SHEBANG.match(first):
        return [_finding(
            "gate-test-shebang",
            "tests/test.sh does not start with a shell shebang.",
            "tests/test.sh:1",
            "Use a shell shebang such as #!/usr/bin/env bash; Harbor executes this file directly.",
        )]
    return []


def _text_files(root):
    seen = 0
    for path in sorted(root.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        if seen >= MAX_STATIC_FILES:
            return
        try:
            if path.stat().st_size > MAX_STATIC_BYTES:
                continue
            data = path.read_bytes()
        except OSError:
            continue
        if b"\x00" in data:
            continue
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            continue
        seen += 1
        yield path, text


_PY311_ONLY_MODULES = frozenset({"tomllib"})
_PY311_APIS = {
    ("datetime", "UTC"): "datetime.timezone.utc",
    ("itertools", "batched"): "a Python 3.10 loop/slicing helper",
    ("enum", "StrEnum"): "(str, enum.Enum)",
    ("math", "cbrt"): "x ** (1 / 3) with sign handling",
    ("math", "exp2"): "2 ** x",
}


def _is_import_fallback(handler):
    if handler.type is None:
        return True
    names = []
    if isinstance(handler.type, ast.Tuple):
        names.extend(
            item.id for item in handler.type.elts if isinstance(item, ast.Name)
        )
    elif isinstance(handler.type, ast.Name):
        names.append(handler.type.id)
    return any(name in {"ImportError", "ModuleNotFoundError", "AttributeError", "Exception"} for name in names)


def _is_type_checking_guard(test):
    if isinstance(test, ast.Name):
        return test.id == "TYPE_CHECKING"
    if isinstance(test, ast.Attribute):
        return test.attr == "TYPE_CHECKING"
    return False


def _unguarded_imports(tree, allowed):
    found = []

    def walk(node, guarded=False):
        if isinstance(node, ast.Try):
            try_guarded = guarded or any(_is_import_fallback(h) for h in node.handlers)
            for child in node.body:
                walk(child, try_guarded)
            for handler in node.handlers:
                walk(handler, guarded)
            for child in node.orelse:
                walk(child, guarded)
            for child in node.finalbody:
                walk(child, guarded)
            return
        if isinstance(node, ast.If) and _is_type_checking_guard(node.test):
            for child in node.orelse:
                walk(child, guarded)
            return
        if not guarded:
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    if top not in allowed:
                        found.append((node.lineno, top))
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                top = node.module.split(".", 1)[0]
                if top not in allowed:
                    found.append((node.lineno, top))
        for child in ast.iter_child_nodes(node):
            walk(child, guarded)

    walk(tree)
    return found


def _unguarded_py311_apis(tree):
    """Flag Python 3.11+ stdlib symbols that break on Ubuntu 22.04 Python 3.10."""
    found = []
    module_aliases = {}

    def walk(node, guarded=False):
        if isinstance(node, ast.Try):
            try_guarded = guarded or any(_is_import_fallback(h) for h in node.handlers)
            for child in node.body:
                walk(child, try_guarded)
            for handler in node.handlers:
                walk(handler, guarded)
            for child in node.orelse:
                walk(child, guarded)
            for child in node.finalbody:
                walk(child, guarded)
            return
        if isinstance(node, ast.If) and _is_type_checking_guard(node.test):
            for child in node.orelse:
                walk(child, guarded)
            return
        if isinstance(node, ast.Import):
            for alias in node.names:
                local = alias.asname or alias.name.split(".", 1)[0]
                if alias.name in {"datetime", "itertools", "enum", "math"}:
                    module_aliases[local] = alias.name
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            if not guarded:
                for alias in node.names:
                    key = (node.module, alias.name)
                    if key in _PY311_APIS:
                        found.append((node.lineno, f"{node.module}.{alias.name}", _PY311_APIS[key]))
        elif not guarded and isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            mod = module_aliases.get(node.value.id)
            if mod is not None and (mod, node.attr) in _PY311_APIS:
                key = (mod, node.attr)
                found.append((node.lineno, f"{mod}.{node.attr}", _PY311_APIS[key]))
        for child in ast.iter_child_nodes(node):
            walk(child, guarded)

    walk(tree)
    return found


def _check_tests_stdlib(candidate):
    """Fail fast in verifier repair when tests/*.py use non-stdlib or Python 3.11+ features."""
    tests = candidate / "tests"
    if not tests.is_dir() or tests.is_symlink():
        return
    local_modules = {
        path.stem
        for path in tests.rglob("*")
        if not path.is_symlink() and path.is_file() and path.suffix == ".py"
    } | {
        path.name
        for path in tests.iterdir()
        if not path.is_symlink() and path.is_dir()
    }
    allowed = (sys.stdlib_module_names - _PY311_ONLY_MODULES) | {"__future__"} | local_modules
    issues = []
    for path, text in _text_files(tests):
        if path.suffix != ".py":
            continue
        rel = path.relative_to(candidate).as_posix()
        try:
            tree = ast.parse(text, filename=rel, feature_version=(3, 10))
        except SyntaxError as exc:
            issues.append(f"{rel}:{exc.lineno or 1}: invalid Python 3.10 syntax ({exc.msg})")
            continue
        for lineno, module in _unguarded_imports(tree, allowed):
            if module in _PY311_ONLY_MODULES:
                issues.append(f"{rel}:{lineno}: Python 3.11+ stdlib module '{module}' is unavailable on Ubuntu 22.04 Python 3.10")
            else:
                issues.append(f"{rel}:{lineno}: non-stdlib import '{module}'")
            if len(issues) >= 12:
                break
        if len(issues) < 12:
            for lineno, api, replacement in _unguarded_py311_apis(tree):
                issues.append(
                    f"{rel}:{lineno}: Python 3.11+ API '{api}' is unavailable on Python 3.10 (use {replacement})"
                )
                if len(issues) >= 12:
                    break
        if len(issues) >= 12:
            break
    if issues:
        raise ArtifactError(
            "Clean-room verifier tests/ only has the host shell and Python 3.10 standard library (Ubuntu 22.04):\n"
            + "\n".join(issues)
            + "\nRewrite verifier scripts using Python 3.10 standard library modules only "
            "(or move external-format decoding into private BUILD/VERIFY reference prep)."
        )


def _lexical_findings(candidate):
    findings = []
    network = credential = 0
    tests = candidate / "tests"
    if not tests.is_dir():
        return findings
    for path, text in _text_files(tests):
        relative_name = path.relative_to(candidate).as_posix()
        is_python = path.suffix.lower() == ".py"
        for number, line in enumerate(text.splitlines(), 1):
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            network_line = bool(
                (not is_python and _NETWORK_COMMAND.search(stripped))
                or _NETWORK_ARGV.search(stripped)
                or _NETWORK_INSTALL.search(stripped)
                or _NETWORK_IMPORT.search(stripped)
                or (_NETWORK_URL.search(stripped) and any(
                    token in stripped for token in ("curl", "wget", "urlopen", "requests", "httpx")
                ))
            )
            if network_line and network < 8:
                network += 1
                findings.append(_finding(
                    "verifier-network-download",
                    "The verifier appears to use the network or install a runtime dependency.",
                    f"{relative_name}:{number}",
                    "Bake every dependency into the image and score only local files.",
                ))
            if _CREDENTIAL.search(stripped) and credential < 8:
                credential += 1
                findings.append(_finding(
                    "gate-verifier-credentials",
                    "The verifier references a service credential.",
                    f"{relative_name}:{number}",
                    "Remove verifier credentials; use a deterministic local scorer.",
                ))
    return findings


def _remove(path):
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def _copy_artifact(source, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    if source.is_dir():
        _remove(destination)
        shutil.copytree(source, destination)
        for item in destination.rglob("*"):
            if item.is_dir():
                item.chmod(0o755)
            else:
                item.chmod(0o755 if item.stat().st_mode & 0o111 else 0o644)
    else:
        _remove(destination)
        shutil.copy2(source, destination)
        destination.chmod(0o755 if source.stat().st_mode & 0o111 else 0o644)


def _artifact_target(case_dir, root, artifact):
    if artifact == "/logs":
        return case_dir / "logs"
    if artifact.startswith("/logs/"):
        return case_dir / "logs" / artifact.removeprefix("/logs/")
    return root / artifact.lstrip("/")


def _prepare_case(case, base_root, artifacts, case_dir):
    root = case_dir / "root"
    # A real copy, not a hardlink: the verifier runs with a writable /app and
    # must not be able to change the environment for later fixtures.
    shutil.copytree(base_root, root)
    (case_dir / "logs" / "verifier").mkdir(parents=True, exist_ok=True)
    for artifact in artifacts:
        target = _artifact_target(case_dir, root, artifact)
        if case.kind == "missing" or not any(
            destination == artifact or destination.startswith(artifact.rstrip("/") + "/")
            for destination, _ in case.files
        ):
            _remove(target)
    for destination, source in case.files:
        target = _artifact_target(case_dir, root, destination)
        _copy_artifact(source, target)
    (case_dir / "logs" / "verifier").mkdir(parents=True, exist_ok=True)
    if not (root / "app").exists():
        (root / "app").mkdir(parents=True)
    for folder, child in ((root / "home", "agent"), (root / "var", "tmp")):
        if folder.is_dir():
            (folder / child).mkdir(parents=True, exist_ok=True)
    return root


def _prepare_tests(candidate, work_dir):
    source = candidate / "tests"
    target = work_dir / "tests"
    shutil.copytree(source, target)
    for item in target.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        else:
            item.chmod(0o755 if item.name.endswith(".sh") or item.stat().st_mode & 0o111 else 0o644)
    return target


def _prepare_root(work_dir):
    root = work_dir / "root"
    for name in ("app", "tests", "logs/verifier", "tmp", "dev", "proc", "sys",
                 "usr", "workspace", "root", "home/agent", "var/tmp", "run"):
        (root / name).mkdir(parents=True, exist_ok=True)
    for link, target in (
        ("bin", "usr/bin"), ("sbin", "usr/sbin"), ("lib", "usr/lib"), ("lib64", "usr/lib64"),
    ):
        path = root / link
        if not path.exists():
            path.symlink_to(target)
    etc = root / "etc"
    etc.mkdir(exist_ok=True)
    (etc / "passwd").write_text(
        "root:x:0:0:root:/root:/bin/sh\nagent:x:1000:1000:agent:/home/agent:/bin/sh\n",
        encoding="utf-8",
    )
    (etc / "group").write_text("root:x:0:\nagent:x:1000:\n", encoding="utf-8")
    (etc / "hosts").write_text("127.0.0.1 localhost\n", encoding="utf-8")
    (etc / "nsswitch.conf").write_text("hosts: files\n", encoding="utf-8")
    (etc / "resolv.conf").write_text("", encoding="utf-8")
    for name in ("ld.so.cache", "localtime"):
        source = Path("/etc") / name
        if source.is_file():
            try:
                shutil.copyfile(source, etc / name)
            except OSError:
                pass
    alternatives = Path("/etc/alternatives")
    if alternatives.is_dir() and not alternatives.is_symlink():
        target_dir = etc / "alternatives"
        target_dir.mkdir(exist_ok=True)
        for entry in alternatives.iterdir():
            if not entry.is_symlink():
                continue
            with suppress(OSError):
                target = os.readlink(entry)
                if target.startswith(("/usr/", "/bin/", "/lib/", "/lib64/", "/sbin/")):
                    (target_dir / entry.name).symlink_to(target)
    (root / "tmp").chmod(0o1777)
    (root / "var/tmp").chmod(0o1777)
    return root


def _runtime_env(template):
    env = {
        "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "HOME": "/tmp",
        "TMPDIR": "/tmp",
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "TZ": "UTC",
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONHASHSEED": "0",
    }
    for key, value in dict(template.env).items():
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) and not _CREDENTIAL.search(key):
            env[key] = value
    return env


_RESERVED_BINDS = {
    "app", "bin", "dev", "etc", "lib", "lib64", "logs", "proc", "sbin", "sys",
    "tests", "tmp", "usr",
}


def _mount_script(root, tests, case_root, logs_root, exit_file, workdir, env, command):
    quoted = lambda value: shlex.quote(str(value))
    exports = " ".join(f"{key}={quoted(value)}" for key, value in env.items())
    extra = []
    for child in sorted(case_root.iterdir()):
        if child.name in _RESERVED_BINDS:
            continue
        target = root / child.name
        if child.is_dir():
            extra.append(
                f"mkdir -p {quoted(target)}\n"
                f"mount --bind {quoted(child)} {quoted(target)}"
            )
        elif child.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            target.touch(exist_ok=True)
            extra.append(f"mount --bind {quoted(child)} {quoted(target)}")
    extra_binds = "\n".join(extra)
    return f"""set -eu
ROOT={quoted(root)}
mount --make-rprivate /
mount --rbind /usr "$ROOT/usr"
mount -o remount,bind,ro "$ROOT/usr"
mount --bind {quoted(tests)} "$ROOT/tests"
mount -o remount,bind,ro "$ROOT/tests"
mount --bind {quoted(case_root / "app")} "$ROOT/app"
mount --bind {quoted(logs_root)} "$ROOT/logs"
{extra_binds}
mount -t tmpfs -o mode=1777 tmpfs "$ROOT/tmp"
mount -t tmpfs -o mode=0755 tmpfs "$ROOT/dev"
for device in null zero random urandom tty; do
  : > "$ROOT/dev/$device"
  mount --bind "/dev/$device" "$ROOT/dev/$device"
done
ln -sf /proc/self/fd "$ROOT/dev/fd"
ln -sf /proc/self/fd/0 "$ROOT/dev/stdin"
ln -sf /proc/self/fd/1 "$ROOT/dev/stdout"
ln -sf /proc/self/fd/2 "$ROOT/dev/stderr"
mkdir -p "$ROOT/dev/shm"
chmod 1777 "$ROOT/dev/shm"
mount -t proc proc "$ROOT/proc"
mkdir -p {quoted(str(root) + workdir)}
set +e
chroot "$ROOT" /usr/bin/setpriv --bounding-set=-all --inh-caps=-all --ambient-caps=-all --no-new-privs \
  /usr/bin/env -i {exports} /bin/sh -c {quoted("cd " + quoted(workdir) + " || exit 125; exec " + quoted(command))}
rc=$?
set -e
printf '%s\n' "$rc" > {quoted(exit_file)}
exit 0
"""


async def _unshare_available():
    if os.geteuid() == 0 or not Path("/usr/bin/setpriv").is_file():
        return False
    try:
        process = await asyncio.create_subprocess_exec(
            "unshare", "-r", "-m", "-n", "true",
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            async with asyncio.timeout(10):
                return await process.wait() == 0
        except TimeoutError:
            process.kill()
            await process.wait()
            return False
    except (FileNotFoundError, PermissionError, OSError):
        return False


def _stderr_hint(path):
    """Return one safe diagnostic error line from clean-room stderr, or None."""
    try:
        with path.open("rb") as stream:
            stream.seek(0, os.SEEK_END)
            size = stream.tell()
            stream.seek(max(0, size - 8192))
            text = stream.read().decode("utf-8", "replace")
    except OSError:
        return None
    for raw in reversed(text.splitlines()):
        line = " ".join(raw.split())
        if not line or _CREDENTIAL.search(line):
            continue
        if _STDERR_DIAGNOSTIC.search(line):
            return line[:160]
    return None


async def _run_clean_room(run, root, template, timeout_sec):
    tests = run.tests_dir
    setup = run.work_dir / "setup.sh"
    env = _runtime_env(template)
    setup.write_text(
        _mount_script(
            root, tests, run.case_root, run.logs_dir.parent,
            run.work_dir / "exit-code.txt", template.workdir, env, "/tests/test.sh",
        ),
        encoding="utf-8",
    )
    setup.chmod(0o700)
    stdout = run.work_dir / "stdout.txt"
    stderr = run.work_dir / "stderr.txt"
    started = time.monotonic()
    with stdout.open("wb") as out, stderr.open("wb") as err:
        try:
            process = await asyncio.create_subprocess_exec(
                "unshare", "-r", "-m", "-p", "-f", "-n", "/bin/sh", str(setup),
                cwd=str(run.work_dir),
                stdout=out,
                stderr=err,
                stdin=asyncio.subprocess.DEVNULL,
                start_new_session=True,
                env={
                    "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                    "HOME": str(run.work_dir),
                    "TMPDIR": str(run.work_dir),
                },
            )
        except OSError as exc:
            raise InfrastructureFailure(
                "release_gate.isolation", component="controller",
                cause_type=type(exc).__name__, retryable=False,
            ) from exc
        timed_out = False
        try:
            async with asyncio.timeout(min(float(timeout_sec), MAX_CASE_SECONDS)):
                await process.wait()
        except (TimeoutError, asyncio.CancelledError) as exc:
            timed_out = isinstance(exc, TimeoutError)
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()
            if not timed_out:
                raise
    duration = int((time.monotonic() - started) * 1000)
    exit_path = run.work_dir / "exit-code.txt"
    exit_code = None
    if not timed_out:
        try:
            exit_code = int(exit_path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            exit_code = None
        if exit_code is None:
            cause = "IsolationSetupFailed" if process.returncode else "MissingExitCode"
            raise InfrastructureFailure(
                "release_gate.isolation", component="controller",
                cause_type=cause, retryable=False,
            )
    return CaseResult(exit_code, timed_out, duration, None, None, _stderr_hint(stderr))


def _read_reward(logs):
    text_path = logs / "reward.txt"
    json_path = logs / "reward.json"
    if not text_path.is_file() or text_path.is_symlink():
        return None, "missing /logs/verifier/reward.txt"
    try:
        size = text_path.stat().st_size
        if not 0 < size <= 4096:
            return None, "reward.txt is empty or oversized"
        text = text_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None, "reward.txt is unreadable"
    if not REWARD_NUMBER.fullmatch(text.strip()):
        return None, "reward.txt is not a single numeric scalar"
    try:
        value = float(text)
    except ValueError:
        return None, "reward.txt is not a single numeric scalar"
    if not math.isfinite(value) or not 0 <= value <= 1:
        return None, "reward.txt is not a finite value in [0, 1]"
    if json_path.exists():
        if json_path.is_symlink() or not json_path.is_file():
            return None, "reward.json is not a regular file"
        try:
            size = json_path.stat().st_size
            if not 0 < size <= 4096:
                return None, "reward.json is empty or oversized"
            payload = json.loads(
                json_path.read_text(encoding="utf-8"),
                parse_constant=lambda _: (_ for _ in ()).throw(ValueError("non-finite")),
            )
        except (OSError, ValueError, UnicodeDecodeError):
            return None, "reward.json is not valid JSON with finite numbers"
        if not isinstance(payload, dict):
            # Harbor loads reward.json before reward.txt and validates it as
            # VerifierResult(rewards=<object>); a bare number fails the trial
            # even when reward.txt is correct.
            return None, "reward.json must be an object with exactly one numeric 'reward' key"
        if set(payload) != {"reward"}:
            return None, "reward.json must contain exactly one numeric reward key"
        payload = payload["reward"]
        if not _finite(payload):
            return None, "reward.json is not a single finite numeric scalar"
        if abs(float(payload) - value) > 1e-9:
            return None, "reward.txt and reward.json disagree"
    return value, None


def _case_finding(prefix, case_id):
    value = f"{prefix}-{case_id}"
    if len(value) <= 63:
        return value
    digest = hashlib.sha1(case_id.encode("utf-8")).hexdigest()[:8]
    return f"{prefix[: 63 - len(digest) - 1]}-{digest}"


def _judge(case, result, oracle_reward=None):
    problems = []
    if result.timed_out:
        problems.append(_finding(
            "gate-verifier-timeout",
            "The shipped verifier exceeded the clean-room timeout.",
            f"{case.id}: timeout",
            "Make the verifier finish within the declared verifier timeout.",
            case.id,
            finding_id=_case_finding("gate-timeout", case.id),
        ))
    if result.reward_error:
        rule = "gate-missing-reward" if case.kind == "missing" else "gate-reward-format"
        evidence = f"{case.id}: {result.reward_error}"
        if result.stderr_hint:
            evidence += f"; stderr={result.stderr_hint}"
        problems.append(_finding(
            rule,
            "The verifier did not leave one parseable numeric reward.",
            evidence,
            "Always write one finite scalar to /logs/verifier/reward.txt on every scoring path.",
            case.id,
            finding_id=None if case.kind == "missing" else _case_finding("gate-fmt", case.id),
        ))
    elif case.kind not in ANSWER_CHECKS and result.reward is not None and not (
        case.expected.min_reward - 1e-12 <= result.reward <= case.expected.max_reward + 1e-12
    ):
        rule = {
            "oracle": "gate-oracle-reward",
            "missing": "gate-missing-reward",
            "wrong_science": "gate-wrong-science",
        }.get(case.kind, "gate-component-mutation")
        finding_id = None if case.kind in {"oracle", "missing", "wrong_science"} else (
            _case_finding("gate-mut", case.id)
        )
        problems.append(_finding(
            rule,
            "The observed reward is outside the required range.",
            f"{case.id}: reward={result.reward:.6f} expected "
            f"{case.expected.min_reward:.6f}..{case.expected.max_reward:.6f}",
            "Make the shipped verifier implement the scoring plan instead of a shape or smoke check.",
            case.id,
            finding_id=finding_id,
        ))
    if case.expected.exit_zero and result.exit_code not in (0, None):
        evidence = f"{case.id}: exit={result.exit_code}"
        if result.stderr_hint and not result.reward_error:
            evidence += f"; stderr={result.stderr_hint}"
        problems.append(_finding(
            "gate-verifier-exit",
            "The verifier failed on the oracle answer.",
            evidence,
            "Fix the verifier error on a valid answer.",
            case.id,
            finding_id=_case_finding("gate-exit", case.id),
        ))
    if (case.kind == "subitem_mutation" and result.reward is not None
            and oracle_reward is not None and result.reward >= oracle_reward - 1e-9):
        problems.append(_finding(
            "gate-component-mutation",
            "The single-subitem regression did not lower the oracle reward.",
            f"{case.id}: reward={result.reward:.9g}, oracle={oracle_reward:.9g}",
            "Check that this sample changes a scored subitem and that the verifier grades it.",
            case.id, finding_id=_case_finding("gate-subitem", case.id),
        ))
    if case.kind in ANSWER_CHECKS and result.reward is not None:
        above_cap = result.reward > case.expected.max_reward + 1e-12
        no_drop = oracle_reward is not None and result.reward >= oracle_reward - 1e-9
        if above_cap or no_drop:
            problems.append(_finding(
                "gate-answer-contract",
                "The answer-contract violation did not lower the oracle reward.",
                f"{case.id}: reward={result.reward:.9g}, oracle={oracle_reward}, "
                f"cap={case.expected.max_reward:.9g}",
                "Penalize duplicate identities, incorrect extra options, or contradictory "
                "conclusions so the invalid answer scores strictly below the oracle.",
                case.id, finding_id=_case_finding("gate-answer", case.id),
            ))
    if case.preserved and problems:
        problems.append(_finding(
            "gate-preserved-case",
            "A previously failed fixture still fails.",
            f"{case.id}: preserved regression case",
            "Keep the deterministic case id and fix the scoring defect it exposes.",
            case.id,
            finding_id=_case_finding("gate-preserved", case.id),
        ))
    return problems


def validate_handoff(candidate, response, previous=None, *, samples_only=False):
    """Check fixture/plan shape while verifier authoring can still repair it."""
    candidate = Path(candidate)
    _check_tests_stdlib(candidate)
    _read_fixtures(response, _preserved(previous),
                   _artifact_paths(_task_config(candidate)), samples_only=samples_only)


async def gate(candidate, verified_response, work_dir, previous=None, *, executor=None,
               timeout_sec=None, samples_only=False):
    """Run the exact cleaned candidate in a Harbor-like clean room and report.

    ``previous`` may be a prior report dict/path or a list of case ids.  Every
    previously failed case id is required to be present and passing in this
    report, so a rework round cannot silently drop a regression.
    """
    candidate = Path(candidate)
    response = Path(verified_response)
    for name, path in (("candidate", candidate), ("verified response", response)):
        if path.is_symlink() or not path.is_dir():
            raise ArtifactError(f"Invalid {name} directory")
    work_dir = Path(work_dir)
    if work_dir.is_symlink():
        raise ArtifactError("Invalid regression work directory")
    if work_dir.exists() and (not work_dir.is_dir() or any(work_dir.iterdir())):
        raise ArtifactError("Regression work directory must be absent or empty")
    work_dir.mkdir(parents=True, mode=0o700, exist_ok=True)

    config = _task_config(candidate)
    artifacts = _artifact_paths(config)
    preserved = _preserved(previous)
    suite = _read_fixtures(response, preserved, artifacts, samples_only=samples_only)
    (work_dir / "fixtures.json").write_text(json.dumps(suite.manifest, indent=2) + "\n", encoding="utf-8")
    template = read_template(candidate)

    findings = list(template.findings)
    findings.extend(_static_config_findings(config, artifacts))
    findings.extend(_test_script(candidate))
    findings.extend(_lexical_findings(candidate))
    if (candidate / "tests" / "Dockerfile").exists():
        findings.append(_finding(
            "invalid-task-files",
            "tests/Dockerfile selects a separate verifier image that this clean-room gate cannot build.",
            "tests/Dockerfile",
            "Use the task environment image and keep the verifier under /tests.",
        ))

    digest = release_digest(candidate)
    if timeout_sec is None:
        verifier = config.get("verifier") if isinstance(config.get("verifier"), dict) else {}
        value = verifier.get("timeout_sec", 600.0)
        timeout_sec = value if _finite(value) and value > 0 else 600.0
    timeout_sec = min(float(timeout_sec), MAX_CASE_SECONDS)

    base_root = work_dir / "base-root"
    base_root.mkdir(mode=0o700)
    materialize(template, candidate, base_root)
    tests_dir = _prepare_tests(candidate, work_dir)
    root = _prepare_root(work_dir)
    if executor is None and not await _unshare_available():
        raise InfrastructureFailure(
            "release_gate.isolation", component="controller",
            cause_type="IsolationUnavailable", retryable=False,
        )

    ordered = [item.id for item in suite.cases]
    priority = {name: index for index, name in enumerate(REQUIRED_IDS)}
    priority.update({
        case.id: len(REQUIRED_IDS) + index
        for index, case in enumerate(sorted(
            (item for item in suite.cases if item.kind == "component_mutation"),
            key=lambda item: item.component or item.id,
        ))
    })
    ordered.sort(key=lambda case_id: (priority.get(case_id, len(priority)), case_id))
    by_id = {case.id: case for case in suite.cases}

    cases = []
    oracle_reward = None
    for case_id in ordered:
        case = by_id[case_id]
        case_dir = work_dir / "cases" / case.id
        case_dir.mkdir(parents=True)
        logs = case_dir / "logs" / "verifier"
        logs.mkdir(parents=True)
        case_root = _prepare_case(case, base_root, artifacts, case_dir)
        run = CaseRun(case, case_root, tests_dir, logs, case_dir, timeout_sec)
        if executor is None:
            result = await _run_clean_room(run, root, template, timeout_sec)
            reward, error = _read_reward(logs)
            result.reward, result.reward_error = reward, error
        else:
            started = time.monotonic()
            try:
                await executor(run)
            except ArtifactError:
                raise
            reward, error = _read_reward(logs)
            result = CaseResult(
                None, False, int((time.monotonic() - started) * 1000), reward, error,
            )
        shutil.rmtree(case_root, ignore_errors=True)
        if case.kind == "oracle":
            oracle_reward = result.reward
        problems = _judge(case, result, oracle_reward)
        findings.extend(problems)
        cases.append({
            "id": case.id,
            "kind": case.kind,
            "status": "fail" if problems else "pass",
            "reward": result.reward,
            "expected": {
                "min_reward": case.expected.min_reward,
                "max_reward": case.expected.max_reward,
                "exit_zero": case.expected.exit_zero,
            },
            "exit_code": result.exit_code,
            "duration_ms": result.duration_ms,
            "preserved": case.preserved,
        })
        if case.kind in ANSWER_CHECKS:
            cases[-1]["component"] = case.component

    shutil.rmtree(base_root, ignore_errors=True)
    shutil.rmtree(tests_dir, ignore_errors=True)
    if release_digest(candidate) != digest:
        raise RuntimeError("Candidate changed during the release gate")

    deduplicated, seen, used = [], set(), {}
    for original in findings:
        item = dict(original)
        item.setdefault("rule", item["id"])
        key = (item["rule"], item["evidence"], item.get("case_id"))
        if key in seen:
            continue
        seen.add(key)
        base = item["id"]
        used[base] = used.get(base, 0) + 1
        if used[base] > 1:
            suffix = f"-{used[base]}"
            candidate = base[: 63 - len(suffix)] + suffix
            if candidate in {entry["id"] for entry in deduplicated}:
                candidate = "gate-" + hashlib.sha1(key.__repr__().encode()).hexdigest()[:12]
            item["id"] = candidate
        deduplicated.append(item)
        if len(deduplicated) >= MAX_FINDINGS:
            break
    deduplicated.sort(key=lambda item: (
        item.get("case_id") or "", item.get("rule", ""), item["evidence"], item["id"],
    ))

    report = {
        "schema_version": SCHEMA_VERSION,
        "verdict": "pass" if not deduplicated and all(
            case["status"] == "pass" for case in cases
        ) else "fail",
        "package_sha256": digest,
        "fixtures_sha256": suite.digest,
        "preserved_cases": list(suite.preserved),
        "superseded_cases": list(suite.superseded),
        "rules": list(RULES),
        "cases": cases,
        "answer_contract_checks": suite.answer_checks,
        "findings": deduplicated,
        "runtime": {
            "network": "none",
            "credentials": "none",
            "cwd": "/",
            "workdir": template.workdir,
            "tests": "/tests",
            "artifacts": list(artifacts),
        },
    }
    target = work_dir / "report.json"
    temporary = work_dir / "report.json.tmp"
    temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(target)
    return report
