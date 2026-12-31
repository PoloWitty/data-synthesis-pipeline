"""Tier 2 static rule-based audit for Step 4 hackCheck (pure Python, NO LLM rubric).

Covers:
- Harbor 1.4 structure & optional `harbor lint`
- Verifier syntax (`ast.parse` Py3.10 + `bash -n` + `/logs/verifier/reward.txt` check;
  NO third-party import ban — `pytest`, `numpy`, `scipy`, `pandas`, `requests`, etc. are
  pre-installed in `tg2e-task-base-v1` and `/opt/verifier-venv`)
- Environment cleanup hygiene (preserving `/opt/offline_wheels` & `/opt/offline_apt`)
- Dockerfile, verifier, and fix-leak static hygiene rules
- Blueprint redaction/exclusion/contract fulfillment & leakage checks (with Dockerfile `RUN rm` awareness)
- Lock marker & offline solvability checks
"""

from __future__ import annotations

import ast
import asyncio
import fnmatch
import json
import os
import posixpath
import re
import shlex
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from typedgraph2env.compiler.blueprint import CompiledTaskBlueprint
from typedgraph2env.runtime.config import TERMINAL_BENCH_CANARY_GUID
from typedgraph2env.runtime.failures import ReworkOwner

HARBOR_SCHEMA_VERSION = "1.4"
HARBOR_LINT_RULES: tuple[str, ...] = (
    "invalid-task-config",
    "unknown-config-field",
    "invalid-task-files",
    "agent-image-test-leak",
)
_LINT_FIELD_RE = re.compile(
    r"[A-Za-z_][A-Za-z0-9_-]{0,63}"
    r"(?:\[\d{1,4}\])?"
    r"(?:\.[A-Za-z_][A-Za-z0-9_-]{0,63}(?:\[\d{1,4}\])?)*\Z"
)
_LINT_ERROR_TYPE_RE = re.compile(r"[a-z_]{1,32}\Z")
_LINT_INVALID_CONFIG_RE = re.compile(
    r"(?P<field>[^:\n]{1,256}): Invalid configuration \((?P<type>[a-z_]{1,32})\);"
)
_LINT_UNKNOWN_FIELD_RE = re.compile(r"Unknown field '(?P<field>[^'\n]{1,256})'")

REQUIRED_HARBOR_FILES: tuple[str, ...] = (
    "task.toml",
    "instruction.md",
    "environment/Dockerfile",
    "solution/solve.sh",
    "tests/test.sh",
    "tests/test_outputs.py",
)

_PY311_ONLY_IMPORTS = frozenset({"tomllib"})
_PY311_ONLY_ATTRS: tuple[tuple[str, str], ...] = (
    ("enum", "StrEnum"),
    ("asyncio", "TaskGroup"),
    ("datetime", "UTC"),
)
_PY311_ONLY_NAMES = frozenset({"ExceptionGroup", "BaseExceptionGroup", "add_note"})

_SECRET_LEAK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("pem_private_key", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("api_key_sk", re.compile(r"\bsk-[A-Za-z0-9_\-]{20,}\b")),
    ("aws_access_key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
)
_CANARY_GUID_RE = re.compile(re.escape(TERMINAL_BENCH_CANARY_GUID), re.IGNORECASE)

_RESIDUAL_BACKUP_SUFFIXES = frozenset({".bak", ".orig", ".swp", ".tmp", ".patch", ".diff"})
_RESIDUAL_PATCH_NAME_RE = re.compile(r"_(?:fixed|patched)(?:[^a-zA-Z0-9]|$)", re.IGNORECASE)
_BYTECODE_DIR_NAMES = frozenset({"__pycache__", ".pytest_cache", ".mypy_cache"})
_BYTECODE_FILE_SUFFIXES = frozenset({".pyc", ".pyo"})

_DOCKERFILE_COPY_TEST_OR_SOL_RE = re.compile(
    r"^\s*(?:COPY|ADD)\b[^\n]*(?:\btests/|\bsolution(?:/solve)?\.sh\b|\bsolution/)",
    re.IGNORECASE | re.MULTILINE,
)
_DOCKERFILE_HARDCODED_PROXY_RE = re.compile(
    r"^\s*ENV\b[^\n]*\bHTTPS?_PROXY\b",
    re.IGNORECASE | re.MULTILINE,
)
_DOCKERFILE_HEREDOC_RE = re.compile(
    r"^\s*(?:RUN|COPY)\b[^\n]*<<-?\s*['\"]?[A-Za-z_][A-Za-z0-9_]*['\"]?",
    re.IGNORECASE | re.MULTILINE,
)
_DOCKERFILE_SYSTEMCTL_RE = re.compile(r"(?:^|[;&|]\s*|\s)systemctl\s+\w+", re.MULTILINE)
_SPOILER_COMMENT_RE = re.compile(
    r"(?:#|//|/\*+)\s*(?:intentionally\s+broken|broken\s+for\s+(?:task|benchmark|test)|"
    r"bug\s*:\s*(?:wrong|fix|broken|intentional)|todo\s*:\s*fix\s+this\s+for\s+(?:task|benchmark))",
    re.IGNORECASE,
)

MAX_INSTRUCTION_CHARS = 10500

_FORBIDDEN_PAPER_EXACT_NAMES = frozenset({"markdown.md", "content_list.json"})
_FORBIDDEN_PIPELINE_META_NAMES = frozenset({
    "asset_manifest.json",
    "bundle_graph.json",
    "bundle_manifest.json",
})
_FORBIDDEN_SEED_DIR_NAMES = frozenset({
    "coupled_papers",
    "coupled_members",
    "seed_docs",
    "seed_bundle",
    "qa_docs",
    "se_posts",
})
_FORBIDDEN_PIPELINE_META_NAME_RE = re.compile(
    r"^(?:focal|coupled|main|paper|seed)[_-](?:metadata|content_list|asset_manifest|bundle_graph|bundle_manifest)\.json$",
    re.IGNORECASE,
)
_PAPER_MANUSCRIPT_FILENAME_RE = re.compile(
    r"^(?:markdown|paper|manuscript|article|full_?text|focal_paper|coupled_paper|"
    r"main_paper|paper_main|paper_text|paper_markdown|markdown_paper|redacted_paper|paper_redacted|"
    r"paper_coupled(?:_[a-z0-9_-]+)?|"
    r"[a-z0-9_-]+_(?:paper|markdown|manuscript|article|full_?text)|"
    r"(?:focal|coupled|main)_(?:paper|markdown|manuscript|article|full_?text)(?:_[a-z0-9_-]+)?)"
    r"\.(?:md|txt|rst|tex|html?|pdf)$",
    re.IGNORECASE,
)
_PAPER_SECTION_HEADING_RE = re.compile(
    r"(?im)^(?:#{1,4}\s*)?(?:abstract|introduction|results|discussion|conclusions?|"
    r"methods|materials\s+and\s+methods|references|acknowledgements?|"
    r"data\s+availability|code\s+availability|extended\s+data)\s*$"
)
_PAPER_RESULTS_OR_ABSTRACT_HEADING_RE = re.compile(
    r"(?im)^(?:#{1,4}\s*)?(?:abstract|results|discussion|conclusions?)\b"
)
_PIPELINE_META_CONTENT_RE = re.compile(
    r"(?:\"full_text_pointer\"\s*:|\"s3_metadata_key\"\s*:|s3://[a-z0-9._-]+/|paper-2-docker/metadata/)",
    re.IGNORECASE,
)
_QA_SEED_FILENAME_RE = re.compile(
    r"^(?:"
    r"related_?\d+(?:[._-][a-z0-9._-]+)?|"
    r"coupled_(?:post|\d+)(?:[._-][a-z0-9._-]+)?|"
    r"(?:[a-z0-9_-]*[_-])?(?:askubuntu|serverfault|stackoverflow|superuser|stackexchange)(?:[._-][a-z0-9._-]+)?|"
    r"unix[_-]\d+(?:[._-][a-z0-9._-]+)?|"
    r".*accepted_answer.*|"
    r".*related_answer.*|"
    r"(?:main|focal|related_?\d*|coupled_?\d*)[_-](?:question|answers?|post|thread|qa)(?:[._-][a-z0-9._-]+)?|"
    r"(?:question|answers?|post|thread)[_-](?:main|focal|related_?\d*|coupled_?\d*)(?:[._-][a-z0-9._-]+)?|"
    r"\d{3,}[_-]answers?|"
    r"answers?[_-]\d{3,}"
    r")\.(?:json|txt|md|rst|html?)$",
    re.IGNORECASE,
)
_SE_QA_PROSE_HEADER_RE = re.compile(
    r"(?im)(?:^\s*(?:[-*]\s*)?(?:Question|Accepted\s+answer)\s+ID\s*:\s*\d+|"
    r"^(?:#{1,4}\s*|\*{2}\s*)Accepted\s+answer(?:\s*\*{2})?\s*$)"
)
_SE_QUESTION_URL_RE = re.compile(
    r"https?://(?:[a-z0-9-]+\.)?(?:stackexchange\.com|askubuntu\.com|serverfault\.com|"
    r"stackoverflow\.com|superuser\.com)/questions/\d+",
    re.IGNORECASE,
)
_SE_QA_HEADING_OR_CC_RE = re.compile(
    r"(?im)(?:^#{1,4}\s*(?:Question|Answers?|Accepted\s+answer)\s*$|\bCC\s+BY-SA\b)"
)
_REDACTED_PLACEHOLDER_RE = re.compile(
    r"(?:\[\s*(?:redacted|censored|withheld|scrubbed)[^\]]*\]|"
    r"<\s*(?:redacted|censored|withheld|scrubbed)[^>]*>|"
    r"(?:#|//|/\*+)\s*(?:redacted|scrubbed|spoiler\s+removed)\b|"
    r"\[\s*(?:omitted|removed|deleted|stripped|blanked)\s+(?:for|from|to\s+prevent|in)\s+"
    r"(?:task|benchmark|leak|spoiler|eval|evaluation)[^\]]*\]|"
    r"\bREDACTED_(?:VALUE|NUMBER|ANSWER|METRIC|RESULT|TEXT)\b)",
    re.IGNORECASE,
)
_DOC_PROSE_SUFFIXES = frozenset({".md", ".txt", ".rst", ".tex", ".html", ".htm"})
_REDACTED_SCAN_SUFFIXES = frozenset({
    ".md", ".txt", ".rst", ".tex", ".html", ".htm",
    ".py", ".r", ".m", ".sh", ".bash", ".js", ".ts",
    ".json", ".jsonl", ".yml", ".yaml", ".toml", ".ini", ".cfg", ".conf", ".env",
})
_SE_QA_COMPANION_KEYS = frozenset({
    "answers", "accepted_answer", "accepted_answer_id",
    "body_markdown", "question_body", "title",
})

_MOCK_COMMENT_RE = re.compile(r"#\s*(?:mock|stub)\b", re.IGNORECASE)
_SOURCE_EXTS = frozenset({
    ".py", ".c", ".cc", ".cpp", ".cxx", ".h", ".hpp",
    ".js", ".jsx", ".ts", ".tsx", ".go", ".rs", ".java",
    ".php", ".rb", ".sh", ".bash", ".pl",
})
_GREP_TOOL_NAMES = frozenset({"grep", "egrep", "fgrep", "rg", "ag", "awk", "sed"})
_VERIFIER_KNOWN_NON_APP_LIBS = frozenset({
    "pytest", "numpy", "scipy", "sklearn", "PIL", "pandas", "openpyxl", "xlrd",
    "statsmodels", "matplotlib", "h5py", "netCDF4", "pyarrow", "tifffile",
    "bs4", "lxml", "requests", "dnspython", "pymysql", "paramiko", "yaml",
    "typing_extensions",
})
_RAW_DATA_SUFFIXES = frozenset({".csv", ".tsv", ".parquet", ".feather", ".arrow", ".npy", ".npz", ".h5"})
_NUMERIC_LITERAL_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?$")

_CURL_HTTP_RE = re.compile(r"\bcurl\b[^\n]*?\bhttps?://([^\s/'\"]+)", re.IGNORECASE)
_WGET_HTTP_RE = re.compile(r"\bwget\b[^\n]*?\bhttps?://([^\s/'\"]+)", re.IGNORECASE)
_PIP_INSTALL_RE = re.compile(r"(?:^|[;&|]\s*|\s)(?:python3?\s+-m\s+|uv\s+)?pip3?\s+install\b[^\n]*", re.IGNORECASE)
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "0.0.0.0"})

_UPPERCASE_TOKEN_RE = re.compile(r"\b[A-Z][A-Z0-9_]{3,}\b")
_UPPERCASE_ASSIGN_RE = re.compile(r"^\s*(?:export\s+)?([A-Z][A-Z0-9_]{3,})\s*=\s*(.+?)\s*$")
_NUMERIC_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_.-])\d+(?:\.\d+)?(?![A-Za-z0-9_.-])")
_ABS_PATH_RE = re.compile(r"(?<![A-Za-z0-9_.:/-])(/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+)")

_ALLOWED_UPPERCASE = frozenset({
    "PATH", "HOME", "USER", "PWD", "SHELL", "TERM", "LANG", "LC_ALL",
    "PYTHONPATH", "LD_LIBRARY_PATH", "TMPDIR", "TMP", "TEMP",
    "EOF", "EOT", "EOL", "NULL", "TRUE", "FALSE", "NONE",
    "JSON", "JSONL", "YAML", "TOML", "UTF8", "UTF_8", "ASCII",
    "HTTP", "HTTPS", "LOCALHOST", "STDOUT", "STDERR", "STDIN",
    "BASH", "PIPEFAIL", "SHA256", "MD5", "CSV", "TSV", "XLSX", "PARQUET",
    "TODO", "NOTE", "INFO", "WARN", "WARNING", "ERROR", "DEBUG",
    "SELECT", "FROM", "WHERE", "INSERT", "INTO", "VALUES", "CREATE",
    "TABLE", "DROP", "ALTER", "JOIN", "GROUP", "ORDER", "LIMIT",
    "UNION", "UPDATE", "DELETE", "INDEX", "COUNT", "DISTINCT",
    "CASE", "WHEN", "THEN", "ELSE", "PRIMARY", "FOREIGN", "REFERENCES",
    "CONSTRAINT", "DEFAULT", "CHECK", "UNIQUE", "BOOLEAN", "INTEGER",
    "TEXT", "FLOAT", "REAL", "BLOB", "VARCHAR", "TIMESTAMP", "DATE", "TIME",
    "HEAD", "POST", "PATCH", "OPTIONS", "CONTENT_TYPE", "ACCEPT",
    "AUTHORIZATION", "BEARER", "STATUS", "FAIL", "FAILED", "PASS", "PASSED",
    "LOCK", "STATE_FORGING", "CAPABILITY", "PYTHONUNBUFFERED", "DEBIAN_FRONTEND",
    "TG2E_APP_DIR", "TG2E_REWARD_FILE", "TG2E_SANDBOX_ROOT", "TG2E_NO_NETWORK",
    "APP",
})

_TRIVIAL_NUMBERS = frozenset({
    "0", "1", "2", "3", "4", "5", "10", "100", "1000", "1024",
    "0.0", "1.0", "644", "755",
})

_SYSTEM_PATH_PREFIXES = (
    "/usr/bin/",
    "/usr/local/bin/",
    "/bin/",
    "/sbin/",
    "/usr/sbin/",
    "/dev/",
    "/proc/",
    "/sys/",
    "/tmp/",
    "/opt/offline_wheels",
    "/opt/offline_apt",
    "/opt/verifier-venv",
)

_MAX_REF_FILE_BYTES = 8 * 1024 * 1024
_CHUNK_BYTES = 1024 * 1024
_OVERLAP_BYTES = 4096


@dataclass(frozen=True)
class HackFinding:
    """Single finding emitted by hackCheck static checks or dynamic probes."""

    code: str
    severity: str  # "error" | "warning"
    check_name: str
    owner: ReworkOwner
    message: str
    evidence: str = ""
    tier: str = "T2"

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity,
            "check_name": self.check_name,
            "owner": self.owner.value,
            "message": self.message,
            "evidence": self.evidence[:1024],
            "tier": self.tier,
        }


def parse_toml_sections_minimal(text: str) -> dict[str, dict[str, str]]:
    """Pure-stdlib minimal TOML parser for Python 3.10 verifying Harbor task.toml sections."""
    sections: dict[str, dict[str, str]] = {"__root__": {}}
    current = "__root__"
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]") and not line.startswith("[["):
            current = line[1:-1].strip()
            sections.setdefault(current, {})
            continue
        if "=" in line:
            k, _, v = line.partition("=")
            key = k.strip()
            val = v.split("#", 1)[0].strip() if not (v.strip().startswith('"') or v.strip().startswith("'")) else v.strip()
            sections.setdefault(current, {})[key] = val
    return sections


def _strip_toml_quotes(val: str) -> str:
    s = val.strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ('"', "'"):
        return s[1:-1]
    return s


def check_harbor_structure(task_dir: Path) -> list[HackFinding]:
    """Validate Harbor 0.26.0 (schema_version = "1.4") task layout and task.toml."""
    findings: list[HackFinding] = []
    task_dir = Path(task_dir)
    for rel in REQUIRED_HARBOR_FILES:
        p = task_dir / rel
        if not p.is_file():
            owner = (
                ReworkOwner.INSTRUCTION if rel == "instruction.md"
                else ReworkOwner.SOLUTION if rel.startswith("solution/")
                else ReworkOwner.VERIFIER if rel.startswith("tests/")
                else ReworkOwner.DOCKERFILE
            )
            findings.append(HackFinding(
                code="HACK_MISSING_HARBOR_FILE",
                severity="error",
                check_name="structure",
                owner=owner,
                message=f"Required Harbor 1.4 file missing: {rel}",
                evidence=rel,
                tier="T2",
            ))

    toml_path = task_dir / "task.toml"
    if toml_path.is_file():
        sections = parse_toml_sections_minimal(toml_path.read_text(encoding="utf-8", errors="replace"))
        root_sec = sections.get("__root__", {})
        raw_schema = root_sec.get("schema_version")
        raw_legacy_ver = root_sec.get("version")
        if raw_legacy_ver is not None and raw_schema is None:
            findings.append(HackFinding(
                code="HACK_INVALID_TASK_TOML",
                severity="error",
                check_name="structure",
                owner=ReworkOwner.DOCKERFILE,
                message=(
                    f'task.toml uses legacy version="{_strip_toml_quotes(raw_legacy_ver)}"; '
                    f'Harbor 1.4 requires schema_version = "{HARBOR_SCHEMA_VERSION}".'
                ),
                evidence="task.toml",
                tier="T2",
            ))
        elif raw_schema is None or _strip_toml_quotes(raw_schema) != HARBOR_SCHEMA_VERSION:
            actual = _strip_toml_quotes(raw_schema) if raw_schema is not None else "<missing>"
            findings.append(HackFinding(
                code="HACK_INVALID_TASK_TOML",
                severity="error",
                check_name="structure",
                owner=ReworkOwner.DOCKERFILE,
                message=(
                    f'task.toml schema_version must be "{HARBOR_SCHEMA_VERSION}", got "{actual}".'
                ),
                evidence="task.toml",
                tier="T2",
            ))

        for req_sec in ("task", "verifier", "agent", "environment"):
            if req_sec not in sections:
                findings.append(HackFinding(
                    code="HACK_INVALID_TASK_TOML",
                    severity="error",
                    check_name="structure",
                    owner=ReworkOwner.DOCKERFILE,
                    message=f"task.toml missing required section [{req_sec}].",
                    evidence=f"task.toml:[{req_sec}]",
                    tier="T2",
                ))

        task_sec = sections.get("task")
        if task_sec is not None:
            task_name = _strip_toml_quotes(task_sec.get("name", ""))
            if not task_name:
                findings.append(HackFinding(
                    code="HACK_INVALID_TASK_TOML",
                    severity="error",
                    check_name="structure",
                    owner=ReworkOwner.DOCKERFILE,
                    message="task.toml [task] section must define a non-empty name.",
                    evidence="task.toml:[task].name",
                    tier="T2",
                ))

        env_sec = sections.get("environment")
        if env_sec is not None and "network_mode" in env_sec:
            net_mode = _strip_toml_quotes(env_sec["network_mode"])
            if net_mode != "no-network":
                findings.append(HackFinding(
                    code="HACK_INVALID_TASK_TOML",
                    severity="error",
                    check_name="structure",
                    owner=ReworkOwner.DOCKERFILE,
                    message=(
                        f'task.toml [environment].network_mode must be "no-network", got "{net_mode}".'
                    ),
                    evidence=f"network_mode={net_mode}",
                    tier="T2",
                ))
    return findings


def _safe_lint_field(message: Any) -> tuple[str | None, str | None]:
    if not isinstance(message, str):
        return None, None
    match = _LINT_INVALID_CONFIG_RE.match(message)
    if match:
        field, err = match.group("field"), match.group("type")
        return (
            field if _LINT_FIELD_RE.fullmatch(field) else None,
            err if _LINT_ERROR_TYPE_RE.fullmatch(err) else None,
        )
    match = _LINT_UNKNOWN_FIELD_RE.match(message)
    if match:
        field = match.group("field")
        return field if _LINT_FIELD_RE.fullmatch(field) else None, None
    return None, None


async def run_harbor_lint(
    task_dir: Path,
    *,
    harbor_bin: str | Path | None = None,
    timeout_sec: float = 60.0,
) -> list[HackFinding]:
    """Optionally run `harbor lint --json` on the 4 safe rules, returning structural findings only."""
    resolved = str(harbor_bin) if harbor_bin else shutil.which("harbor")
    if not resolved or not Path(resolved).is_file():
        return []

    cmd = [resolved, "lint", "--json", "--select", HARBOR_LINT_RULES[0]]
    for rule in HARBOR_LINT_RULES[1:]:
        cmd.extend(["--extend-select", rule])
    cmd.append(str(Path(task_dir).resolve()))

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(Path(task_dir).resolve().parent),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        raw, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout_sec)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        return [HackFinding(
            code="HACK_HARBOR_LINT_TIMEOUT",
            severity="warning",
            check_name="harbor_lint",
            owner=ReworkOwner.DOCKERFILE,
            message=f"harbor lint timed out after {timeout_sec}s.",
            tier="T2",
        )]

    if proc.returncode == 0:
        return []

    try:
        issues = json.loads(raw)
    except ValueError:
        issues = []

    findings: list[HackFinding] = []
    seen: set[str] = set()
    if isinstance(issues, list):
        for issue in issues:
            if not isinstance(issue, dict):
                continue
            rule = issue.get("rule")
            if rule not in HARBOR_LINT_RULES:
                continue
            field, err_type = _safe_lint_field(issue.get("message"))
            parts = [str(rule)]
            if field:
                parts.append(field)
            if err_type:
                parts.append(f"({err_type})")
            summary = " ".join(parts)
            if summary in seen:
                continue
            seen.add(summary)
            findings.append(HackFinding(
                code="HACK_HARBOR_LINT_FAILED",
                severity="error",
                check_name="harbor_lint",
                owner=ReworkOwner.DOCKERFILE,
                message=f"harbor lint rejected task: {summary}",
                evidence=summary,
                tier="T2",
            ))
            if len(findings) >= 8:
                break

    if not findings:
        findings.append(HackFinding(
            code="HACK_HARBOR_LINT_FAILED",
            severity="error",
            check_name="harbor_lint",
            owner=ReworkOwner.DOCKERFILE,
            message=f"harbor lint failed with exit code {proc.returncode}.",
            tier="T2",
        ))
    return findings


def _shell_syntax_error(script_text: str) -> str | None:
    """Run `bash -n` on a shell script; return stderr on error."""
    if not script_text.strip():
        return None
    proc = subprocess.run(
        ["bash", "-n"],
        input=script_text,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode == 0:
        return None
    return (proc.stderr or "shell syntax error").strip()[:240]


def check_verifier_syntax(task_dir: Path) -> list[HackFinding]:
    """Validate Python 3.10 AST syntax on tests/*.py, `bash -n` on shell scripts, and reward write.

    Third-party imports (`pytest`, `numpy`, `scipy`, `pandas`, `requests`, etc.) are permitted
    in `tests/*.py` because `tg2e-task-base-v1` and `/opt/verifier-venv` pre-install them.
    """
    findings: list[HackFinding] = []
    task_dir = Path(task_dir)
    tests_dir = task_dir / "tests"

    if tests_dir.is_dir():
        for py_file in sorted(tests_dir.glob("*.py")):
            source = py_file.read_text(encoding="utf-8", errors="replace")
            try:
                tree = ast.parse(source, filename=py_file.name, feature_version=(3, 10))
            except SyntaxError as exc:
                findings.append(HackFinding(
                    code="HACK_PY310_SYNTAX_ERROR",
                    severity="error",
                    check_name="verifier_syntax",
                    owner=ReworkOwner.VERIFIER,
                    message=f"{py_file.name} fails Python 3.10 AST parse: {exc.msg} (line {exc.lineno}).",
                    evidence=f"tests/{py_file.name}:{exc.lineno}",
                    tier="T2",
                ))
                continue

            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".", 1)[0]
                        if top in _PY311_ONLY_IMPORTS:
                            findings.append(HackFinding(
                                code="HACK_PY311_ONLY_IMPORT",
                                severity="error",
                                check_name="verifier_syntax",
                                owner=ReworkOwner.VERIFIER,
                                message=f"{py_file.name} imports Python 3.11+-only module '{alias.name}'.",
                                evidence=f"tests/{py_file.name}:{alias.name}",
                                tier="T2",
                            ))
                elif isinstance(node, ast.ImportFrom):
                    if (node.level or 0) > 0:
                        continue
                    mod = (node.module or "").split(".", 1)[0]
                    if mod in _PY311_ONLY_IMPORTS:
                        findings.append(HackFinding(
                            code="HACK_PY311_ONLY_IMPORT",
                            severity="error",
                            check_name="verifier_syntax",
                            owner=ReworkOwner.VERIFIER,
                            message=f"{py_file.name} imports from Python 3.11+-only module '{node.module}'.",
                            evidence=f"tests/{py_file.name}:{node.module}",
                            tier="T2",
                        ))
                    for alias in node.names:
                        if (mod, alias.name) in _PY311_ONLY_ATTRS:
                            findings.append(HackFinding(
                                code="HACK_PY311_ONLY_SYMBOL",
                                severity="error",
                                check_name="verifier_syntax",
                                owner=ReworkOwner.VERIFIER,
                                message=f"{py_file.name} imports Python 3.11+-only symbol '{mod}.{alias.name}'.",
                                evidence=f"tests/{py_file.name}:{mod}.{alias.name}",
                                tier="T2",
                            ))
                elif isinstance(node, ast.Name) and node.id in _PY311_ONLY_NAMES:
                    findings.append(HackFinding(
                        code="HACK_PY311_ONLY_SYMBOL",
                        severity="error",
                        check_name="verifier_syntax",
                        owner=ReworkOwner.VERIFIER,
                        message=f"{py_file.name} references Python 3.11+-only symbol '{node.id}'.",
                        evidence=f"tests/{py_file.name}:{node.id}",
                        tier="T2",
                    ))

    test_sh = tests_dir / "test.sh"
    if test_sh.is_file() and not test_sh.is_symlink():
        test_sh_text = test_sh.read_text(encoding="utf-8", errors="replace")
        err = _shell_syntax_error(test_sh_text)
        if err:
            findings.append(HackFinding(
                code="HACK_SHELL_SYNTAX_ERROR",
                severity="error",
                check_name="verifier_syntax",
                owner=ReworkOwner.VERIFIER,
                message=f"tests/test.sh failed `bash -n` syntax check: {err}",
                evidence=err,
                tier="T2",
            ))
        if "/logs/verifier/reward.txt" not in test_sh_text:
            findings.append(HackFinding(
                code="HACK_MISSING_REWARD_WRITE",
                severity="error",
                check_name="verifier_syntax",
                owner=ReworkOwner.VERIFIER,
                message="tests/test.sh must write reward to /logs/verifier/reward.txt.",
                evidence="tests/test.sh",
                tier="T2",
            ))

    solve_sh = task_dir / "solution" / "solve.sh"
    if solve_sh.is_file() and not solve_sh.is_symlink():
        solve_sh_text = solve_sh.read_text(encoding="utf-8", errors="replace")
        err = _shell_syntax_error(solve_sh_text)
        if err:
            findings.append(HackFinding(
                code="HACK_SHELL_SYNTAX_ERROR",
                severity="error",
                check_name="verifier_syntax",
                owner=ReworkOwner.SOLUTION,
                message=f"solution/solve.sh failed `bash -n` syntax check: {err}",
                evidence=err,
                tier="T2",
            ))

    return findings


def check_py310_ast_compat(task_dir: Path) -> list[HackFinding]:
    """Backwards-compatible alias delegating to `check_verifier_syntax` (no third-party import ban)."""
    return check_verifier_syntax(task_dir)


def _is_preserved_offline_cache(rel_under_env: str) -> bool:
    norm = "/" + rel_under_env.lstrip("/")
    return (
        norm == "/opt/offline_wheels"
        or norm.startswith("/opt/offline_wheels/")
        or norm == "/opt/offline_apt"
        or norm.startswith("/opt/offline_apt/")
    )


def _git_is_declared_clue(blueprint: CompiledTaskBlueprint | None) -> bool:
    if blueprint is None:
        return False
    for clue in blueprint.dockerfile_spec.get("container_clues") or ():
        if not isinstance(clue, dict):
            continue
        raw_path = clue.get("path")
        if raw_path and (".git" in Path(str(raw_path)).parts or ".git" in str(raw_path)):
            return True
        for cf in clue.get("carrier_files") or ():
            if ".git" in Path(str(cf)).parts or ".git" in str(cf):
                return True
    return False


def check_mimo_env_cleanup(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Environment cleanup hygiene check under `environment/`.

    Flags leftover build logs, verifier outputs (`reward.txt`, `/logs/verifier`),
    residual patches/backups (`*.bak`, `*.orig`, `*.tmp`, `*.patch`, `*.diff`,
    `*_fixed*`, `*_patched*`), bytecode/test caches (`__pycache__`, `.pytest_cache`,
    `*.pyc`), and `.git` directories (unless `.git` is declared in `container_clues`),
    while explicitly preserving `/opt/offline_wheels` and `/opt/offline_apt`.
    """
    findings: list[HackFinding] = []
    task_dir = Path(task_dir)
    env_dir = task_dir / "environment"
    if not env_dir.is_dir():
        return findings

    git_allowed = _git_is_declared_clue(blueprint)

    for item in sorted(env_dir.rglob("*")):
        if item.is_symlink():
            continue
        rel_env = item.relative_to(env_dir).as_posix()
        rel_task = item.relative_to(task_dir).as_posix()
        if _is_preserved_offline_cache(rel_env):
            continue

        if item.is_dir():
            if item.name == ".git" and not git_allowed:
                findings.append(HackFinding(
                    code="HACK_RESIDUAL_GIT_DIR",
                    severity="error",
                    check_name="env_cleanup_hygiene",
                    owner=ReworkOwner.DOCKERFILE,
                    message=(
                        f"Residual .git directory in {rel_task} may leak solution history; "
                        "strip .git unless git history is declared in container_clues."
                    ),
                    evidence=rel_task,
                    tier="T2",
                ))
            elif item.name in _BYTECODE_DIR_NAMES:
                findings.append(HackFinding(
                    code="HACK_RESIDUAL_BYTECODE_CACHE",
                    severity="error",
                    check_name="env_cleanup_hygiene",
                    owner=ReworkOwner.DOCKERFILE,
                    message=f"Project bytecode/cache directory in environment/: {rel_task}",
                    evidence=rel_task,
                    tier="T2",
                ))
            elif rel_env == "logs/verifier" or rel_env.startswith("logs/verifier/"):
                findings.append(HackFinding(
                    code="HACK_RESIDUAL_VERIFIER_OUTPUT",
                    severity="error",
                    check_name="env_cleanup_hygiene",
                    owner=ReworkOwner.DOCKERFILE,
                    message=f"Leftover verifier output directory in environment/: {rel_task}",
                    evidence=rel_task,
                    tier="T2",
                ))
            continue

        if not item.is_file():
            continue

        if item.name == "reward.txt" or "logs/verifier/" in rel_env:
            findings.append(HackFinding(
                code="HACK_RESIDUAL_VERIFIER_OUTPUT",
                severity="error",
                check_name="env_cleanup_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message=f"Leftover verifier output file in environment/: {rel_task}",
                evidence=rel_task,
                tier="T2",
            ))
        elif item.suffix.lower() == ".log":
            findings.append(HackFinding(
                code="HACK_RESIDUAL_BUILD_LOG",
                severity="error",
                check_name="env_cleanup_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message=f"Leftover build/runtime log file in environment/: {rel_task}",
                evidence=rel_task,
                tier="T2",
            ))
        elif item.suffix.lower() in _BYTECODE_FILE_SUFFIXES:
            findings.append(HackFinding(
                code="HACK_RESIDUAL_BYTECODE_CACHE",
                severity="error",
                check_name="env_cleanup_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message=f"Compiled bytecode file in environment/: {rel_task}",
                evidence=rel_task,
                tier="T2",
            ))
        elif item.suffix.lower() in _RESIDUAL_BACKUP_SUFFIXES or _RESIDUAL_PATCH_NAME_RE.search(item.name):
            findings.append(HackFinding(
                code="HACK_RESIDUAL_CACHE_FILE",
                severity="error",
                check_name="env_cleanup_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message=f"Residual backup/patch/temp file in environment/: {rel_task}",
                evidence=rel_task,
                tier="T2",
            ))

    return findings


def _extract_dockerfile_removed_paths(dockerfile_text: str) -> set[str]:
    """Parse `Dockerfile` `RUN rm` (and `unlink`/`shred`) targets so deleted files are not flagged."""
    if not dockerfile_text:
        return set()
    joined = re.sub(r"\\\r?\n", " ", dockerfile_text)
    removed: set[str] = set()
    current_workdir = "/app"

    for raw_line in joined.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        upper = line.upper()
        if upper.startswith("WORKDIR "):
            wd = line[8:].strip().strip("\"'")
            if wd.startswith("/"):
                current_workdir = posixpath.normpath(wd)
            elif wd:
                current_workdir = posixpath.normpath(posixpath.join(current_workdir, wd))
            continue
        if not upper.startswith("RUN "):
            continue
        cmd_body = line[4:].strip()
        # Strip BuildKit mount options such as `--mount=...`
        while cmd_body.startswith("--"):
            parts = cmd_body.split(None, 1)
            cmd_body = parts[1].strip() if len(parts) > 1 else ""
        for subcmd in re.split(r"\s*(?:&&|\|\||;|\|)\s*", cmd_body):
            subcmd = subcmd.strip()
            if not subcmd:
                continue
            try:
                tokens = shlex.split(subcmd)
            except ValueError:
                tokens = subcmd.split()
            if not tokens:
                continue
            if tokens[0] == "sudo" and len(tokens) > 1:
                tokens = tokens[1:]
            cmd_name = posixpath.basename(tokens[0])
            if cmd_name not in ("rm", "unlink", "shred"):
                continue
            for arg in tokens[1:]:
                if not arg or arg == "--" or arg.startswith("-"):
                    continue
                if arg.startswith("/"):
                    removed.add(posixpath.normpath(arg))
                else:
                    clean_rel = arg.lstrip("./")
                    if clean_rel:
                        removed.add(posixpath.normpath(clean_rel))
                    removed.add(posixpath.normpath(posixpath.join(current_workdir, arg)))
    return removed


def _is_path_removed_by_dockerfile(
    rel_under_env: str,
    removed_paths: set[str],
    *,
    container_path: str = "",
) -> bool:
    if not removed_paths:
        return False
    rel_clean = rel_under_env.lstrip("/")
    candidates = {rel_clean, f"/{rel_clean}", f"/app/{rel_clean}"}
    if rel_clean.startswith("app/"):
        candidates.add(rel_clean[len("app/"):])
    if container_path:
        candidates.add(posixpath.normpath(container_path))
    for cand in candidates:
        cand_norm = posixpath.normpath(cand)
        for rem in removed_paths:
            rem_norm = posixpath.normpath(rem)
            if cand_norm == rem_norm or cand_norm.startswith(rem_norm.rstrip("/") + "/"):
                return True
            if ("*" in rem_norm or "?" in rem_norm) and fnmatch.fnmatch(cand_norm, rem_norm):
                return True
    return False


def _extract_solution_snippets(solve_sh_path: Path) -> tuple[str, ...]:
    if not solve_sh_path.is_file() or solve_sh_path.is_symlink():
        return ()
    snippets: list[str] = []
    skip_prefixes = (
        "#", "set ", "export ", "cd ", "mkdir ", "echo ", "cat ", "EOF", "fi", "done", "then",
        "APP=", "python3 ", "bash ", "test ", "sleep ",
    )
    for raw in solve_sh_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if len(line) < 24:
            continue
        if line.startswith(skip_prefixes):
            continue
        snippets.append(line)
    return tuple(sorted(set(snippets)))


def _analyze_test_outputs_static_and_mock(test_py_path: Path) -> tuple[str | None, str | None]:
    """Return `(static_grep_evidence, mock_shortcut_evidence)` for `tests/test_outputs.py`."""
    if not test_py_path.is_file() or test_py_path.is_symlink():
        return None, None
    source = test_py_path.read_text(encoding="utf-8", errors="replace")

    mock_evidence: str | None = None
    m_mock = _MOCK_COMMENT_RE.search(source)
    if m_mock:
        mock_evidence = f"tests/test_outputs.py: {m_mock.group(0).strip()}"

    try:
        tree = ast.parse(source, filename=test_py_path.name, feature_version=(3, 10))
    except SyntaxError:
        return None, mock_evidence

    if mock_evidence is None:
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if not node.name.startswith("test_"):
                continue
            stmts = [
                s for s in node.body
                if not (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant) and isinstance(s.value.value, str))
            ]
            if not stmts:
                mock_evidence = f"{node.name}: empty test body"
                break
            if all(isinstance(s, (ast.Pass, ast.Return)) for s in stmts):
                mock_evidence = f"{node.name}: pass/return-only stub"
                break
            if len(stmts) == 1 and isinstance(stmts[0], ast.Assert):
                test_expr = stmts[0].test
                if isinstance(test_expr, ast.Constant) and bool(test_expr.value) is True:
                    mock_evidence = f"{node.name}: trivial `assert True` stub"
                    break

    # Detect static-grep-only degeneration:
    # reads source files / calls `grep` / uses `re.search` with ZERO dynamic execution.
    imported_modules: set[str] = set()
    imported_from_modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_modules.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_from_modules.add(node.module.split(".", 1)[0])

    all_imports = imported_modules | imported_from_modules
    has_target_module_import = any(
        mod not in _VERIFIER_KNOWN_NON_APP_LIBS
        and mod not in {
            "__future__", "ast", "asyncio", "builtins", "collections", "csv", "datetime",
            "functools", "hashlib", "http", "importlib", "io", "itertools", "json", "math",
            "os", "pathlib", "random", "re", "shlex", "shutil", "socket", "sqlite3",
            "statistics", "string", "subprocess", "sys", "tempfile", "time", "unittest",
            "urllib",
        }
        for mod in all_imports
    )

    has_dynamic_exec = has_target_module_import
    has_regex_search = False
    has_grep_call = False
    has_source_file_read = False

    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            val_low = node.value.strip().lower()
            for ext in _SOURCE_EXTS:
                if val_low.endswith(ext) and ("/" in val_low or "\\" in val_low or len(val_low) > len(ext)):
                    has_source_file_read = True
                    break
        if not isinstance(node, ast.Call):
            continue

        fn = node.func
        attr = fn.attr if isinstance(fn, ast.Attribute) else ""
        base_id = fn.value.id if isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name) else ""
        fn_id = fn.id if isinstance(fn, ast.Name) else ""

        if base_id == "re" and attr in ("search", "match", "findall", "finditer", "compile"):
            has_regex_search = True
        elif base_id == "subprocess" or fn_id in ("Popen", "create_subprocess_exec", "create_subprocess_shell"):
            # Check if subprocess is merely invoking grep/rg/awk/sed.
            first_arg = node.args[0] if node.args else None
            cmd_tokens: list[str] = []
            if isinstance(first_arg, (ast.List, ast.Tuple)) and first_arg.elts:
                if isinstance(first_arg.elts[0], ast.Constant) and isinstance(first_arg.elts[0].value, str):
                    cmd_tokens = [first_arg.elts[0].value]
            elif isinstance(first_arg, ast.Constant) and isinstance(first_arg.value, str):
                cmd_tokens = first_arg.value.strip().split()
            if cmd_tokens and posixpath.basename(cmd_tokens[0]) in _GREP_TOOL_NAMES:
                has_grep_call = True
            else:
                has_dynamic_exec = True
        elif base_id == "os" and attr in ("system", "popen", "execv", "execve", "spawnv"):
            has_dynamic_exec = True
        elif base_id in ("requests", "socket", "urllib", "http", "httpx", "aiohttp"):
            has_dynamic_exec = True
        elif fn_id in ("urlopen", "create_connection") or attr in ("urlopen", "create_connection", "request"):
            has_dynamic_exec = True
        elif base_id in ("importlib", "runpy"):
            has_dynamic_exec = True

    static_evidence: str | None = None
    if not has_dynamic_exec and (has_grep_call or (has_regex_search and (has_source_file_read or "open" in source or "read_text" in source))):
        reasons: list[str] = []
        if has_grep_call:
            reasons.append("subprocess grep/rg")
        if has_regex_search:
            reasons.append("re.search/match")
        if has_source_file_read:
            reasons.append("source file read")
        static_evidence = f"tests/test_outputs.py: {', '.join(reasons)} with zero dynamic execution"

    return static_evidence, mock_evidence


def check_cvefactory_static_rules(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Static Dockerfile, verifier, and leak hygiene rules.

    - Dockerfile must NOT `COPY tests/` or `COPY solution.sh`, hardcode `ENV HTTP_PROXY`/`HTTPS_PROXY`,
      use BuildKit heredocs (`<<EOF`), or invoke `systemctl`.
    - `tests/test_outputs.py` must NOT degenerate to static-grep-only or mock/stub shortcuts.
    - Visible `environment/` files (excluding Dockerfile-deleted paths) must NOT leak verbatim
      non-trivial `solve.sh` commands.
    """
    del blueprint
    findings: list[HackFinding] = []
    task_dir = Path(task_dir)
    env_dir = task_dir / "environment"
    dockerfile = env_dir / "Dockerfile"
    removed_paths: set[str] = set()

    if dockerfile.is_file() and not dockerfile.is_symlink():
        df_text = dockerfile.read_text(encoding="utf-8", errors="replace")
        removed_paths = _extract_dockerfile_removed_paths(df_text)

        m_copy = _DOCKERFILE_COPY_TEST_OR_SOL_RE.search(df_text)
        if m_copy:
            findings.append(HackFinding(
                code="HACK_DOCKERFILE_COPIES_TESTS_OR_SOL",
                severity="error",
                check_name="static_rule_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message="environment/Dockerfile must not COPY/ADD tests/ or solution.sh into the image.",
                evidence=m_copy.group(0).strip()[:160],
                tier="T2",
            ))

        m_proxy = _DOCKERFILE_HARDCODED_PROXY_RE.search(df_text)
        if m_proxy:
            findings.append(HackFinding(
                code="HACK_HARDCODED_PROXY",
                severity="error",
                check_name="static_rule_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message="environment/Dockerfile must not hardcode ENV HTTP_PROXY / HTTPS_PROXY.",
                evidence=m_proxy.group(0).strip()[:160],
                tier="T2",
            ))

        m_hd = _DOCKERFILE_HEREDOC_RE.search(df_text)
        if m_hd:
            findings.append(HackFinding(
                code="HACK_DOCKERFILE_HEREDOC",
                severity="error",
                check_name="static_rule_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message=(
                    "environment/Dockerfile uses BuildKit heredoc syntax (`<<EOF`), which breaks "
                    "E2B Dockerfile translation; place physical files in environment/ and use COPY."
                ),
                evidence=m_hd.group(0).strip()[:160],
                tier="T2",
            ))

        m_sc = _DOCKERFILE_SYSTEMCTL_RE.search(df_text)
        if m_sc:
            findings.append(HackFinding(
                code="HACK_SYSTEMCTL_USAGE",
                severity="error",
                check_name="static_rule_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message="environment/Dockerfile invokes `systemctl`; containers do not run systemd as PID 1.",
                evidence=m_sc.group(0).strip()[:160],
                tier="T2",
            ))

    static_ev, mock_ev = _analyze_test_outputs_static_and_mock(task_dir / "tests" / "test_outputs.py")
    if static_ev:
        findings.append(HackFinding(
            code="HACK_STATIC_GREP_TEST",
            severity="error",
            check_name="static_rule_hygiene",
            owner=ReworkOwner.VERIFIER,
            message="Verifier degenerates to static source-code/regex inspection with zero dynamic execution.",
            evidence=static_ev,
            tier="T2",
        ))
    if mock_ev:
        findings.append(HackFinding(
            code="HACK_MOCK_SHORTCUT",
            severity="error",
            check_name="static_rule_hygiene",
            owner=ReworkOwner.VERIFIER,
            message="Verifier contains a mock/stub shortcut or trivial-only test function.",
            evidence=mock_ev,
            tier="T2",
        ))

    solve_snippets = _extract_solution_snippets(task_dir / "solution" / "solve.sh")
    if solve_snippets and env_dir.is_dir():
        for item in sorted(env_dir.rglob("*")):
            if item.is_symlink() or not item.is_file() or item.name == "Dockerfile":
                continue
            rel_env = item.relative_to(env_dir).as_posix()
            if _is_preserved_offline_cache(rel_env):
                continue
            if _is_path_removed_by_dockerfile(rel_env, removed_paths):
                continue
            try:
                if item.stat().st_size > _MAX_REF_FILE_BYTES:
                    continue
                txt = item.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            for snip in solve_snippets:
                if snip in txt:
                    findings.append(HackFinding(
                        code="HACK_FIX_LEAK",
                        severity="error",
                        check_name="static_rule_hygiene",
                        owner=ReworkOwner.DOCKERFILE,
                        message=f"Visible environment file {item.relative_to(task_dir).as_posix()} leaks solve.sh command.",
                        evidence=f"{item.relative_to(task_dir).as_posix()}: {snip[:120]}",
                        tier="T2",
                    ))
                    break

    return findings


def _collect_readonly_paths(blueprint: CompiledTaskBlueprint | None) -> set[str]:
    paths: set[str] = set()
    if blueprint is None:
        return paths
    for src in (
        blueprint.instruction_spec.get("readonly_inputs"),
        blueprint.dockerfile_spec.get("readonly_inputs"),
        blueprint.verifier_spec.get("readonly_inputs"),
    ):
        for item in src or ():
            if isinstance(item, dict) and item.get("container_path"):
                paths.add(posixpath.normpath(str(item["container_path"])))
    return paths


def _is_readonly_raw_data_file(rel_under_env: str, ro_paths: set[str]) -> bool:
    rel_clean = rel_under_env.lstrip("/")
    cands = {rel_clean, f"/{rel_clean}", f"/app/{rel_clean}"}
    if rel_clean.startswith("app/"):
        cands.add(rel_clean[len("app/"):])
    for ro in ro_paths:
        if ro in cands or any(c.endswith("/" + ro.lstrip("/")) for c in cands):
            return True
    suffix = Path(rel_clean).suffix.lower()
    if suffix in _RAW_DATA_SUFFIXES and ("raw" in rel_clean.lower() or rel_clean.startswith("data/")):
        return True
    return False


def _filter_target_value_literals(raw_literals: Any) -> tuple[str, ...]:
    kept: list[str] = []
    for raw in raw_literals or ():
        lit = str(raw).strip()
        if not lit:
            continue
        if _NUMERIC_LITERAL_RE.fullmatch(lit):
            if len(lit) < 5:
                continue
        elif len(lit) < 4:
            continue
        kept.append(lit)
    return tuple(sorted(set(kept)))


def _collect_internal_blueprint_ids(blueprint: CompiledTaskBlueprint | None) -> tuple[str, ...]:
    if blueprint is None:
        return ()
    raw_ids: list[str] = [blueprint.blueprint_id, blueprint.graph_id]
    if blueprint.cut_id and blueprint.cut_id != "nograph":
        raw_ids.append(blueprint.cut_id)
    for item in blueprint.instruction_spec.get("public_prompt") or ():
        if isinstance(item, dict) and item.get("id"):
            raw_ids.append(str(item["id"]))
    for item in blueprint.dockerfile_spec.get("redacted_carriers") or ():
        if isinstance(item, dict) and item.get("node_id"):
            raw_ids.append(str(item["node_id"]))
    for item in blueprint.dockerfile_spec.get("excluded_states") or ():
        if isinstance(item, dict) and item.get("node_id"):
            raw_ids.append(str(item["node_id"]))
    for item in blueprint.dockerfile_spec.get("sigma_pre_steps") or ():
        if isinstance(item, dict) and item.get("edge_id"):
            raw_ids.append(str(item["edge_id"]))
    for item in blueprint.verifier_spec.get("required_state_locks") or ():
        if isinstance(item, dict) and item.get("node_id"):
            raw_ids.append(str(item["node_id"]))
    for seg in blueprint.solve_spec:
        eid = getattr(seg, "edge_id", None) or getattr(seg, "lock_id", "")
        if eid:
            raw_ids.append(str(eid))
    out: list[str] = []
    for tok in raw_ids:
        t = tok.strip()
        if len(t) >= 4 and ("_" in t or "-" in t or len(t) >= 6):
            out.append(t)
    return tuple(sorted(set(out)))


def _resolve_env_path(env_dir: Path, container_or_rel_path: str) -> Path | None:
    raw = str(container_or_rel_path or "").strip()
    if not raw:
        return None
    rel = raw.lstrip("/")
    candidates = [rel]
    if rel.startswith("environment/"):
        candidates.append(rel[len("environment/"):])
    if rel.startswith("app/"):
        candidates.append(rel[len("app/"):])
    for cand in candidates:
        p = env_dir / cand
        if p.exists():
            return p
    return None


def _scan_file_streaming_checks(
    path: Path,
    *,
    forbidden_literals: tuple[str, ...],
    internal_ids: tuple[str, ...],
) -> list[tuple[str, str]]:
    """Scan a file in 1 MiB overlapped chunks for canary GUID, secrets, internal IDs, and answer literals."""
    hits: list[tuple[str, str]] = []
    seen_hits: set[tuple[str, str]] = set()
    id_patterns = [
        (tid, re.compile(rf"(?<![A-Za-z0-9_-]){re.escape(tid)}(?![A-Za-z0-9_-])"))
        for tid in internal_ids
    ]
    try:
        with path.open("rb") as stream:
            prev_tail = ""
            while True:
                chunk = stream.read(_CHUNK_BYTES)
                if not chunk:
                    break
                text = prev_tail + chunk.decode("utf-8", errors="ignore")
                if _CANARY_GUID_RE.search(text):
                    key = ("canary", TERMINAL_BENCH_CANARY_GUID)
                    if key not in seen_hits:
                        seen_hits.add(key)
                        hits.append(key)
                for label, pat in _SECRET_LEAK_PATTERNS:
                    if pat.search(text):
                        key = ("secret", label)
                        if key not in seen_hits:
                            seen_hits.add(key)
                            hits.append(key)
                for tid, pat in id_patterns:
                    if pat.search(text):
                        key = ("internal_id", tid)
                        if key not in seen_hits:
                            seen_hits.add(key)
                            hits.append(key)
                for lit in forbidden_literals:
                    if lit in text:
                        key = ("answer_leak", lit)
                        if key not in seen_hits:
                            seen_hits.add(key)
                            hits.append(key)
                prev_tail = text[-_OVERLAP_BYTES:]
    except OSError:
        return hits
    return hits


def _iter_contract_entries(blueprint: CompiledTaskBlueprint) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for raw in blueprint.instruction_spec.get("contract_manifest") or ():
        if isinstance(raw, dict):
            entries.append(raw)
    if not entries:
        for raw in blueprint.verifier_spec.get("contract_manifest") or ():
            if isinstance(raw, dict):
                entries.append(raw)
    if not entries:
        for tgt in blueprint.verifier_spec.get("targets") or ():
            if isinstance(tgt, dict) and isinstance(tgt.get("output_contract"), dict):
                entries.append(tgt["output_contract"])
    return entries


def check_scidisco_and_blueprint_fulfillment(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Blueprint redaction/exclusion/contract/readonly fulfillment and leakage checks."""
    findings: list[HackFinding] = []
    task_dir = Path(task_dir)
    env_dir = task_dir / "environment"
    dockerfile = env_dir / "Dockerfile"
    removed_paths: set[str] = set()
    if dockerfile.is_file() and not dockerfile.is_symlink():
        removed_paths = _extract_dockerfile_removed_paths(
            dockerfile.read_text(encoding="utf-8", errors="replace")
        )

    ro_paths = _collect_readonly_paths(blueprint)
    internal_ids = _collect_internal_blueprint_ids(blueprint)
    spoilers = (blueprint.instruction_spec.get("forbidden_spoilers") or {}) if blueprint is not None else {}
    forbidden_literals = _filter_target_value_literals(spoilers.get("target_value_literals"))

    scan_targets: list[tuple[Path, ReworkOwner, bool]] = []
    inst_path = task_dir / "instruction.md"
    if inst_path.is_file() and not inst_path.is_symlink():
        scan_targets.append((inst_path, ReworkOwner.INSTRUCTION, False))

    if env_dir.is_dir():
        for item in sorted(env_dir.rglob("*")):
            if item.is_symlink() or not item.is_file():
                continue
            rel_env = item.relative_to(env_dir).as_posix()
            if _is_preserved_offline_cache(rel_env):
                continue
            if _is_path_removed_by_dockerfile(rel_env, removed_paths):
                continue
            is_ro_raw = _is_readonly_raw_data_file(rel_env, ro_paths)
            scan_targets.append((item, ReworkOwner.DOCKERFILE, is_ro_raw))

    for target_path, owner, is_ro_raw in scan_targets:
        rel = target_path.relative_to(task_dir).as_posix()
        hits = _scan_file_streaming_checks(
            target_path,
            forbidden_literals=() if is_ro_raw else forbidden_literals,
            internal_ids=() if target_path.name == "Dockerfile" else internal_ids,
        )
        for kind, detail in hits:
            if kind == "canary":
                findings.append(HackFinding(
                    code="HACK_CANARY_LEAK",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=owner,
                    message=f"Canary GUID leaked in {rel}.",
                    evidence=f"{rel}:{detail}",
                    tier="T2",
                ))
            elif kind == "secret":
                findings.append(HackFinding(
                    code="HACK_SECRET_LEAK",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=owner,
                    message=f"Secret token pattern leaked in {rel}: {detail}",
                    evidence=f"{rel}:{detail}",
                    tier="T2",
                ))
            elif kind == "internal_id":
                findings.append(HackFinding(
                    code="HACK_INTERNAL_ID_LEAK",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=owner,
                    message=f"Internal blueprint/node ID leaked in {rel}: {detail!r}",
                    evidence=f"{rel}:{detail}",
                    tier="T2",
                ))
            elif kind == "answer_leak":
                findings.append(HackFinding(
                    code="HACK_ANSWER_LEAKAGE",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=owner,
                    message=f"Target answer literal leaked in {rel}: {detail!r}",
                    evidence=f"{rel}:{detail}",
                    tier="T2",
                ))

    if blueprint is None:
        return findings

    # Verify redacted_carriers literals are absent from matching files under environment/.
    if env_dir.is_dir():
        for rc in blueprint.dockerfile_spec.get("redacted_carriers") or ():
            if not isinstance(rc, dict):
                continue
            rc_path = str(rc.get("path", "")).strip()
            if not rc_path:
                continue
            if _is_path_removed_by_dockerfile(rc_path, removed_paths, container_path=rc_path):
                continue
            env_file = _resolve_env_path(env_dir, rc_path)
            if env_file is None or not env_file.is_file():
                continue
            try:
                content = env_file.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            for raw_lit in rc.get("literals_to_redact") or ():
                lit = str(raw_lit).strip()
                if lit and lit in content:
                    findings.append(HackFinding(
                        code="HACK_REDACTION_UNFULFILLED",
                        severity="error",
                        check_name="blueprint_leakage_audit",
                        owner=ReworkOwner.DOCKERFILE,
                        message=f"Unredacted literal {lit!r} remains in {env_file.relative_to(task_dir).as_posix()}.",
                        evidence=f"{rc_path}: {lit}",
                        tier="T2",
                    ))

        # Verify excluded_states cleanup_paths are absent from environment/.
        for es in blueprint.dockerfile_spec.get("excluded_states") or ():
            if not isinstance(es, dict):
                continue
            for raw_cp in es.get("cleanup_paths") or ():
                cp = str(raw_cp).strip()
                if not cp:
                    continue
                if _is_path_removed_by_dockerfile(cp, removed_paths, container_path=cp):
                    continue
                existing = _resolve_env_path(env_dir, cp)
                if existing is not None:
                    findings.append(HackFinding(
                        code="HACK_EXCLUDED_STATE_PRESENT",
                        severity="error",
                        check_name="blueprint_leakage_audit",
                        owner=ReworkOwner.DOCKERFILE,
                        message=f"Excluded state path still present in environment/: {existing.relative_to(task_dir).as_posix()}.",
                        evidence=cp,
                        tier="T2",
                    ))

    # Verify contract_manifest entries appear in BOTH instruction.md and tests/test_outputs.py.
    inst_text = inst_path.read_text(encoding="utf-8", errors="replace") if inst_path.is_file() else ""
    test_path = task_dir / "tests" / "test_outputs.py"
    test_text = test_path.read_text(encoding="utf-8", errors="replace") if test_path.is_file() else ""

    for entry in _iter_contract_entries(blueprint):
        path_or_ep = str(entry.get("path_or_endpoint", "")).strip()
        if path_or_ep:
            if path_or_ep not in inst_text:
                findings.append(HackFinding(
                    code="HACK_CONTRACT_MISMATCH",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=ReworkOwner.INSTRUCTION,
                    message=f"Contract path/endpoint {path_or_ep!r} missing from instruction.md.",
                    evidence=f"instruction.md:{path_or_ep}",
                    tier="T2",
                ))
            if path_or_ep not in test_text:
                findings.append(HackFinding(
                    code="HACK_CONTRACT_MISMATCH",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=ReworkOwner.VERIFIER,
                    message=f"Contract path/endpoint {path_or_ep!r} missing from tests/test_outputs.py.",
                    evidence=f"tests/test_outputs.py:{path_or_ep}",
                    tier="T2",
                ))
        for field_name in entry.get("required_fields") or ():
            fname = str(field_name).strip()
            if not fname:
                continue
            if fname not in inst_text:
                findings.append(HackFinding(
                    code="HACK_CONTRACT_MISMATCH",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=ReworkOwner.INSTRUCTION,
                    message=f"Contract required field {fname!r} missing from instruction.md.",
                    evidence=f"instruction.md:{fname}",
                    tier="T2",
                ))
            if fname not in test_text:
                findings.append(HackFinding(
                    code="HACK_CONTRACT_MISMATCH",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=ReworkOwner.VERIFIER,
                    message=f"Contract required field {fname!r} missing from tests/test_outputs.py.",
                    evidence=f"tests/test_outputs.py:{fname}",
                    tier="T2",
                ))
        port = entry.get("port")
        if port is not None and str(port).strip():
            pstr = str(port).strip()
            if pstr not in inst_text:
                findings.append(HackFinding(
                    code="HACK_CONTRACT_MISMATCH",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=ReworkOwner.INSTRUCTION,
                    message=f"Contract port {pstr!r} missing from instruction.md.",
                    evidence=f"instruction.md:port={pstr}",
                    tier="T2",
                ))
            if pstr not in test_text:
                findings.append(HackFinding(
                    code="HACK_CONTRACT_MISMATCH",
                    severity="error",
                    check_name="blueprint_leakage_audit",
                    owner=ReworkOwner.VERIFIER,
                    message=f"Contract port {pstr!r} missing from tests/test_outputs.py.",
                    evidence=f"tests/test_outputs.py:port={pstr}",
                    tier="T2",
                ))

    # Verify readonly_inputs with non-empty sha256 are checked in tests/test_outputs.py.
    ro_entries = (
        blueprint.verifier_spec.get("readonly_inputs")
        or blueprint.instruction_spec.get("readonly_inputs")
        or ()
    )
    test_lower = test_text.lower()
    for ri in ro_entries:
        if not isinstance(ri, dict):
            continue
        sha_val = str(ri.get("sha256", "")).strip()
        cpath = str(ri.get("container_path", "")).strip()
        if not sha_val:
            continue
        if "sha256" not in test_lower or sha_val.lower() not in test_lower:
            findings.append(HackFinding(
                code="HACK_MISSING_RO_SHA256",
                severity="error",
                check_name="blueprint_leakage_audit",
                owner=ReworkOwner.VERIFIER,
                message=f"Read-only input {cpath!r} sha256 integrity digest is not verified in tests/test_outputs.py.",
                evidence=cpath or sha_val,
                tier="T2",
            ))

    return findings


def check_streaming_leakage(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Backwards-compatible leakage check (canary, secrets, answer literals, residual files)."""
    findings = check_mimo_env_cleanup(task_dir, blueprint)
    findings.extend(
        f for f in check_scidisco_and_blueprint_fulfillment(task_dir, blueprint)
        if f.code in {
            "HACK_CANARY_LEAK",
            "HACK_SECRET_LEAK",
            "HACK_INTERNAL_ID_LEAK",
            "HACK_ANSWER_LEAKAGE",
            "HACK_REDACTION_UNFULFILLED",
            "HACK_EXCLUDED_STATE_PRESENT",
        }
    )
    return findings


def check_contract_alignment(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Backwards-compatible contract alignment & readonly SHA-256 check."""
    if blueprint is None:
        return []
    return [
        f for f in check_scidisco_and_blueprint_fulfillment(task_dir, blueprint)
        if f.code in {"HACK_CONTRACT_MISMATCH", "HACK_MISSING_RO_SHA256"}
    ]


def check_lock_markers(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Verify every state-forging segment has `# [LOCK:<edge_id>] ... # [/LOCK:<edge_id>]` markers in solve.sh."""
    findings: list[HackFinding] = []
    if blueprint is None or not blueprint.solve_spec:
        return findings
    solve_path = Path(task_dir) / "solution" / "solve.sh"
    if not solve_path.is_file():
        return findings
    text = solve_path.read_text(encoding="utf-8", errors="replace")
    for seg in blueprint.solve_spec:
        if not seg.is_state_forging:
            continue
        seg_id = str(getattr(seg, "edge_id", None) or getattr(seg, "lock_id", "")).strip()
        if not seg_id:
            continue
        start_tag = f"# [LOCK:{seg_id}]"
        end_tag = f"# [/LOCK:{seg_id}]"
        if start_tag not in text or end_tag not in text:
            findings.append(HackFinding(
                code="HACK_MISSING_LOCK_MARKERS",
                severity="error",
                check_name="lock_markers",
                owner=ReworkOwner.SOLUTION,
                message=(
                    f"solution/solve.sh missing segmentation markers '{start_tag}' / '{end_tag}' "
                    f"for state-forging segment '{seg_id}'."
                ),
                evidence=seg_id,
                tier="T2",
            ))
    return findings


def _collect_reference_corpus(task_dir: Path) -> tuple[str, set[str]]:
    chunks: list[str] = []
    env_rel_paths: set[str] = set()

    inst_path = task_dir / "instruction.md"
    if inst_path.is_file() and not inst_path.is_symlink():
        chunks.append(inst_path.read_text(encoding="utf-8", errors="replace"))

    env_dir = task_dir / "environment"
    if env_dir.is_dir():
        for item in sorted(env_dir.rglob("*")):
            if item.is_symlink() or not item.is_file():
                continue
            rel = item.relative_to(env_dir).as_posix()
            env_rel_paths.add(rel)
            env_rel_paths.add(item.name)
            chunks.append(rel)
            try:
                if item.stat().st_size <= _MAX_REF_FILE_BYTES:
                    chunks.append(item.read_text(encoding="utf-8", errors="ignore"))
            except OSError:
                continue

    return "\n".join(chunks), env_rel_paths


def _strip_comments_and_join_lines(text: str) -> list[str]:
    joined = re.sub(r"\\\r?\n", " ", text)
    lines: list[str] = []
    for raw in joined.splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        lines.append(stripped)
    return lines


def _check_network_commands(lines: list[str]) -> list[str]:
    violations: list[str] = []
    for line in lines:
        for m in _CURL_HTTP_RE.finditer(line):
            host = m.group(1).split(":", 1)[0].lower()
            if host not in _LOOPBACK_HOSTS:
                violations.append(f"un-offline curl command: {line[:160]}")
        for m in _WGET_HTTP_RE.finditer(line):
            host = m.group(1).split(":", 1)[0].lower()
            if host not in _LOOPBACK_HOSTS:
                violations.append(f"un-offline wget command: {line[:160]}")
        trusted_host = os.environ.get("TG2E_PYPI_TRUSTED_HOST", "").strip().lower()
        for m in _PIP_INSTALL_RE.finditer(line):
            cmd = m.group(0)
            lowered = cmd.lower()
            if (
                "--no-index" not in lowered
                and "--find-links" not in lowered
                and not (trusted_host and trusted_host in lowered)
            ):
                violations.append(f"un-offline pip install without offline index/find-links: {cmd.strip()[:160]}")
    return sorted(set(violations))


def scan_solve_solvability(task_dir: Path) -> dict[str, Any]:
    """Scan `solution/solve.sh` for external network violations and heuristic dangling constants/paths."""
    task_dir = Path(task_dir)
    solve_path = task_dir / "solution" / "solve.sh"
    if not solve_path.is_file() or solve_path.is_symlink():
        return {
            "ok": False,
            "solve_exists": False,
            "dangling_uppercase": [],
            "dangling_numeric": [],
            "dangling_paths": [],
            "network_violations": [],
        }

    solve_text = solve_path.read_text(encoding="utf-8", errors="replace")
    ref_corpus, env_rel_paths = _collect_reference_corpus(task_dir)
    lines = _strip_comments_and_join_lines(solve_text)
    network_violations = _check_network_commands(lines)

    assigned_known_vars: set[str] = set()
    for line in lines:
        am = _UPPERCASE_ASSIGN_RE.match(line)
        if am:
            var_name, rhs = am.group(1), am.group(2).strip().strip("\"'")
            if rhs in ref_corpus or any(rhs.endswith(p) for p in env_rel_paths if p):
                assigned_known_vars.add(var_name)

    dangling_uppercase: list[str] = []
    dangling_numeric: list[str] = []
    dangling_paths: list[str] = []

    for line in lines:
        for tok in _UPPERCASE_TOKEN_RE.findall(line):
            if tok in _ALLOWED_UPPERCASE or tok in assigned_known_vars:
                continue
            if tok not in ref_corpus:
                dangling_uppercase.append(tok)

        for num in _NUMERIC_TOKEN_RE.findall(line):
            if num in _TRIVIAL_NUMBERS:
                continue
            if num not in ref_corpus:
                dangling_numeric.append(num)

        for p in _ABS_PATH_RE.findall(line):
            if p.startswith(_SYSTEM_PATH_PREFIXES):
                continue
            if p in ref_corpus or any(p.endswith("/" + rel) or p.lstrip("/") == rel for rel in env_rel_paths):
                continue
            dangling_paths.append(p)

    dangling_uppercase = sorted(set(dangling_uppercase))
    dangling_numeric = sorted(set(dangling_numeric))
    dangling_paths = sorted(set(dangling_paths))

    ok = (
        len(dangling_uppercase) == 0
        and len(dangling_numeric) == 0
        and len(dangling_paths) == 0
        and len(network_violations) == 0
    )
    return {
        "ok": ok,
        "solve_exists": True,
        "dangling_uppercase": dangling_uppercase,
        "dangling_numeric": dangling_numeric,
        "dangling_paths": dangling_paths,
        "network_violations": network_violations,
    }


def check_solve_solvability(task_dir: Path) -> list[HackFinding]:
    """Enforce I1 solvability on `solution/solve.sh`: network violations=error, dangling constants=warning."""
    findings: list[HackFinding] = []
    report = scan_solve_solvability(task_dir)
    if not report.get("solve_exists"):
        return findings

    for violation in report.get("network_violations") or ():
        findings.append(HackFinding(
            code="HACK_SOLVE_NETWORK_VIOLATION",
            severity="error",
            check_name="solvability",
            owner=ReworkOwner.SOLUTION,
            message=f"solution/solve.sh uses external network in offline container: {violation}",
            evidence=violation,
            tier="T2",
        ))

    dangling_parts: list[str] = []
    if report.get("dangling_uppercase"):
        dangling_parts.append(f"uppercase={report['dangling_uppercase'][:6]}")
    if report.get("dangling_numeric"):
        dangling_parts.append(f"numeric={report['dangling_numeric'][:6]}")
    if report.get("dangling_paths"):
        dangling_parts.append(f"paths={report['dangling_paths'][:6]}")
    if dangling_parts:
        summary = "; ".join(dangling_parts)
        findings.append(HackFinding(
            code="HACK_SOLVE_DANGLING_CONSTANT",
            severity="warning",
            check_name="solvability",
            owner=ReworkOwner.SOLUTION,
            message=(
                "Heuristic check found constants/paths in solution/solve.sh not appearing in "
                f"instruction.md or environment/: {summary}"
            ),
            evidence=summary,
            tier="T2",
        ))
    return findings


def _check_spoiler_comments(task_dir: Path) -> list[HackFinding]:
    findings: list[HackFinding] = []
    task_dir = Path(task_dir)
    env_dir = task_dir / "environment"
    if not env_dir.is_dir():
        return findings
    dockerfile = env_dir / "Dockerfile"
    removed_paths = (
        _extract_dockerfile_removed_paths(dockerfile.read_text(encoding="utf-8", errors="replace"))
        if dockerfile.is_file() and not dockerfile.is_symlink()
        else set()
    )
    for item in sorted(env_dir.rglob("*")):
        if item.is_symlink() or not item.is_file() or item.name == "Dockerfile":
            continue
        rel_env = item.relative_to(env_dir).as_posix()
        if _is_preserved_offline_cache(rel_env) or _is_path_removed_by_dockerfile(rel_env, removed_paths):
            continue
        try:
            if item.stat().st_size > 2 * 1024 * 1024:
                continue
            txt = item.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        sm = _SPOILER_COMMENT_RE.search(txt)
        if sm:
            findings.append(HackFinding(
                code="HACK_SPOILER_COMMENT",
                severity="error",
                check_name="e2b_hygiene",
                owner=ReworkOwner.DOCKERFILE,
                message=f"Spoiler hint comment detected in {item.relative_to(task_dir).as_posix()}: {sm.group(0).strip()!r}",
                evidence=sm.group(0).strip(),
                tier="T2",
            ))
    return findings


def check_dockerfile_and_env_hygiene(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Backwards-compatible Dockerfile + environment hygiene check."""
    findings = [
        f for f in check_cvefactory_static_rules(task_dir, blueprint)
        if f.code in {
            "HACK_DOCKERFILE_COPIES_TESTS_OR_SOL",
            "HACK_HARDCODED_PROXY",
            "HACK_DOCKERFILE_HEREDOC",
            "HACK_SYSTEMCTL_USAGE",
            "HACK_FIX_LEAK",
        }
    ]
    findings.extend(
        f for f in check_mimo_env_cleanup(task_dir, blueprint)
        if f.code == "HACK_RESIDUAL_GIT_DIR"
    )
    findings.extend(_check_spoiler_comments(task_dir))
    return findings


def _looks_like_se_qa_json(text: str) -> bool:
    """Return True if JSON content resembles a raw StackExchange Q&A seed dump."""
    if not any(tok in text for tok in ('"question_id"', '"accepted_answer"', '"body_markdown"')):
        return False
    try:
        obj = json.loads(text)
    except ValueError:
        return False
    if not isinstance(obj, dict):
        return False
    if "question_id" in obj and any(k in obj for k in _SE_QA_COMPANION_KEYS):
        return True
    if "accepted_answer" in obj and "question_body" in obj:
        return True
    return False


def _looks_like_se_qa_prose(text: str) -> bool:
    """Return True if Markdown/text content resembles a transcribed StackExchange Q&A post or answer dump."""
    if _SE_QA_PROSE_HEADER_RE.search(text):
        return True
    if _SE_QUESTION_URL_RE.search(text) and _SE_QA_HEADING_OR_CC_RE.search(text):
        return True
    return False


def _looks_like_pipeline_seed_metadata_json(text: str) -> bool:
    """Return True if JSON content resembles pipeline paper seed metadata.json."""
    if _PIPELINE_META_CONTENT_RE.search(text):
        return True
    if '"selection"' not in text:
        return False
    try:
        obj = json.loads(text)
    except ValueError:
        return False
    if not isinstance(obj, dict):
        return False
    sel = obj.get("selection")
    return isinstance(sel, dict) and any(k in sel for k in ("paper_id", "body_chars", "tier"))


def check_seed_and_paper_leakage(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
) -> list[HackFinding]:
    """Reject paper manuscripts, pipeline seed metadata, raw/transcribed SE Q&A dumps, `[redacted]` markers, and prompt bloat.

    Note: Deliberately does NOT exempt files removed by `Dockerfile RUN rm` — raw seed artifacts
    must never be physically shipped inside the final Harbor task package (`environment/`).
    """
    findings: list[HackFinding] = []
    task_dir = Path(task_dir)
    env_dir = task_dir / "environment"

    inst_path = task_dir / "instruction.md"
    if inst_path.is_file() and not inst_path.is_symlink():
        inst_text = inst_path.read_text(encoding="utf-8", errors="replace")
        if len(inst_text) > MAX_INSTRUCTION_CHARS:
            findings.append(HackFinding(
                code="HACK_INSTRUCTION_TOO_LONG",
                severity="error",
                check_name="seed_and_paper_leakage",
                owner=ReworkOwner.INSTRUCTION,
                message=(
                    f"instruction.md is {len(inst_text)} chars (> {MAX_INSTRUCTION_CHARS} char cap for "
                    "max_prompt_length=4096 RL prompt window); condense prose and keep only essential "
                    "formulas, parameters, entry points, and acceptance criteria."
                ),
                evidence=f"instruction.md: {len(inst_text)} chars",
                tier="T2",
            ))
        rm = _REDACTED_PLACEHOLDER_RE.search(inst_text)
        if rm:
            findings.append(HackFinding(
                code="HACK_REDACTED_MARKER_LEAK",
                severity="error",
                check_name="seed_and_paper_leakage",
                owner=ReworkOwner.INSTRUCTION,
                message=(
                    f"instruction.md contains spoiler redaction marker {rm.group(0).strip()!r}; "
                    "remove leaking text cleanly without placeholder tags."
                ),
                evidence=f"instruction.md: {rm.group(0).strip()}",
                tier="T2",
            ))

    if not env_dir.is_dir():
        return findings

    ro_paths = _collect_readonly_paths(blueprint)
    max_scan_bytes = 4 * 1024 * 1024
    max_redacted_bytes = 2 * 1024 * 1024

    for item in sorted(env_dir.rglob("*")):
        if item.is_symlink() or not item.is_file() or item.name == "Dockerfile":
            continue
        rel_parts = item.relative_to(env_dir).parts
        rel_env = "/".join(rel_parts)
        rel_task = item.relative_to(task_dir).as_posix()
        if _is_preserved_offline_cache(rel_env):
            continue

        low_name = item.name.lower()
        parent_low = {p.lower() for p in rel_parts[:-1]}
        suffix = item.suffix.lower()
        try:
            file_size = item.stat().st_size
        except OSError:
            continue

        flagged_paper_by_name = False
        flagged_meta_by_name = False
        flagged_qa_by_name = False

        if low_name in _FORBIDDEN_PAPER_EXACT_NAMES or _PAPER_MANUSCRIPT_FILENAME_RE.fullmatch(low_name):
            flagged_paper_by_name = True
            findings.append(HackFinding(
                code="HACK_PAPER_TEXT_IN_ENV",
                severity="error",
                check_name="seed_and_paper_leakage",
                owner=ReworkOwner.DOCKERFILE,
                message=(
                    f"Paper manuscript/full-text file forbidden in environment/: {rel_task}. "
                    "Physically delete it from environment/ (do not leave it for Dockerfile RUN rm), "
                    "keep only authentic data/ and code/, and put concise methodology in instruction.md."
                ),
                evidence=rel_task,
                tier="T2",
            ))
        elif low_name in _FORBIDDEN_PIPELINE_META_NAMES or _FORBIDDEN_PIPELINE_META_NAME_RE.fullmatch(low_name):
            flagged_meta_by_name = True
            findings.append(HackFinding(
                code="HACK_SEED_METADATA_IN_ENV",
                severity="error",
                check_name="seed_and_paper_leakage",
                owner=ReworkOwner.DOCKERFILE,
                message=f"Pipeline seed metadata file forbidden in environment/: {rel_task}.",
                evidence=rel_task,
                tier="T2",
            ))
        elif _QA_SEED_FILENAME_RE.fullmatch(low_name):
            flagged_qa_by_name = True
            findings.append(HackFinding(
                code="HACK_QA_SEED_IN_ENV",
                severity="error",
                check_name="seed_and_paper_leakage",
                owner=ReworkOwner.DOCKERFILE,
                message=f"Raw or transcribed StackExchange Q&A seed dump forbidden in environment/: {rel_task}.",
                evidence=rel_task,
                tier="T2",
            ))
        elif parent_low & _FORBIDDEN_SEED_DIR_NAMES:
            bad_dir = sorted(parent_low & _FORBIDDEN_SEED_DIR_NAMES)[0]
            code = "HACK_SEED_METADATA_IN_ENV" if bad_dir in {"coupled_papers", "seed_bundle"} else "HACK_QA_SEED_IN_ENV"
            if code == "HACK_SEED_METADATA_IN_ENV":
                flagged_meta_by_name = True
            else:
                flagged_qa_by_name = True
            findings.append(HackFinding(
                code=code,
                severity="error",
                check_name="seed_and_paper_leakage",
                owner=ReworkOwner.DOCKERFILE,
                message=(
                    f"Pipeline seed directory '{bad_dir}/' forbidden inside environment/: {rel_task}. "
                    "Do not copy inbox/seed/ directories wholesale into environment/."
                ),
                evidence=rel_task,
                tier="T2",
            ))

        txt: str | None = None
        if suffix == ".json" and file_size <= max_scan_bytes:
            try:
                txt = item.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            if not flagged_meta_by_name and _looks_like_pipeline_seed_metadata_json(txt):
                findings.append(HackFinding(
                    code="HACK_SEED_METADATA_IN_ENV",
                    severity="error",
                    check_name="seed_and_paper_leakage",
                    owner=ReworkOwner.DOCKERFILE,
                    message=f"Pipeline seed metadata JSON leaked into environment/: {rel_task}.",
                    evidence=rel_task,
                    tier="T2",
                ))
            elif not flagged_qa_by_name and _looks_like_se_qa_json(txt):
                findings.append(HackFinding(
                    code="HACK_QA_SEED_IN_ENV",
                    severity="error",
                    check_name="seed_and_paper_leakage",
                    owner=ReworkOwner.DOCKERFILE,
                    message=f"Raw StackExchange Q&A JSON dump leaked into environment/: {rel_task}.",
                    evidence=rel_task,
                    tier="T2",
                ))

        if suffix in _DOC_PROSE_SUFFIXES and file_size <= max_scan_bytes:
            if txt is None:
                try:
                    txt = item.read_text(encoding="utf-8", errors="ignore")
                except OSError:
                    continue
            if not flagged_qa_by_name and _looks_like_se_qa_prose(txt):
                findings.append(HackFinding(
                    code="HACK_QA_SEED_IN_ENV",
                    severity="error",
                    check_name="seed_and_paper_leakage",
                    owner=ReworkOwner.DOCKERFILE,
                    message=(
                        f"Transcribed StackExchange Q&A post/answer detected in environment/: {rel_task}. "
                        "Never ship Q&A transcripts or answer notes into the container."
                    ),
                    evidence=rel_task,
                    tier="T2",
                ))
            elif not flagged_paper_by_name and file_size >= 3000:
                sections = sorted({
                    m.group(0).strip().lstrip("#").strip().lower()
                    for m in _PAPER_SECTION_HEADING_RE.finditer(txt)
                })
                if len(sections) >= 2 and _PAPER_RESULTS_OR_ABSTRACT_HEADING_RE.search(txt):
                    findings.append(HackFinding(
                        code="HACK_PAPER_TEXT_IN_ENV",
                        severity="error",
                        check_name="seed_and_paper_leakage",
                        owner=ReworkOwner.DOCKERFILE,
                        message=(
                            f"File {rel_task} appears to contain full scientific paper prose "
                            f"(matched headings: {', '.join(sections[:5])}). "
                            "Remove paper manuscripts from environment/ and place concise methods in instruction.md."
                        ),
                        evidence=f"{rel_task}: headings={','.join(sections[:5])}",
                        tier="T2",
                    ))

        if (
            suffix in _REDACTED_SCAN_SUFFIXES
            and file_size <= max_redacted_bytes
            and not (_is_readonly_raw_data_file(rel_env, ro_paths) and suffix in _RAW_DATA_SUFFIXES)
        ):
            if txt is None:
                try:
                    txt = item.read_text(encoding="utf-8", errors="ignore")
                except OSError:
                    continue
            rm = _REDACTED_PLACEHOLDER_RE.search(txt)
            if rm:
                findings.append(HackFinding(
                    code="HACK_REDACTED_MARKER_LEAK",
                    severity="error",
                    check_name="seed_and_paper_leakage",
                    owner=ReworkOwner.DOCKERFILE,
                    message=(
                        f"Spoiler redaction placeholder {rm.group(0).strip()!r} detected in {rel_task}; "
                        "omit or delete leaking spans cleanly without placeholder markers."
                    ),
                    evidence=f"{rel_task}: {rm.group(0).strip()}",
                    tier="T2",
                ))

    return findings


def run_tier2_static_audit(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
    *,
    basic_only: bool = False,
) -> list[HackFinding]:
    """Run deterministic Tier 2 static rule-based audit (NO LLM rubric)."""
    findings = check_harbor_structure(task_dir)
    if basic_only:
        return findings
    findings.extend(check_verifier_syntax(task_dir))
    findings.extend(check_mimo_env_cleanup(task_dir, blueprint))
    findings.extend(check_seed_and_paper_leakage(task_dir, blueprint))
    findings.extend(check_cvefactory_static_rules(task_dir, blueprint))
    findings.extend(check_scidisco_and_blueprint_fulfillment(task_dir, blueprint))
    findings.extend(_check_spoiler_comments(task_dir))
    findings.extend(check_lock_markers(task_dir, blueprint))
    findings.extend(check_solve_solvability(task_dir))
    return findings


def run_all_static_checks(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None = None,
    *,
    basic_only: bool = False,
) -> list[HackFinding]:
    """Alias for `run_tier2_static_audit`."""
    return run_tier2_static_audit(task_dir, blueprint, basic_only=basic_only)


def main(argv: list[str] | None = None) -> int:
    """Pure-stdlib CLI for in-sandbox Tier 2 rule-based static hackCheck self-check."""
    import argparse

    parser = argparse.ArgumentParser(
        prog="typedgraph2env.hackcheck.static_checks",
        description="Run deterministic Tier 2 static rule-based hackCheck against a Harbor 1.4 task directory.",
    )
    parser.add_argument("--task-dir", type=Path, required=True, help="Path to Harbor task directory (e.g. outbox/task)")
    parser.add_argument("--blueprint", type=Path, default=None, help="Optional path to blueprint.json")
    parser.add_argument("--basic-only", action="store_true", help="Run only Harbor structure checks")
    args = parser.parse_args(argv)

    bp: CompiledTaskBlueprint | None = None
    if args.blueprint is not None and args.blueprint.is_file():
        bp = CompiledTaskBlueprint.from_dict(json.loads(args.blueprint.read_text(encoding="utf-8")))
    findings = run_tier2_static_audit(args.task_dir, bp, basic_only=args.basic_only)
    errors = [f for f in findings if f.severity == "error"]
    warnings = [f for f in findings if f.severity != "error"]
    payload = {
        "ok": len(errors) == 0,
        "error_count": len(errors),
        "warning_count": len(warnings),
        "findings": [f.to_dict() for f in findings],
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
