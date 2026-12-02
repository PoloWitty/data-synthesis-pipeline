"""Static Harbor package checks; never execute files from a candidate."""

import asyncio
import json
import re
import sys

from .artifacts import ArtifactError

# Keep this set explicit: diagnostics must not widen what release accepts.
RULES = (
    "invalid-task-config",
    "unknown-config-field",
    "invalid-task-files",
    "agent-image-test-leak",
)
MAX_DIAGNOSTICS = 8
MAX_DIAGNOSTIC_CHARS = 800

_FIELD = re.compile(
    r"[A-Za-z_][A-Za-z0-9_-]{0,63}"
    r"(?:\[\d{1,4}\])?"
    r"(?:\.[A-Za-z_][A-Za-z0-9_-]{0,63}(?:\[\d{1,4}\])?)*\Z"
)
_ERROR_TYPE = re.compile(r"[a-z_]{1,32}\Z")
_INVALID_CONFIG = re.compile(
    r"(?P<field>[^:\n]{1,256}): Invalid configuration \((?P<type>[a-z_]{1,32})\);"
)
_UNKNOWN_FIELD = re.compile(r"Unknown field '(?P<field>[^'\n]{1,256})'")


def _safe_field(message):
    """Extract only a structural field path and validator error type."""
    if not isinstance(message, str):
        return None, None
    match = _INVALID_CONFIG.match(message)
    if match:
        field, error = match.group("field"), match.group("type")
        return (
            field if _FIELD.fullmatch(field) else None,
            error if _ERROR_TYPE.fullmatch(error) else None,
        )
    match = _UNKNOWN_FIELD.match(message)
    if match:
        field = match.group("field")
        return field if _FIELD.fullmatch(field) else None, None
    return None, None


def _diagnostics(issues):
    """Format safe, field-level diagnostics for selected lint rule failures.

    Findings arrive from a subprocess that parsed untrusted candidate files.
    Harbor has only error findings, and this gate enables only ``RULES``. Relay
    only that fixed rule name plus a structural field path and validator error
    type. Never relay messages, paths, raw values, tracebacks, or other
    candidate content.
    """
    if not isinstance(issues, list):
        return ""
    items = []
    for issue in issues:
        if not isinstance(issue, dict):
            continue
        rule = issue.get("rule")
        if rule not in RULES:
            continue
        field, error = _safe_field(issue.get("message"))
        text = rule
        if field:
            text += f" {field}"
        if error:
            text += f" ({error})"
        if text not in items:
            items.append(text)
        if len(items) >= MAX_DIAGNOSTICS:
            break
    return "; ".join(items)


async def harbor_lint(candidate):
    # Execute lint only, not agent-provided Dockerfiles/tests on the controller.
    command = [
        sys.executable, "-c", "from harbor.cli.main import app; app()", "lint",
        "--json", "--select", RULES[0],
    ]
    for rule in RULES[1:]:
        command += ["--extend-select", rule]
    command.append(str(candidate.resolve()))
    proc = await asyncio.create_subprocess_exec(
        *command,
        cwd=candidate.parent,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(60):
            raw, _ = await proc.communicate()
    except (TimeoutError, asyncio.CancelledError):
        if proc.returncode is None:
            proc.kill()
        await proc.communicate()
        raise
    if proc.returncode:
        try:
            issues = json.loads(raw)
        except ValueError:
            issues = []
        if isinstance(issues, list) and issues:
            diagnostics = _diagnostics(issues)
            text = "Harbor lint rejected the candidate: " + (diagnostics or "invalid task")
            if len(text) > MAX_DIAGNOSTIC_CHARS:
                text = text[:MAX_DIAGNOSTIC_CHARS].rsplit(";", 1)[0] + "; ..."
            raise ArtifactError(text)
        raise RuntimeError(f"Harbor lint invocation failed ({proc.returncode})")
