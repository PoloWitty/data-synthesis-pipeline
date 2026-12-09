"""Post-audit difficulty calibration with real, blind E2B Harbor rollouts.

The calibration is deliberately separate from the authoring and audit VMs:

* one E2B template is built from the exact cleaned task package;
* one Harbor job runs the packaged task five times, five trials concurrently,
  with a fresh Claude Code session per trial and no retries;
* rewards are read from the shared strict reward file contract
  (``verifier/reward.txt``), cross-checked
  against Harbor's authenticated ``reward_valid`` result.  A verifier's stdout,
  a bare ``PASS`` line, or a lenient ``reward=...`` prefix is never a fallback;
* all five rewards must be valid and their mean must be in [0.3, 0.8] inclusive.

Dockerfile COPY/ADD resolution is delegated to the shared
``pipeline_runner.packaging.build_templates.read_template`` gate.  The rollout
builder only adds ordered RUN/ENV/WORKDIR/USER replay on top of that exact
``environment/`` closure; it never falls back to the task root or a basename and
never silently replaces missing inputs with empty directories.  Every RUN step
is preserved (account creation is made idempotent, and pip installs use the
system interpreter); apt/dependency steps are not dropped.

A task/package/verifier defect is a calibration ``fail`` and produces compact,
actionable findings for construction/verification.  An E2B, Harbor, network,
or model-gateway problem raises :class:`InfrastructureFailure` instead of
inventing a task verdict.

Only benign science task packages from the X5 capabilities are accepted.  The
agent environment must be network-isolated and the task must not contain a
packaged solution.

The returned report (and ``compact_feedback``) is bound to
``release_digest(candidate)``.  Its stable fields are: ``schema_version``,
``kind``, ``verdict`` (``pass``/``fail``), ``reason``,
``failure_kind`` (``task`` or null; infrastructure raises), ``package_sha256``,
``model``, ``samples``, ``band``, ``reward_spec``,
``valid_rewards``, ``all_valid``, ``rewards``, ``mean_reward``/``reward`` (only
when all five are valid), ``partial_mean_reward``, ``max_reward``,
``in_band``, ``findings``
(``id``/``issue``/``evidence``/``action``), ``trials``
(per-trial validity, timeout, phase, exception type, reward source), ``template``,
``job``, ``diagnostics`` and a short ``feedback`` string.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import posixpath
import re
import shlex
import signal
import sys
import tempfile
import time
import tomllib
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path, PurePosixPath
from typing import Any
from uuid import uuid4

from ..packaging.artifacts import ArtifactError, release_digest, tree_files
from ..packaging.build_templates import Copy, Template, materialize, read_template
from ..runtime import AGENT_CPUS, AGENT_MEMORY_MB, AGENT_STORAGE_MB
from ..runtime.checkpoints import atomic_json
from ..runtime.failures import InfrastructureFailure
from .egress import ModelEndpoint
from .model_pricing import managed_settings

SAMPLES = 5
BAND_MIN = 0.3
BAND_MAX = 0.8
# Gate on the decimal value represented by each authenticated float, so a mean
# just outside an endpoint still fails instead of being rescued by display rounding.
BAND_MIN_EXACT = Fraction(str(BAND_MIN))
BAND_MAX_EXACT = Fraction(str(BAND_MAX))
REPORT_SCHEMA = 1
MAX_HARBOR_JSON = 4 * 1024 * 1024
MAX_REWARD_BYTES = 4096
MAX_BUILD_LOG = 256 * 1024
MAX_LOG_LINES = 400
REPORT_FILE = "report.json"
INFRASTRUCTURE_FILE = "infrastructure.json"
TEMPLATE_FILE = "template.json"
POOL_ENV = "X5_E2B_POOL"

ALLOWED_TOP_LEVEL = frozenset({"task.toml", "instruction.md", "environment", "tests"})
REQUIRED_FILES = (
    "task.toml",
    "instruction.md",
    "environment/Dockerfile",
    "tests/test.sh",
)
PLACEHOLDER = re.compile(r"\$\{([A-Z][A-Z0-9_]*)\}")
STRICT_NUMBER = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")

# Harbor exception types that describe the task, its agent budget, or its
# verifier contract.  These are task failures, not infrastructure failures.
TASK_EXCEPTIONS = frozenset({
    "NonZeroAgentExitCodeError",
    "AgentTimeoutError",
    "ContextWindowExceededError",
    "OutputTokenExceededError",
    "ContextLengthExceededError",
    "OutputLengthExceededError",
    "AgentSafetyRefusalError",
    "ContentPolicyViolationError",
    "VerifierTimeoutError",
    "RewardFileNotFoundError",
    "RewardFileEmptyError",
    "VerifierOutputParseError",
})
VERIFIER_EXCEPTIONS = frozenset({
    "VerifierTimeoutError",
    "RewardFileNotFoundError",
    "RewardFileEmptyError",
    "VerifierOutputParseError",
})
AGENT_EXCEPTIONS = frozenset({
    "NonZeroAgentExitCodeError",
    "AgentTimeoutError",
    "ContextWindowExceededError",
    "OutputTokenExceededError",
    "ContextLengthExceededError",
    "OutputLengthExceededError",
    "AgentSafetyRefusalError",
    "ContentPolicyViolationError",
})
# Harbor error-policy types (plus provider failures recorded by Harbor) that
# mean the environment or model path is broken.  They must not be reported as
# a task verdict.
INFRASTRUCTURE_EXCEPTIONS = frozenset({
    "EnvironmentStartTimeoutError",
    "SandboxBuildFailedError",
    "AgentSetupTimeoutError",
    "HealthcheckError",
    "SandboxLikelyOutOfMemoryError",
    "MemoryLimitExceededError",
    "SSHAccessError",
    "GKEExecStreamClosedError",
    "GKEPodNotFoundError",
    "RuntimeRequestError",
    "AddTestsDirError",
    "DownloadVerifierDirError",
    "ApiError",
    "ApiRateLimitError",
    "ApiInternalServerError",
    "ApiOverloadedError",
    "ApiConnectionClosedError",
    "ApiResponseStalledError",
    "UnknownApiError",
    "NetworkConnectionError",
    "ApiConnectionError",
    "ApiUsageLimitError",
    "RateLimitError",
    "InternalServerError",
    "ServiceUnavailableError",
    "APIConnectionError",
    "APIError",
    "Timeout",
    "AgentAuthenticationError",
    "ModelNotFoundError",
    "ApiProviderResourceNotFoundError",
    "AuthenticationError",
    "PermissionDeniedError",
    "NotFoundError",
    "ServiceOperationsUnsupportedError",
    "VercelScopeError",
    "DspyImportError",
    "MissingExtraError",
    "RegradeError",
    "CancelledError",
    "UnsupportedModelParametersError",
    "BadRequestError",
    "UnprocessableEntityError",
    "UnsupportedParamsError",
    "APIResponseValidationError",
    "BudgetExceededError",
    "FileUploadException",
})
# These can be raised from either side; when verifier timing exists, treat
# them as a verifier/task contract problem rather than a gateway outage.
AMBIGUOUS_VERIFIER_EXCEPTIONS = frozenset({
    "BadRequestError",
    "UnprocessableEntityError",
    "UnsupportedParamsError",
    "APIResponseValidationError",
    "BudgetExceededError",
})
NON_RETRYABLE_INFRASTRUCTURE = frozenset({
    "AgentAuthenticationError",
    "ModelNotFoundError",
    "ApiProviderResourceNotFoundError",
    "AuthenticationError",
    "PermissionDeniedError",
    "NotFoundError",
    "ServiceOperationsUnsupportedError",
    "VercelScopeError",
    "DspyImportError",
    "MissingExtraError",
    "RegradeError",
    "CancelledError",
    "UnsupportedModelParametersError",
})
E2B_INFRASTRUCTURE_EXCEPTIONS = frozenset({
    "EnvironmentStartTimeoutError",
    "SandboxBuildFailedError",
    "AgentSetupTimeoutError",
    "HealthcheckError",
    "SandboxLikelyOutOfMemoryError",
    "MemoryLimitExceededError",
    "SSHAccessError",
    "RuntimeRequestError",
    "AddTestsDirError",
    "DownloadVerifierDirError",
    "TimeoutException",
    "SandboxException",
    "SandboxNotFoundException",
    "SandboxNotRunningException",
    "SandboxUnreachableException",
    "RateLimitException",
    "ServiceBusyException",
    "GuestUnresponsiveException",
    "NotEnoughSpaceException",
    "FileUploadException",
})
MODEL_INFRASTRUCTURE_EXCEPTIONS = frozenset({
    "ApiError",
    "ApiRateLimitError",
    "ApiInternalServerError",
    "ApiOverloadedError",
    "ApiConnectionClosedError",
    "ApiResponseStalledError",
    "UnknownApiError",
    "NetworkConnectionError",
    "ApiConnectionError",
    "ApiUsageLimitError",
    "RateLimitError",
    "InternalServerError",
    "ServiceUnavailableError",
    "APIConnectionError",
    "APIError",
    "Timeout",
    "AgentAuthenticationError",
    "ModelNotFoundError",
    "ApiProviderResourceNotFoundError",
    "AuthenticationError",
    "PermissionDeniedError",
    "NotFoundError",
})

TemplateBuilder = Callable[[dict, Path, str, str], Awaitable[dict]]
HarborRunner = Callable[[list[str], Path, Mapping[str, str], float], Awaitable[int]]

# Prepare each trial sandbox before Harbor starts Claude Code, including when
# Harbor uses a prebuilt template. The pool comes from the child environment.
HARBOR_PRELUDE = """\
import os
from contextlib import suppress
from e2b import AsyncSandbox as _AsyncSandbox
_original_create = _AsyncSandbox.create
async def _create_trial_sandbox(cls, *args, **kwargs):
    headers = dict(kwargs.pop("api_headers", {}) or {})
    headers.setdefault("X-E2B-Pool", os.environ["X5_E2B_POOL"])
    sandbox = await _original_create(*args, api_headers=headers, **kwargs)
    if _pricing_command is not None:
        try:
            await sandbox.commands.run(
                _pricing_command, user="root", cwd="/", timeout=30,
                shell=["/bin/sh", "-c"],
            )
        except BaseException:
            with suppress(Exception):
                await sandbox.kill()
            raise
    return sandbox
_AsyncSandbox.create = classmethod(_create_trial_sandbox)
from harbor.cli.main import app; app()
"""

# Merge the selected rate with any other managed settings in the base image.
INSTALL_PRICING = """\
import json
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile

path = Path("/etc/claude-code/managed-settings.json")
path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
try:
    settings = json.loads(path.read_text(encoding="utf-8"))
except FileNotFoundError:
    settings = {}
overrides = settings.setdefault("modelPricing", {}).setdefault("overrides", {})
overrides.update(json.loads(sys.argv[1])["modelPricing"]["overrides"])
with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as tmp:
    json.dump(settings, tmp)
staged = Path(tmp.name)
try:
    staged.chmod(0o644)
    staged.replace(path)
finally:
    staged.unlink(missing_ok=True)
"""


class _TaskFailure(Exception):
    """A package-level defect that must become a calibration fail report."""

    def __init__(self, reason: str, findings: list[dict], *, template: dict | None = None):
        super().__init__(reason)
        self.reason = reason
        self.findings = findings
        self.template = template


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _number(value: Any) -> bool:
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value))


def _fmt(value: Any) -> str:
    if not _number(value):
        return "-"
    return f"{float(value):.6g}"


def _finding(fid: str, issue: str, evidence: str, action: str) -> dict:
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", fid):
        raise ValueError("Invalid finding id")
    return {"id": fid, "issue": issue, "evidence": evidence, "action": action}


def _reward_evidence(rows: list[dict]) -> str:
    parts = []
    for index, row in enumerate(rows, start=1):
        reward = _fmt(row.get("reward"))
        suffix = f",{row['exception_type']}" if row.get("exception_type") else ""
        parts.append(f"#{index}={reward}{suffix}")
    return "; ".join(parts)


def _load_harbor_json(path: Path) -> dict:
    """Read a bounded Harbor-generated JSON object without agent-controlled parsing."""
    try:
        if path.is_symlink() or not path.is_file():
            raise ValueError("not a regular file")
        if path.stat().st_size > MAX_HARBOR_JSON:
            raise ValueError("result too large")
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError) as exc:
        raise InfrastructureFailure(
            "rollout.parse", component="harbor", cause_type="HarborResultInvalid",
            retryable=True,
        ) from exc
    if not isinstance(value, dict):
        raise InfrastructureFailure(
            "rollout.parse", component="harbor", cause_type="HarborResultInvalid",
            retryable=True,
        )
    return value


def _expand(value: str, variables: Mapping[str, str]) -> str:
    return re.sub(
        r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)",
        lambda match: variables.get(match.group(1) or match.group(2), match.group(0)),
        value,
    )


def _ordered_lines(text: str):
    """Yield (start line, logical instruction), preserving Dockerfile order."""
    buffer, start, number = "", None, 0
    for number, raw in enumerate(text.splitlines(), 1):
        if start is None:
            start = number
        line = raw.rstrip()
        if line.endswith("\\"):
            buffer += line[:-1] + " "
            continue
        buffer += line
        if buffer.strip():
            yield start, buffer.strip()
        buffer, start = "", None
    if buffer.strip():
        yield start or number or 1, buffer.strip()


def _env_pairs(value: str) -> dict[str, str]:
    try:
        tokens = shlex.split(value)
    except ValueError:
        return {}
    if not tokens:
        return {}
    if all("=" in token for token in tokens):
        pairs = {}
        for token in tokens:
            key, _, item = token.partition("=")
            if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                pairs[key] = item
        return pairs
    key, item = tokens[0], " ".join(tokens[1:])
    return {key: item} if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) else {}


def _workdir(value: str, current: str) -> str:
    tokens = shlex.split(value)
    if not tokens:
        raise ValueError("empty WORKDIR")
    item = tokens[0]
    if not item.startswith("/"):
        item = posixpath.join(current, item)
    item = posixpath.normpath(item)
    if not item.startswith("/") or item == "/" or ".." in PurePosixPath(item).parts:
        raise ValueError("unsafe WORKDIR")
    return item


_LOG_SECRET = re.compile(
    r"\b(?:ANTHROPIC_(?:API_KEY|AUTH_TOKEN)|OPENAI_API_KEY|E2B_API_KEY|"
    r"AWS_(?:ACCESS_KEY_ID|SECRET_ACCESS_KEY)|GOOGLE_APPLICATION_CREDENTIALS|"
    r"CLAUDE_CODE_OAUTH_TOKEN|HARBOR_(?:API_KEY|TOKEN))\b|sk-[A-Za-z0-9_-]{12,}"
)


def _split_shell_segments(command: str) -> list[tuple[str, str]]:
    """Split a shell line at unquoted top-level command operators while preserving delimiters."""
    parts = []
    start = index = depth = 0
    quote = None
    backtick = False
    length = len(command)
    while index < length:
        ch = command[index]
        if quote == "'":
            if ch == "'":
                quote = None
            index += 1
            continue
        if quote == '"':
            if ch == "\\" and index + 1 < length:
                index += 2
                continue
            if ch == '"':
                quote = None
            index += 1
            continue
        if ch == "\\" and index + 1 < length:
            index += 2
            continue
        if ch == "`":
            backtick = not backtick
            index += 1
            continue
        if backtick:
            index += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            index += 1
            continue
        if ch in "({":
            depth += 1
            index += 1
            continue
        if ch in ")}" and depth > 0:
            depth -= 1
            index += 1
            continue
        if depth == 0:
            if command.startswith(("&&", "||"), index):
                parts.append((command[start:index], command[index:index + 2]))
                index += 2
                start = index
                continue
            if ch in (";", "\n") or (ch == "&" and (index == 0 or command[index - 1] not in (">", "<"))):
                parts.append((command[start:index], ch))
                index += 1
                start = index
                continue
        index += 1
    parts.append((command[start:], ""))
    return parts


def _guard_single_account(segment: str) -> str | None:
    stripped = segment.strip()
    if not stripped:
        return None
    for pattern, probe in (
        (r"^(sudo\s+)?(useradd|adduser)\b(.*)$", "id -u agent >/dev/null 2>&1"),
        (r"^(sudo\s+)?(groupadd|addgroup)\b(.*)$", "getent group agent >/dev/null 2>&1"),
    ):
        match = re.match(pattern, stripped)
        if not match:
            continue
        try:
            rest = shlex.split(match.group(3)) if match.group(3).strip() else []
        except ValueError:
            rest = match.group(3).split()
        target = next((part for part in reversed(rest) if not part.startswith("-")), "")
        if target == "agent":
            return f"{probe} || {stripped}"
    return None


def _guarded_account_command(command: str) -> str:
    """Keep account creation but make it idempotent on the prepared base image."""
    parts = _split_shell_segments(command)
    if len(parts) == 1 and not parts[0][1]:
        guarded = _guard_single_account(command)
        return guarded if guarded is not None else command
    rebuilt = []
    prev_op = ""
    prev_seg = ""
    for segment, op in parts:
        already_guarded = (
            prev_op == "||" and ("id -u agent" in prev_seg or "getent group agent" in prev_seg)
        )
        guarded = None if already_guarded else _guard_single_account(segment)
        if guarded is not None:
            lead = segment[: len(segment) - len(segment.lstrip())]
            trail = segment[len(segment.rstrip()) :]
            rebuilt.append(f"{lead}({guarded}){trail}{op}")
        else:
            rebuilt.append(f"{segment}{op}")
        prev_op, prev_seg = op, segment
    return "".join(rebuilt)


def _build_error_detail(lines: list[str], exc: Exception) -> str:
    picked = []
    for raw in reversed(lines[-40:]):
        clean = " ".join(raw.split())
        if not clean or _LOG_SECRET.search(clean):
            continue
        lower = clean.lower()
        if "[error]" in lower or "[stderr]" in lower or "exit status" in lower:
            picked.append(clean)
        if len(picked) >= 2:
            break
    snippet = " | ".join(reversed(picked)) if picked else " ".join(str(exc).split())
    if _LOG_SECRET.search(snippet):
        snippet = "build failed (redacted)"
    return f"build error type={type(exc).__name__}; detail={snippet[:240]}; see calibration/template.log"


def _rewrite_run(command: str) -> str:
    """Apply only the rewrites needed by the prepared base image.

    RUN steps stay in order and are never dropped.  In particular apt/dependency
    installation is preserved; a failure is a task-package build failure rather
    than a silently missing dependency.
    """
    command = command.strip()
    if not command:
        return command
    command = _guarded_account_command(command)
    if "python3 -m pip install --break-system-packages" not in command:
        command = re.sub(
            r"(?<![\w./-])(?:pip3?|python3? -m pip)\s+install\b",
            "python3 -m pip install --break-system-packages",
            command,
        )
    return command


def _copy_owner(instruction: str) -> str | None:
    try:
        parts = shlex.split(instruction)
    except ValueError:
        return None
    for part in parts[1:]:
        if part.startswith("--chown="):
            return part.split("=", 1)[1]
        if not part.startswith("--"):
            break
    return None


def _same_reward(left: Any, right: Any) -> bool:
    return (_number(left) and _number(right)
            and abs(float(left) - float(right)) <= 1e-9)


def _strict_reward(trial_dir: Path) -> tuple[float | None, str | None, str | None]:
    """Return (value, source, error) from the shared strict reward contract."""
    reward_txt = trial_dir / "verifier" / "reward.txt"
    if reward_txt.exists() or reward_txt.is_symlink():
        try:
            if reward_txt.is_symlink() or not reward_txt.is_file():
                return None, None, "reward_file_not_regular"
            if reward_txt.stat().st_size > MAX_REWARD_BYTES:
                return None, None, "reward_file_too_large"
            raw = reward_txt.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeDecodeError):
            return None, None, "reward_file_unreadable"
        if not raw or not STRICT_NUMBER.fullmatch(raw):
            return None, None, "reward_txt_not_single_finite_number"
        value = float(raw)
        if not math.isfinite(value):
            return None, None, "reward_txt_not_finite"
        return value, "reward.txt", None
    return None, None, "reward_file_missing"


def inspect_task(candidate: Path, *,
                 allow_agent_network: bool = False) -> tuple[dict, Template]:
    """Validate the audited package and return its config and shared template gate."""
    candidate = Path(candidate)
    if candidate.is_symlink() or not candidate.is_dir():
        raise ValueError("Candidate must be a regular task directory")
    entries = {path.name for path in candidate.iterdir()}
    if not entries <= ALLOWED_TOP_LEVEL:
        unexpected = sorted(entries - ALLOWED_TOP_LEVEL)
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "The release package contains material outside the audited task tree",
                "unexpected entries: " + ", ".join(unexpected),
                "Calibrate only the cleaned release package; remove drafts, solutions, logs and private material.",
            )],
        )
    try:
        list(tree_files(candidate))
    except ArtifactError as exc:
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "The task package contains an unsafe or invalid file tree",
                str(exc),
                "Remove symlinks/special files and keep every release file a regular file.",
            )],
        ) from exc
    for name in REQUIRED_FILES:
        path = candidate / name
        if path.is_symlink() or not path.is_file() or not path.stat().st_size:
            raise _TaskFailure(
                "task_contract_error",
                [_finding(
                    "calibration-task-contract",
                    "The task package is missing a required release file",
                    f"missing or empty: {name}",
                    "Complete the Harbor package before calibration; do not synthesize missing runtime files.",
                )],
            )
    try:
        with (candidate / "task.toml").open("rb") as stream:
            config = tomllib.load(stream)
    except (OSError, ValueError) as exc:
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "task.toml is not valid TOML",
                "task.toml could not be parsed",
                "Repair task.toml and re-run the verifier/audit before calibration.",
            )],
        ) from exc
    if config.get("schema_version") != "1.4":
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "task.toml is not Harbor 0.26.0 schema 1.4",
                f"schema_version={config.get('schema_version')!r}",
                "Use the shared Harbor 0.26.0 task template.",
            )],
        )
    if config.get("steps") or config.get("solution"):
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "Calibration requires a single-stage task without a packaged solution",
                "task.toml declares steps or solution",
                "Remove steps/solution; the rollout must be solved blind from instruction.md and inputs.",
            )],
        )
    verifier = config.get("verifier") or {}
    agent = config.get("agent") or {}
    environment = config.get("environment") or {}
    metadata = config.get("metadata") or {}
    if not isinstance(verifier, dict) or verifier.get("environment_mode") != "separate":
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "The task does not use an isolated separate verifier",
                "verifier.environment_mode is not 'separate'",
                "Set [verifier].environment_mode = \"separate\" and re-audit the package.",
            )],
        )
    if not isinstance(agent, dict) or agent.get("user") != "agent":
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "The task does not explicitly run as the non-root 'agent' user",
                f"[agent].user={agent.get('user')!r}",
                "Set [agent].user = \"agent\" and create that account in environment/Dockerfile.",
            )],
        )
    difficulty = metadata.get("difficulty") if isinstance(metadata, dict) else None
    if difficulty not in {"medium", "hard"}:
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "Only medium and hard candidates are eligible for rollout calibration",
                f"difficulty={difficulty!r}",
                "Calibrate the selected candidate.",
            )],
        )
    if not isinstance(environment, dict):
        environment = {}
    network = environment.get("network_mode", "no-network")
    if network != "no-network" and not allow_agent_network:
        raise _TaskFailure(
            "task_scope_refused",
            [_finding(
                "calibration-task-scope",
                "The agent environment requests network access",
                f"[environment].network_mode={network!r}",
                "Use a no-network agent environment by default; an operator must explicitly approve network access for this benign task.",
            )],
        )
    verifier_bindings = verifier.get("env") or {}
    if not isinstance(verifier_bindings, dict):
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-task-contract",
                "Invalid verifier environment bindings",
                "[verifier.env] is not a table",
                "Use a table of ${VARIABLE} placeholders only.",
            )],
        )
    for key, value in verifier_bindings.items():
        if not isinstance(key, str) or not isinstance(value, str) or not PLACEHOLDER.fullmatch(value):
            raise _TaskFailure(
                "task_contract_error",
                [_finding(
                    "calibration-task-contract",
                    "Verifier environment bindings must be ${VARIABLE} placeholders",
                    f"[verifier.env].{key} is not a placeholder",
                    "Remove literal credentials from the package; bind host variables only.",
                )],
            )
    try:
        shared = read_template(candidate)
    except ArtifactError as exc:
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-template-material",
                "The shared Dockerfile build-context gate rejected the package",
                str(exc),
                "Repair environment/Dockerfile and its environment/ build context, then re-audit.",
            )],
        ) from exc
    if shared.findings:
        findings = list(shared.findings)
        if any("environment/" in str(item.get("issue", "")) for item in findings):
            findings.append(_finding(
                "calibration-copy-context",
                "Dockerfile COPY/ADD paths are resolved from the environment/ build context",
                "the Dockerfile names a source such as environment/data instead of data",
                "Write COPY data/... (relative to environment/), not COPY environment/data/...; "
                "do not add a task-root or basename fallback.",
            ))
        raise _TaskFailure("task_contract_error", findings)
    return config, shared


def plan_template(candidate: Path, config: dict, shared: Template | None = None) -> dict:
    """Replay the ordered Dockerfile dialect on the shared COPY closure."""
    candidate = Path(candidate)
    shared = shared or read_template(candidate)
    if shared.findings:
        findings = list(shared.findings)
        if any("environment/" in str(item.get("issue", "")) for item in findings):
            findings.append(_finding(
                "calibration-copy-context",
                "Dockerfile COPY/ADD paths are resolved from the environment/ build context",
                "the Dockerfile names a source such as environment/data instead of data",
                "Write COPY data/... (relative to environment/), not COPY environment/data/...; "
                "do not add a task-root or basename fallback.",
            ))
        raise _TaskFailure("task_contract_error", findings)
    dockerfile = candidate / "environment" / "Dockerfile"
    try:
        text = dockerfile.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-template-material",
                "environment/Dockerfile cannot be read",
                "Dockerfile is not readable UTF-8 text",
                "Deliver a readable single-stage environment/Dockerfile.",
            )],
        ) from exc
    copies_by_line: dict[int, list[Copy]] = {}
    for copy in shared.copies:
        copies_by_line.setdefault(copy.line, []).append(copy)
    environment = config.get("environment") or {}
    plan = {
        "steps": [],
        "env": {},
        "workdir": shared.workdir,
        "user": None,
    }
    for key, minimum in (("cpus", AGENT_CPUS), ("memory_mb", AGENT_MEMORY_MB), ("storage_mb", AGENT_STORAGE_MB)):
        requested = environment.get(key)
        plan[key] = max(minimum, int(requested)) if _number(requested) else minimum
    args: dict[str, str] = {}
    user = "root"
    workdir = "/"
    for line, instruction in _ordered_lines(text):
        kind, _, body = instruction.partition(" ")
        kind = kind.upper()
        body = body.strip()
        variables = {**plan["env"], **args}
        if kind == "ARG":
            name, separator, default = body.partition("=")
            name = name.strip()
            if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                args[name] = _expand(default.strip(), variables) if separator else ""
        elif kind == "ENV":
            values = {}
            for key, item in _env_pairs(body).items():
                values[key] = _expand(item, variables)
            plan["env"].update(values)
            if values:
                plan["steps"].append({"kind": "env", "line": line, "values": values})
        elif kind == "WORKDIR":
            try:
                workdir = _workdir(_expand(body, variables), workdir)
            except (ValueError, IndexError) as exc:
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "Dockerfile WORKDIR is not a safe absolute container path",
                        f"line {line}",
                        "Use an absolute path without '..' such as /app.",
                    )],
                ) from exc
            plan["steps"].append({"kind": "workdir", "line": line, "path": workdir})
        elif kind == "USER":
            user = _expand(body, variables).strip() or "root"
        elif kind == "RUN":
            command = _rewrite_run(_expand(body, variables))
            if command:
                plan["steps"].append({
                    "kind": "run", "line": line, "cmd": command,
                    "user": user, "workdir": workdir,
                })
        elif kind in {"COPY", "ADD"}:
            if kind == "ADD":
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "Dockerfile ADD is not supported by the ordered rollout replay",
                        f"line {line}",
                        "Use COPY for local files; bake any archive contents into environment/ before packaging.",
                    )],
                )
            copies = copies_by_line.get(line, [])
            if not copies:
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "Dockerfile COPY/ADD contributes no files to the environment context",
                        f"line {line}",
                        "Package at least one file under environment/ or create the directory in a RUN step.",
                    )],
                )
            try:
                parts = shlex.split(_expand(body, variables))
            except ValueError as exc:
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "Dockerfile COPY/ADD arguments cannot be parsed",
                        f"line {line}",
                        "Quote paths with spaces and keep a simple local COPY/ADD.",
                    )],
                ) from exc
            _, rest = ([part for part in parts if part.startswith("--")],
                       [part for part in parts if not part.startswith("--")])
            if len(rest) < 2:
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "Dockerfile COPY/ADD is missing a source or destination",
                        f"line {line}",
                        "Provide one or more local sources and an absolute destination.",
                    )],
                )
            raw_destination = rest[-1]
            shared_destination = copies[0].destination
            if len({copy.destination for copy in copies}) != 1:
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "Dockerfile COPY/ADD produced inconsistent destinations",
                        f"line {line}",
                        "Use one absolute destination per COPY/ADD instruction.",
                    )],
                )
            destination_is_dir = (
                raw_destination.endswith("/") or len(copies) > 1
                or any((candidate / "environment" / copy.source).is_dir() for copy in copies)
            )
            items = []
            for copy in copies:
                source_path = candidate / "environment" / copy.source
                source_is_dir = source_path.is_dir()
                destination = shared_destination
                if not source_is_dir and destination_is_dir:
                    destination = (
                        shared_destination.rstrip("/") + "/" + PurePosixPath(copy.source).name
                    )
                items.append({
                    "source": copy.source,
                    "dest": destination,
                    "is_dir": source_is_dir,
                    "line": copy.line,
                })
            plan["steps"].append({
                "kind": "copy",
                "line": line,
                "owner": _copy_owner(body),
                "items": items,
            })
        # FROM/CMD/ENTRYPOINT/EXPOSE/VOLUME/LABEL/SHELL/HEALTHCHECK/ONBUILD/
        # STOPSIGNAL do not alter the build-context closure or the replayed
        # runtime steps used here.
    plan["env"] = dict(shared.env)
    plan["workdir"] = shared.workdir
    plan["user"] = user or "root"
    if plan["user"] != "agent":
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-template-material",
                "The final Dockerfile USER is not the non-root 'agent' account",
                f"final user={plan['user']!r}",
                "Create and run as the non-root 'agent' user, matching [agent].user.",
            )],
        )
    if not plan["workdir"].startswith("/") or ".." in PurePosixPath(plan["workdir"]).parts:
        raise _TaskFailure(
            "task_contract_error",
            [_finding(
                "calibration-template-material",
                "Dockerfile WORKDIR is not a safe absolute container path",
                f"workdir={plan['workdir']!r}",
                "Use an absolute path without '..' such as /app.",
            )],
        )
    return plan


def _materialize(plan: dict, candidate: Path, staging: Path) -> None:
    """Materialize each COPY directive through the shared static gate."""
    for step in plan["steps"]:
        if step["kind"] != "copy":
            continue
        root = staging / f"step-{step['line']:04d}"
        template = Template(
            plan["workdir"], (), tuple(
                Copy(item["source"], item["dest"], item["line"])
                for item in step["items"]
            ), (),
        )
        try:
            materialize(template, candidate, root)
        except ArtifactError as exc:
            raise _TaskFailure(
                "task_contract_error",
                [_finding(
                    "calibration-template-material",
                    "The task build context could not be materialized",
                    f"line {step['line']}: {exc}",
                    "Repair environment/ and its Dockerfile COPY sources, then re-audit.",
                )],
            ) from exc
        for item in step["items"]:
            relative = PurePosixPath(item["dest"].lstrip("/")).as_posix()
            staged = root / relative
            if not staged.exists():
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "The shared build-context materializer did not produce a COPY destination",
                        f"line {step['line']}: {item['dest']}",
                        "Repair the Dockerfile COPY source and environment/.dockerignore, then re-audit.",
                    )],
                )
            item["staging"] = (Path(f"step-{step['line']:04d}") / relative).as_posix()


def _template_builder(plan: dict, staging: Path, base_template: str) -> Any:
    from e2b import AsyncTemplate

    template = AsyncTemplate(file_context_path=staging).from_template(base_template)
    template = template.run_cmd(
        "mkdir -p /logs/agent /logs/verifier /logs/artifacts && chown -R agent:agent /logs",
        user="root",
    )
    for step in plan["steps"]:
        if step["kind"] == "copy":
            for item in step["items"]:
                template = template.copy(
                    item["staging"], item["dest"], user=step["owner"] or "root",
                )
        elif step["kind"] == "run":
            template = template.set_workdir(step["workdir"])
            template = template.run_cmd(step["cmd"], user=step["user"])
        elif step["kind"] == "env":
            template = template.set_envs(step["values"])
        elif step["kind"] == "workdir":
            template = template.set_workdir(step["path"])
    if plan["env"]:
        template = template.set_envs(plan["env"])
    return template.set_workdir(plan["workdir"]).set_user(plan["user"])


async def _default_harbor_runner(command: list[str], log_path: Path,
                                 env: Mapping[str, str], timeout: float) -> int:
    log_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with log_path.open("wb") as log:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=log,
            stderr=asyncio.subprocess.STDOUT,
            env=dict(env),
            start_new_session=True,
        )
        try:
            return await asyncio.wait_for(process.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            await _terminate(process)
            raise
        except asyncio.CancelledError:
            await _terminate(process)
            raise


async def _terminate(process: asyncio.subprocess.Process) -> None:
    with suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGTERM)
    try:
        await asyncio.wait_for(process.wait(), timeout=10)
    except (asyncio.TimeoutError, ProcessLookupError):
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        with suppress(Exception):
            await asyncio.wait_for(process.wait(), timeout=10)
    except Exception:
        pass


def build_harbor_command(candidate: Path, template_id: str, jobs_dir: Path,
                          job_name: str, *, model: str,
                          allowed_hosts: tuple[str, ...]) -> list[str]:
    pricing = managed_settings(model.rsplit("/", 1)[-1])
    pricing_command = (
        shlex.join(["/usr/bin/python3", "-I", "-c", INSTALL_PRICING, json.dumps(pricing)])
        if pricing is not None else None
    )
    command = [
        sys.executable,
        "-c", f"_pricing_command = {pricing_command!r}\n{HARBOR_PRELUDE}",
        "run",
        "-p", str(candidate),
        "--env", "e2b",
        "--ek", f"prebuilt_template_id={template_id}",
        "-a", "claude-code",
        "-m", model,
        "-k", str(SAMPLES),
        "-n", str(SAMPLES),
        "-r", "0",
        "--yes",
        "-o", str(jobs_dir),
        "--job-name", job_name,
    ]
    for host in allowed_hosts:
        command += ["--allow-agent-host", host]
    return command


def _component_for(exception_type: str | None) -> str:
    if exception_type in MODEL_INFRASTRUCTURE_EXCEPTIONS:
        return "model_gateway"
    if exception_type in E2B_INFRASTRUCTURE_EXCEPTIONS:
        return "e2b"
    return "harbor"


def _retryable_for(exception_type: str | None) -> bool:
    if exception_type in NON_RETRYABLE_INFRASTRUCTURE:
        return False
    return True


def _phase_for(exception_type: str | None, result: dict) -> str:
    if exception_type in VERIFIER_EXCEPTIONS:
        return "verifier"
    if exception_type in AGENT_EXCEPTIONS:
        return "agent"
    if exception_type in E2B_INFRASTRUCTURE_EXCEPTIONS:
        return "environment"
    if exception_type in MODEL_INFRASTRUCTURE_EXCEPTIONS:
        return "model"
    if result.get("verifier") is not None:
        return "verifier"
    if result.get("agent_execution") is not None:
        return "agent"
    if result.get("agent_setup") is not None:
        return "agent_setup"
    return "environment"


def _classify(exception_type: str | None, result: dict) -> tuple[str, str, bool]:
    phase = _phase_for(exception_type, result)
    timeout = bool(exception_type and "Timeout" in exception_type)
    if exception_type in TASK_EXCEPTIONS:
        return "task_failure", phase, timeout
    if exception_type in INFRASTRUCTURE_EXCEPTIONS:
        if exception_type in AMBIGUOUS_VERIFIER_EXCEPTIONS and result.get("verifier") is not None:
            return "task_failure", "verifier", timeout
        return "infrastructure", phase, timeout
    # Unknown Harbor exception names are more likely to be infrastructure than
    # a silent task verdict.  If it happened during verification, treat it as a
    # verifier/package defect because the agent already ran.
    if result.get("verifier") is not None:
        return "task_failure", "verifier", timeout
    return "infrastructure", phase, timeout


def _duration(started: Any, finished: Any) -> float | None:
    def parse(value):
        if not isinstance(value, str):
            return None
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None

    begin, end = parse(started), parse(finished)
    if begin is None or end is None:
        return None
    return round(max(0.0, (end - begin).total_seconds()), 3)


def _trial_rows(job_dir: Path, candidate: Path, template_id: str, model: str) -> list[dict]:
    # Harbor prefixes each trial directory with the task directory's basename,
    # which is `candidate` or `candidate-resume-<hash>` in managed runs.
    paths = sorted(job_dir.glob("*/result.json"))
    if len(paths) != SAMPLES:
        raise InfrastructureFailure(
            "rollout.harbor", component="harbor", cause_type="UnexpectedTrialCount",
            retryable=True,
        )
    with (candidate / "task.toml").open("rb") as stream:
        artifacts = tomllib.load(stream).get("artifacts", [])
    required = {entry if isinstance(entry, str) else entry["source"] for entry in artifacts}
    rows = []
    for index, path in enumerate(paths, start=1):
        result = _load_harbor_json(path)
        trial = path.parent.name
        if result.get("finished_at") is None:
            raise InfrastructureFailure(
                "rollout.harbor", component="harbor", cause_type="TrialIncomplete",
                retryable=True,
            )
        config = result.get("config") or {}
        task_config = config.get("task") or {}
        environment = config.get("environment") or {}
        agent = config.get("agent") or {}
        raw_task = task_config.get("path")
        if not isinstance(raw_task, str) or Path(raw_task).resolve() != candidate.resolve():
            raise InfrastructureFailure(
                "rollout.parse", component="harbor", cause_type="TaskMismatch",
                retryable=False,
            )
        template = (environment.get("kwargs") or {}).get("prebuilt_template_id")
        if template != template_id:
            raise InfrastructureFailure(
                "rollout.parse", component="harbor", cause_type="TemplateMismatch",
                retryable=False,
            )
        if agent.get("name") != "claude-code" or agent.get("model_name") != model:
            raise InfrastructureFailure(
                "rollout.parse", component="harbor", cause_type="AgentConfigMismatch",
                retryable=False,
            )
        exception = result.get("exception_info")
        exception_type = None
        if isinstance(exception, dict):
            value = exception.get("exception_type")
            exception_type = value if isinstance(value, str) else None
        if exception_type is None:
            for step in result.get("step_results") or []:
                if isinstance(step, dict) and isinstance(step.get("exception_info"), dict):
                    value = step["exception_info"].get("exception_type")
                    if isinstance(value, str):
                        exception_type = value
                        break
        verifier_result = result.get("verifier_result")
        rewards = verifier_result.get("rewards") if isinstance(verifier_result, dict) else None
        harbor_reward = rewards.get("reward") if isinstance(rewards, dict) else None
        strict_reward, reward_source, reward_error = _strict_reward(path.parent)
        authenticated = result.get("reward_valid") is True
        timeout = bool(exception_type and "Timeout" in exception_type)
        collected = set()
        manifest = path.parent / "artifacts" / "manifest.json"
        if required and manifest.is_file() and not manifest.is_symlink():
            try:
                if manifest.stat().st_size <= MAX_HARBOR_JSON:
                    records = json.loads(manifest.read_text(encoding="utf-8"))
                    if isinstance(records, list):
                        collected = {item["source"] for item in records if isinstance(item, dict)
                                     and isinstance(item.get("source"), str) and item.get("status") == "ok"}
            except (OSError, ValueError, RecursionError):
                pass
        missing_artifact = not required <= collected
        valid = (
            authenticated and strict_reward is not None
            and _number(harbor_reward)
            and _same_reward(strict_reward, harbor_reward)
            and 0.0 <= float(strict_reward) <= 1.0
            and not timeout
            and not missing_artifact
        )
        if valid:
            classification, phase = "valid", _phase_for(exception_type, result)
            reason = "reward"
        else:
            if exception_type:
                classification, phase, _ = _classify(exception_type, result)
            else:
                classification, phase = "task_failure", "verifier"
            if timeout:
                reason = "timeout"
            elif missing_artifact and not exception_type:
                reason = "missing_answer_artifact"
            elif reward_error:
                reason = reward_error
            elif not authenticated:
                reason = "unauthenticated_reward"
            elif harbor_reward is None:
                reason = "missing_harbor_reward"
            elif not _number(harbor_reward):
                reason = "non_numeric_harbor_reward"
            elif not _same_reward(strict_reward, harbor_reward):
                reason = "reward_mismatch"
            elif not 0.0 <= float(strict_reward) <= 1.0:
                reason = "reward_out_of_range"
            else:
                reason = "invalid_reward"
        rows.append({
            "index": index,
            "trial": trial,
            "reward": float(strict_reward) if strict_reward is not None else None,
            "reward_source": reward_source,
            "reward_error": reward_error,
            "harbor_reward": float(harbor_reward) if _number(harbor_reward) else None,
            "valid": valid,
            "authenticated": authenticated,
            "classification": classification,
            "phase": phase,
            "timeout": timeout,
            "missing_artifact": missing_artifact,
            "exception_type": exception_type,
            "reason": reason,
            "duration_sec": _duration(result.get("started_at"), result.get("finished_at")),
            "trace": _trial_trace(path.parent),
            "answer": _trial_answers(path.parent),
        })
    return rows


def _clip(text: str, limit: int) -> str:
    text = text.replace("\x00", "")
    text = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", text)
    if len(text) <= limit:
        return text
    return text[:limit] + " ...[truncated]"


def _trial_answers(trial_dir: Path) -> list[dict]:
    """Collect the solver's declared answer artifacts, bounded and text-only."""
    root = trial_dir / "artifacts"
    if root.is_symlink() or not root.is_dir():
        return []
    answers = []
    for path in sorted(root.rglob("*")):
        if len(answers) >= 12:
            break
        if path.is_symlink() or not path.is_file():
            continue
        relative = path.relative_to(root).as_posix()
        if relative == "manifest.json" or relative.startswith("logs/"):
            continue
        try:
            if path.stat().st_size > 256 * 1024:
                answers.append({"path": relative, "content": None, "note": "larger than 256 KiB"})
                continue
            content = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            answers.append({"path": relative, "content": None, "note": "not UTF-8 text"})
            continue
        answers.append({"path": relative, "content": _clip(content, 6000)})
    return answers


def _trial_trace(trial_dir: Path) -> dict | None:
    """Compact the solver trajectory to the steps that show its reasoning path."""
    path = trial_dir / "agent" / "trajectory.json"
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 8 * 1024 * 1024:
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeDecodeError):
        return None
    steps = data.get("steps") if isinstance(data, dict) else None
    if not isinstance(steps, list):
        return None
    compact = []
    for step in steps:
        if not isinstance(step, dict) or step.get("source") == "user":
            continue
        calls = []
        for call in step.get("tool_calls") or []:
            if not isinstance(call, dict):
                continue
            arguments = call.get("arguments")
            detail = ""
            if isinstance(arguments, dict):
                detail = (
                    arguments.get("command")
                    or arguments.get("file_path")
                    or arguments.get("pattern")
                    or ""
                )
            calls.append({
                "tool": str(call.get("function_name") or ""),
                "input": _clip(str(detail), 300),
            })
        thinking = step.get("reasoning_content") or step.get("message") or ""
        compact.append({
            "step": step.get("step_id"),
            "thinking": _clip(str(thinking), 320),
            "tools": calls[:4],
        })
        if len(compact) >= 80:
            break
    metrics = data.get("final_metrics") if isinstance(data.get("final_metrics"), dict) else {}
    return {
        "steps": len(steps),
        "agent_steps": compact,
        "total_prompt_tokens": metrics.get("total_prompt_tokens"),
        "total_completion_tokens": metrics.get("total_completion_tokens"),
        "total_cost_usd": metrics.get("total_cost_usd"),
    }



def _base_report(digest: str, model: str) -> dict:
    return {
        "schema_version": REPORT_SCHEMA,
        "kind": "difficulty-calibration",
        "verdict": "fail",
        "reason": "calibration_error",
        "failure_kind": None,
        "package_sha256": digest,
        "model": model,
        "samples": SAMPLES,
        "band": {"min": BAND_MIN, "max": BAND_MAX},
        "reward_spec": {
            "source": "verifier/reward.txt",
            "numeric": True,
            "range": [0.0, 1.0],
            "mean_band": [BAND_MIN, BAND_MAX],
        },
        "valid_rewards": 0,
        "all_valid": False,
        "rewards": [],
        "mean_reward": None,
        "partial_mean_reward": None,
        "max_reward": None,
        "reward": None,
        "in_band": None,
        "findings": [],
        "feedback": "",
        "retryable": True,
        "trials": [],
        "template": None,
        "job": None,
        "diagnostics": {},
    }


def _exact_mean(rewards: list[float]) -> Fraction:
    """Exact mean of authenticated reward values as decimal fractions."""
    return sum((Fraction(str(value)) for value in rewards), Fraction(0)) / len(rewards)


def _summarize(rows: list[dict]) -> tuple[
    list[float], float | None, float | None, bool, bool | None, Fraction | None,
]:
    rewards = [row["reward"] for row in rows if row["valid"]]
    partial = round(math.fsum(rewards) / len(rewards), 6) if rewards else None
    all_valid = len(rows) == SAMPLES and len(rewards) == SAMPLES
    exact_mean = _exact_mean(rewards) if all_valid else None
    # Keep the displayed mean rounded, but gate on the exact decimal mean so
    # 0.2999999999 and 0.8000000001 stay outside their endpoints.
    mean = round(float(exact_mean), 9) if exact_mean is not None else None
    in_band = (
        exact_mean is not None and BAND_MIN_EXACT <= exact_mean <= BAND_MAX_EXACT
    )
    return rewards, mean, partial, all_valid, in_band, exact_mean


def _feedback(report: dict) -> str:
    if report["verdict"] == "pass":
        return (
            f"Calibration passed: 5/5 authenticated rewards, mean "
            f"{_fmt(report['mean_reward'])} in [{BAND_MIN}, {BAND_MAX}]."
        )
    actions = [finding["action"] for finding in report.get("findings", [])]
    summary = f"Calibration failed ({report['reason']})."
    if actions:
        summary += " " + " ".join(actions[:2])
    return summary


def compact_feedback(report: dict) -> dict:
    """Return the exact small schema written to ``calibration-feedback.json``."""
    diagnostics = report.get("diagnostics") or {}
    job = diagnostics.get("job") or {}
    template = diagnostics.get("template") or {}
    safe_job = {
        key: job[key] for key in (
            "name", "returncode", "finished", "started_at", "finished_at", "seconds",
            "n_total_trials", "n_completed_trials", "n_errored_trials", "cost_usd",
            "n_input_tokens", "n_cache_tokens", "n_output_tokens",
        ) if key in job
    }
    safe_template = {
        key: template[key] for key in (
            "id", "name", "source", "seconds", "cpus", "memory_mb", "storage_mb", "workdir", "user",
            "pool", "status", "error_type",
        ) if key in template
    }
    return {
        "schema_version": REPORT_SCHEMA,
        "kind": "difficulty-calibration-feedback",
        "verdict": report.get("verdict"),
        "reason": report.get("reason"),
        "failure_kind": report.get("failure_kind"),
        "retryable": report.get("retryable", True),
        "package_sha256": report.get("package_sha256"),
        "model": report.get("model"),
        "band": report.get("band"),
        "reward_spec": report.get("reward_spec"),
        "samples": report.get("samples", SAMPLES),
        "valid_rewards": report.get("valid_rewards", 0),
        "all_valid": report.get("all_valid"),
        "rewards": report.get("rewards", []),
        "mean_reward": report.get("mean_reward"),
        "partial_mean_reward": report.get("partial_mean_reward"),
        "max_reward": report.get("max_reward"),
        "in_band": report.get("in_band"),
        "reward": report.get("reward"),
        "trials": [
            {
                "index": row.get("index"),
                "reward": row.get("reward"),
                "valid": row.get("valid"),
                "authenticated": row.get("authenticated"),
                "duration_sec": row.get("duration_sec"),
                "exception_type": row.get("exception_type"),
                "reason": row.get("reason"),
                "trace": row.get("trace"),
                "answer": row.get("answer"),
            }
            for row in report.get("trials", [])
            if isinstance(row, dict)
        ],
        "findings": report.get("findings", []),
        "diagnostics": {
            "blind": diagnostics.get("blind", True),
            "concurrency": diagnostics.get("concurrency", SAMPLES),
            "trial_count": diagnostics.get("trial_count", 0),
            "valid_count": diagnostics.get("valid_count", 0),
            "task_failure_count": diagnostics.get("task_failure_count", 0),
            "infrastructure_count": diagnostics.get("infrastructure_count", 0),
            "timeouts": diagnostics.get("timeouts", []),
            "exceptions": diagnostics.get("exceptions", []),
            "job": safe_job,
            "template": safe_template,
        },
        "feedback": report.get("feedback", ""),
    }


class RolloutCalibrator:
    """Callable ``calibrate(candidate, work_dir)`` backend for the runtime.

    Deployment configuration is constructor-based so the CLI can build one
    instance and pass it to :class:`pipeline_runner.runtime.pipeline.Pipeline`.
    """

    def __init__(
        self,
        *,
        model: str,
        base_template: str | None = None,
        template_id: str | None = None,
        pool: str = "pilot",
        allowed_hosts: tuple[str, ...] | None = None,
        model_endpoint: ModelEndpoint | str | None = None,
        verifier_env: Mapping[str, str] | None = None,
        allow_agent_network: bool = False,
        build_timeout: float = 1800.0,
        job_timeout: float = 4 * 3600.0,
        env: Mapping[str, str] | None = None,
        template_builder: TemplateBuilder | None = None,
        harbor_runner: HarborRunner | None = None,
    ):
        if not isinstance(model, str) or not model.strip():
            raise ValueError("Calibration model is required")
        if pool not in {"pilot", "production"}:
            raise ValueError("Calibration pool must be pilot or production")
        if build_timeout <= 0 or job_timeout <= 0:
            raise ValueError("Calibration timeouts must be positive")
        self.model = model.strip()
        self.base_template = (
            base_template.strip() if isinstance(base_template, str) and base_template.strip()
            else (os.environ.get("X5_ROLLOUT_BASE_TEMPLATE") or "").strip() or None
        )
        self.template_id = template_id.strip() if isinstance(template_id, str) and template_id.strip() else None
        self.pool = pool
        self.allowed_hosts = tuple(str(host) for host in allowed_hosts if str(host).strip()) if allowed_hosts else None
        if isinstance(model_endpoint, str):
            model_endpoint = ModelEndpoint.parse(model_endpoint)
        self.model_endpoint = model_endpoint
        self.verifier_env = dict(verifier_env or {})
        self.allow_agent_network = allow_agent_network
        self.build_timeout = build_timeout
        self.job_timeout = job_timeout
        self.env = dict(env) if env is not None else None
        self.template_builder = template_builder
        self.harbor_runner = harbor_runner or _default_harbor_runner

    async def __call__(self, candidate: Path, work_dir: Path) -> dict:
        candidate = Path(candidate)
        work_dir = Path(work_dir)
        if candidate.is_symlink() or not candidate.is_dir():
            raise ValueError("Candidate must be a regular task directory")
        if work_dir.is_symlink() or (work_dir.exists() and not work_dir.is_dir()):
            raise ValueError("Work directory must be a regular directory")
        if work_dir.resolve().is_relative_to(candidate.resolve()):
            raise ValueError("Work directory may not be inside the task package")
        digest = release_digest(candidate)
        work_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        calibration_dir = work_dir
        report_path = calibration_dir / REPORT_FILE
        template_info = None
        try:
            config, shared = inspect_task(
                candidate,
                allow_agent_network=self.allow_agent_network,
            )
            plan = plan_template(candidate, config, shared)
            template_info = await self._template(candidate, plan, digest, calibration_dir)
            job_info, rows = await self._rollout(candidate, config, template_info, digest, calibration_dir)
        except _TaskFailure as exc:
            template_info = exc.template or template_info
            report = _base_report(digest, self.model)
            report.update({
                "verdict": "fail",
                "reason": exc.reason,
                "failure_kind": "task",
                "findings": exc.findings,
                "template": template_info,
                "diagnostics": _diagnostics([], None, template_info),
                "retryable": exc.reason != "task_scope_refused",
            })
            report["feedback"] = _feedback(report)
            atomic_json(report_path, report)
            return report
        except asyncio.CancelledError:
            raise
        except InfrastructureFailure as exc:
            _write_infrastructure(calibration_dir, exc, template_info)
            raise
        except TimeoutError as exc:
            failure = InfrastructureFailure(
                "rollout.job", component="harbor", cause_type="JobTimeout", retryable=True,
            )
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure from exc
        except Exception as exc:
            failure = InfrastructureFailure.wrap("rollout.job", exc)
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure from exc

        try:
            after_digest = release_digest(candidate)
        except ArtifactError as exc:
            failure = InfrastructureFailure(
                "rollout.candidate", component="controller",
                cause_type="CandidateUnreadable", retryable=False,
            )
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure from exc
        if after_digest != digest:
            failure = InfrastructureFailure(
                "rollout.candidate", component="controller",
                cause_type="CandidateChanged", retryable=False,
            )
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure

        rewards, mean, partial, all_valid, in_band, exact_mean = _summarize(rows)
        max_reward = max(rewards) if rewards else None
        report = _base_report(digest, self.model)
        report.update({
            "valid_rewards": len(rewards),
            "all_valid": all_valid,
            "rewards": rewards,
            "mean_reward": mean,
            "partial_mean_reward": partial,
            "max_reward": max_reward,
            "reward": mean,
            "in_band": in_band,
            "trials": rows,
            "template": template_info,
            "job": job_info,
            "diagnostics": _diagnostics(rows, job_info, template_info),
        })
        if not all_valid:
            report.update({
                "verdict": "fail",
                "reason": "invalid_rewards",
                "failure_kind": "task",
                "findings": [_invalid_rewards_finding(rows)],
            })
        elif not in_band:
            above = exact_mean > BAND_MAX_EXACT
            report.update({
                "verdict": "fail",
                "reason": "mean_above_band" if above else "mean_below_band",
                "failure_kind": "task",
                "findings": [_band_finding(rewards, exact_mean, above)],
            })
        else:
            report.update({
                "verdict": "pass",
                "reason": "calibration_passed",
                "findings": [],
            })
        report["feedback"] = _feedback(report)
        atomic_json(report_path, report)
        return report

    async def _template(self, candidate: Path, plan: dict, digest: str,
                        calibration_dir: Path) -> dict:
        if self.template_id:
            return {
                "id": self.template_id,
                "name": None,
                "source": "prebuilt",
                "digest": digest,
                "pool": self.pool,
            }
        if not self.base_template:
            raise InfrastructureFailure(
                "rollout.config", component="controller", cause_type="MissingBaseTemplate",
                retryable=False,
            )
        build_env = self._environment({}, require_model=False)
        log_path = calibration_dir / "template.log"
        log_handle = log_path.open("w", encoding="utf-8")
        lines: list[str] = []
        size = 0

        def on_log(entry):
            nonlocal size
            if size >= MAX_BUILD_LOG or len(lines) >= MAX_LOG_LINES:
                return
            message = getattr(entry, "message", str(entry))
            level = getattr(entry, "level", "info")
            line = f"[{level}] {message}\n"
            lines.append(line.rstrip())
            size += len(line)
            log_handle.write(line)
            log_handle.flush()

        started = time.time()
        try:
            with tempfile.TemporaryDirectory(prefix="build-context-", dir=calibration_dir) as tmp:
                staging = Path(tmp)
                if self.template_builder is not None:
                    built = await asyncio.wait_for(
                        self.template_builder(plan, candidate, self.base_template, digest),
                        timeout=self.build_timeout,
                    )
                else:
                    from e2b import AsyncTemplate

                    _materialize(plan, candidate, staging)
                    builder = _template_builder(plan, staging, self.base_template)
                    build_options = {
                        "api_headers": {"X-E2B-Pool": self.pool},
                    }
                    for key, name in (
                        ("api_key", "E2B_API_KEY"), ("domain", "E2B_DOMAIN"),
                        ("api_url", "E2B_API_URL"),
                    ):
                        if build_env.get(name):
                            build_options[key] = build_env[name]
                    built = await asyncio.wait_for(
                        AsyncTemplate.build(
                            builder,
                            name=f"x5-c-{digest[:10]}",
                            cpu_count=plan["cpus"],
                            memory_mb=plan["memory_mb"],
                            min_free_disk_mb=plan["storage_mb"],
                            on_build_logs=on_log,
                            **build_options,
                        ),
                        timeout=self.build_timeout,
                    )
        except asyncio.TimeoutError as exc:
            failure = InfrastructureFailure(
                "rollout.template.build", component="e2b",
                cause_type="TemplateBuildTimeout", retryable=True,
            )
            _write_infrastructure(calibration_dir, failure, None)
            raise failure from exc
        except _TaskFailure:
            raise
        except Exception as exc:
            text = " ".join(lines[-80:]).lower() + " " + str(exc).lower()
            if _task_build_error(exc, text):
                raise _TaskFailure(
                    "task_contract_error",
                    [_finding(
                        "calibration-template-material",
                        "The task environment failed to build in the E2B rollout template",
                        _build_error_detail(lines, exc),
                        "Repair the failing COPY/RUN step or local dependency, then re-audit and re-calibrate.",
                    )],
                    template={"status": "failed", "error_type": type(exc).__name__, "digest": digest},
                ) from exc
            failure = InfrastructureFailure.wrap("rollout.template.build", exc)
            _write_infrastructure(calibration_dir, failure, None)
            raise failure from exc
        finally:
            log_handle.close()

        if self.template_builder is not None:
            info = dict(built or {})
            template_id = info.get("template_id") or info.get("id")
        else:
            template_id = getattr(built, "template_id", None)
            build_id = getattr(built, "build_id", None)
            info = {
                "template_id": template_id,
                "template_name": getattr(built, "name", None),
                "build_id": str(build_id) if build_id is not None else None,
            }
        if not isinstance(template_id, str) or not template_id:
            raise InfrastructureFailure(
                "rollout.template.build", component="e2b",
                cause_type="TemplateIdMissing", retryable=True,
            )
        info.update({
            "id": template_id,
            "source": "built",
            "digest": digest,
            "seconds": round(time.time() - started, 1),
            "cpus": plan["cpus"],
            "memory_mb": plan["memory_mb"],
            "storage_mb": plan["storage_mb"],
            "workdir": plan["workdir"],
            "user": plan["user"],
            "pool": self.pool,
        })
        atomic_json(calibration_dir / TEMPLATE_FILE, info)
        return info

    async def _rollout(self, candidate: Path, config: dict, template_info: dict,
                       digest: str, calibration_dir: Path) -> tuple[dict, list[dict]]:
        jobs_dir = calibration_dir / "jobs"
        jobs_dir.mkdir(mode=0o700, exist_ok=True)
        job_name = f"cal-{digest[:12]}"
        if (jobs_dir / job_name).exists():
            job_name = f"{job_name}-{uuid4().hex[:8]}"
        log_path = calibration_dir / "job.log"
        env = self._environment(config)
        hosts = await self._allowed_hosts(env)
        command = build_harbor_command(
            candidate, template_info["id"], jobs_dir, job_name,
            model=self.model, allowed_hosts=hosts,
        )
        started = time.time()
        try:
            returncode = await self.harbor_runner(command, log_path, env, self.job_timeout)
        except asyncio.TimeoutError as exc:
            failure = InfrastructureFailure(
                "rollout.harbor", component="harbor", cause_type="JobTimeout", retryable=True,
            )
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure from exc
        except asyncio.CancelledError:
            raise
        except InfrastructureFailure:
            raise
        except Exception as exc:
            failure = InfrastructureFailure.wrap("rollout.harbor", exc)
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure from exc
        job_dir = jobs_dir / job_name
        if not job_dir.is_dir():
            failure = InfrastructureFailure(
                "rollout.harbor", component="harbor", cause_type="JobDirectoryMissing",
                retryable=True,
            )
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure
        job_result = _load_harbor_json(job_dir / "result.json")
        if not job_result.get("finished_at"):
            failure = InfrastructureFailure(
                "rollout.harbor", component="harbor", cause_type="JobIncomplete",
                retryable=True,
            )
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure
        total = job_result.get("n_total_trials")
        if total is not None and total != SAMPLES:
            failure = InfrastructureFailure(
                "rollout.harbor", component="harbor", cause_type="UnexpectedTrialCount",
                retryable=True,
            )
            _write_infrastructure(calibration_dir, failure, template_info)
            raise failure
        rows = _trial_rows(job_dir, candidate, template_info["id"], self.model)
        infra = [row for row in rows if row["classification"] == "infrastructure"]
        if infra:
            first = infra[0]
            failure = InfrastructureFailure(
                "rollout.trial", component=_component_for(first["exception_type"]),
                cause_type=first["exception_type"] or "InfrastructureError",
                retryable=_retryable_for(first["exception_type"]),
            )
            _write_infrastructure(
                calibration_dir, failure, template_info,
                {"trials": rows, "job": _job_info(job_result, job_dir, returncode, started)},
            )
            raise failure
        stats = job_result.get("stats") or {}
        job_info = _job_info(job_result, job_dir, returncode, started)
        job_info["n_total_trials"] = job_result.get("n_total_trials")
        job_info["n_completed_trials"] = stats.get("n_completed_trials")
        job_info["n_errored_trials"] = stats.get("n_errored_trials")
        job_info["cost_usd"] = stats.get("cost_usd")
        job_info["n_input_tokens"] = stats.get("n_input_tokens")
        job_info["n_cache_tokens"] = stats.get("n_cache_tokens")
        job_info["n_output_tokens"] = stats.get("n_output_tokens")
        return job_info, rows

    async def _allowed_hosts(self, env: Mapping[str, str]) -> tuple[str, ...]:
        if self.allowed_hosts is not None:
            return self.allowed_hosts
        endpoint = self.model_endpoint
        if endpoint is None:
            base_url = env.get("ANTHROPIC_BASE_URL")
            if not base_url:
                raise InfrastructureFailure(
                    "rollout.config", component="controller",
                    cause_type="MissingModelEndpoint", retryable=False,
                )
            try:
                endpoint = ModelEndpoint.parse(base_url)
            except ValueError as exc:
                raise InfrastructureFailure(
                    "rollout.config", component="controller",
                    cause_type="InvalidModelEndpoint", retryable=False,
                ) from exc
        try:
            return tuple(await endpoint.addresses())
        except ArtifactError as exc:
            raise InfrastructureFailure(
                "rollout.config", component="controller",
                cause_type="ModelEndpointResolution", retryable=True,
            ) from exc

    def _environment(self, config: dict, *, require_model: bool = True) -> dict[str, str]:
        env = dict(os.environ)
        if self.env is not None:
            env.update(self.env)
        env[POOL_ENV] = self.pool
        env.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
        if not env.get("E2B_API_KEY"):
            raise InfrastructureFailure(
                "rollout.config", component="controller", cause_type="MissingE2BKey",
                retryable=False,
            )
        if require_model and not any(env.get(key) for key in (
            "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN",
        )):
            raise InfrastructureFailure(
                "rollout.config", component="controller",
                cause_type="MissingModelCredential", retryable=False,
            )
        for key, value in self.verifier_env.items():
            env[str(key)] = str(value)
        bindings = ((config.get("verifier") or {}).get("env") or {})
        for key, value in bindings.items():
            match = PLACEHOLDER.fullmatch(value) if isinstance(value, str) else None
            if not match:
                continue
            name = match.group(1)
            if env.get(name):
                continue
            if name == "ANTHROPIC_API_KEY" and env.get("ANTHROPIC_AUTH_TOKEN"):
                env[name] = env["ANTHROPIC_AUTH_TOKEN"]
            elif name == "ANTHROPIC_MODEL":
                env[name] = self.model
            else:
                raise InfrastructureFailure(
                    "rollout.verifier_env", component="controller",
                    cause_type=f"MissingVerifierEnv_{name}", retryable=False,
                )
        return env


def _job_info(job_result: dict, job_dir: Path, returncode: int,
              started: float) -> dict:
    return {
        "name": job_dir.name,
        "returncode": returncode,
        "finished": bool(job_result.get("finished_at")),
        "started_at": job_result.get("started_at"),
        "finished_at": job_result.get("finished_at"),
        "seconds": round(time.time() - started, 1),
    }


def _diagnostics(rows: list[dict], job: dict, template: dict | None) -> dict:
    timeouts = [
        {"trial": row["trial"], "phase": row["phase"], "exception_type": row["exception_type"]}
        for row in rows if row["timeout"]
    ]
    exceptions = [
        {"trial": row["trial"], "phase": row["phase"], "exception_type": row["exception_type"]}
        for row in rows if row["exception_type"]
    ]
    return {
        "blind": True,
        "concurrency": SAMPLES,
        "samples": SAMPLES,
        "trial_count": len(rows),
        "valid_count": sum(1 for row in rows if row["valid"]),
        "task_failure_count": sum(1 for row in rows if row["classification"] == "task_failure"),
        "infrastructure_count": sum(1 for row in rows if row["classification"] == "infrastructure"),
        "timeouts": timeouts,
        "exceptions": exceptions,
        "job": job,
        "template": template,
    }


def _invalid_rewards_finding(rows: list[dict]) -> dict:
    invalid = [row for row in rows if not row["valid"]]
    details = ", ".join(
        f"#{row['index']} {row['reason']} ({row['phase']})" for row in invalid
    )
    timeouts = [row for row in invalid if row["timeout"]]
    if timeouts and all(row["phase"] == "verifier" for row in timeouts):
        action = (
            "Fix the verifier reward contract/timeout first: write exactly one finite numeric "
            "value to /logs/verifier/reward.txt within [verifier].timeout_sec, then re-calibrate."
        )
    elif any(row["phase"] == "agent" and row["timeout"] for row in invalid):
        action = (
            "The agent exhausted its budget: check input completeness, instruction clarity and "
            "[agent].timeout_sec before changing task difficulty."
        )
    else:
        action = (
            "Repair the task/verifier contract so every trial writes one strict finite numeric "
            "reward file in [0,1]; do not add a PASS/FAIL or prefix fallback."
        )
    return _finding(
        "calibration-invalid-rewards",
        f"Only {len(rows) - len(invalid)}/{SAMPLES} trials produced authenticated numeric rewards",
        _reward_evidence(rows) + "; " + details,
        action,
    )


def _exact_mean_text(exact_mean: Fraction | None) -> str:
    if exact_mean is None:
        return "-"
    shown = repr(float(exact_mean))
    return shown if Fraction(shown) == exact_mean else f"{shown} (exact {exact_mean})"


def _band_finding(rewards: list[float], exact_mean: Fraction | None, above: bool) -> dict:
    mean_text = _exact_mean_text(exact_mean)
    if above:
        return _finding(
            "calibration-mean-above-band",
            f"Calibration mean {mean_text} is above the {BAND_MAX} ceiling (the solver was not challenged)",
            f"rewards={', '.join(_fmt(value) for value in rewards)}; mean={mean_text}; band=[{BAND_MIN}, {BAND_MAX}]",
            "Constrain the upstream authoring instead of adding obscurity: do not pre-solve any hard step "
            "for the solver (no worked steps, intermediate values, or reference computations in the "
            "instruction, data, or examples); keep the core mechanism chain whole instead of splitting it "
            "into disconnected sub-questions; and strip implicit solution hints such as leading names, "
            "hints, sample answers, and scaffolding from the task materials.",
        )
    return _finding(
        "calibration-mean-below-band",
        f"Calibration mean {mean_text} is below the {BAND_MIN} floor (task is too hard or unsolvable)",
        f"rewards={', '.join(_fmt(value) for value in rewards)}; mean={mean_text}; band=[{BAND_MIN}, {BAND_MAX}]",
        "Check input completeness, instruction clarity, verifier tolerance and time budget first; "
        "only then reduce reasoning difficulty.",
    )


def _task_build_error(exc: Exception, text: str) -> bool:
    name = type(exc).__name__
    if name in {
        "TimeoutException", "RateLimitException", "AuthenticationException",
        "ServiceBusyException", "GuestUnresponsiveException", "SandboxException",
        "NotEnoughSpaceException", "FileUploadException",
    }:
        return False
    if name == "BuildException":
        if any(marker in text for marker in (
            "api error", "failed to request build", "failed to get build status",
            "rate limit", "timeout", "temporarily unavailable",
        )):
            return False
        return True
    return any(marker in text for marker in (
        "exit code", "command not found", "no such file", "permission denied",
        "copy failed", "failed to run",
    ))


def _write_infrastructure(calibration_dir: Path, failure: InfrastructureFailure,
                          template: dict | None, extra: dict | None = None) -> None:
    payload = {
        "at": _now(),
        "operation": failure.operation,
        "component": failure.component,
        "cause_type": failure.cause_type,
        "retryable": failure.retryable,
        "template": template,
    }
    if extra:
        payload.update(extra)
    with suppress(OSError):
        calibration_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        atomic_json(calibration_dir / INFRASTRUCTURE_FILE, payload)


__all__ = [
    "BAND_MAX",
    "BAND_MAX_EXACT",
    "BAND_MIN",
    "BAND_MIN_EXACT",
    "POOL_ENV",
    "REPORT_SCHEMA",
    "SAMPLES",
    "RolloutCalibrator",
    "build_harbor_command",
    "compact_feedback",
    "inspect_task",
    "plan_template",
]
