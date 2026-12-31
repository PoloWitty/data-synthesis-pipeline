"""Failure classification, terminal/transient routing, and rework owner priority."""

from __future__ import annotations

import asyncio
from enum import Enum
from typing import Any, Iterable


class InfrastructureFailure(RuntimeError):
    """Error raised by sandbox, network, or gateway infrastructure."""

    def __init__(
        self,
        message: str,
        *,
        retryable: bool = True,
        category: str = "infra_unknown",
        status_code: int | None = None,
        stage_result: Any = None,
    ) -> None:
        super().__init__(message)
        self.retryable = bool(retryable)
        self.category = category
        self.status_code = status_code
        self.stage_result = stage_result


class AgentTurnTimeoutError(RuntimeError):
    """Non-retryable hard timeout for a single autonomous agent turn."""

    def __init__(
        self,
        message: str,
        *,
        stream_tail: str = "",
        usage: dict[str, Any] | None = None,
        watchdog_state: str = "healthy",
        native_logs_dir: str = "",
        model: str = "",
    ) -> None:
        super().__init__(message)
        self.stream_tail = stream_tail
        self.usage = dict(usage) if isinstance(usage, dict) else None
        self.watchdog_state = watchdog_state
        self.native_logs_dir = native_logs_dir
        self.model = model


class ArtifactValidationError(RuntimeError):
    """Recoverable artifact schema/format error repaired in-session."""


class ReworkOwner(str, Enum):
    """Owner stage responsible for fixing a hackCheck or verification finding."""

    BLUEPRINT = "blueprint"
    DOCKERFILE = "dockerfile"
    SOLUTION = "solution"
    INSTRUCTION = "instruction"
    VERIFIER = "verifier"


# Highest priority first: blueprint > dockerfile > solution > instruction > verifier.
_OWNER_PRIORITY: dict[ReworkOwner, int] = {
    ReworkOwner.BLUEPRINT: 0,
    ReworkOwner.DOCKERFILE: 1,
    ReworkOwner.SOLUTION: 2,
    ReworkOwner.INSTRUCTION: 3,
    ReworkOwner.VERIFIER: 4,
}


def prioritize_owner(owners: Iterable[ReworkOwner | str]) -> ReworkOwner | None:
    """Return the highest-priority rework owner from a collection of findings."""
    resolved: list[ReworkOwner] = []
    for item in owners:
        if isinstance(item, ReworkOwner):
            resolved.append(item)
        elif isinstance(item, str):
            val = item.strip().lower()
            for member in ReworkOwner:
                if member.value == val:
                    resolved.append(member)
                    break
    if not resolved:
        return None
    resolved.sort(key=lambda o: _OWNER_PRIORITY[o])
    return resolved[0]


_TERMINAL_EXC_NAMES = frozenset({
    "AgentTurnTimeoutError",
    "PermissionError",
    "PayloadTooLargeError",
    "ArtifactValidationError",
    "CompilerTamperError",
    "ValueError",
    "TypeError",
    "KeyError",
})

_RETRYABLE_EXC_NAMES = frozenset({
    "ServiceBusyException",
    "GuestUnresponsiveException",
    "SandboxUnreachableException",
    "BuildException",
    "RemoteProtocolError",
    "TimeoutException",
    "ConnectError",
    "ReadTimeout",
    "ConnectTimeout",
    "PoolTimeout",
    "ConnectionResetError",
    "BrokenPipeError",
})

_TERMINAL_MARKERS = (
    "413",
    "payload too large",
    "request entity too large",
    "agentturn timeout",
    "unauthorized",
    "401 ",
    "invalid api key",
)

_RETRYABLE_STATUS_CODES = (408, 429, 500, 502, 503, 504)
_RETRYABLE_MARKERS = (
    "http 408",
    "http 429",
    "http 500",
    "http 502",
    "http 503",
    "http 504",
    "408 request timeout",
    "429 too many requests",
    "rate limit",
    "500 internal server error",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "bad gateway",
    "service unavailable",
    "gateway timeout",
    "failed to place sandbox",
    "failed to route request to sandbox",
    "connection closed before message completed",
    "peer closed connection without sending tls close_notify",
    "connection reset",
    "connection aborted",
    "context deadline exceeded",
    "sandboxunreachable",
    "guestunresponsive",
    "servicebusy",
    "please retry",
)


def classify_exception(exc: BaseException) -> tuple[bool, str]:
    """Classify an exception as (retryable, category).

    Walks __cause__ / __context__ chains so wrapped transient faults are detected accurately
    while terminal HTTP 413, hard timeouts, and deterministic business errors fail fast.
    """
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, InfrastructureFailure):
            return cur.retryable, cur.category
        if isinstance(cur, (AgentTurnTimeoutError, PermissionError, ArtifactValidationError)):
            return False, f"terminal_{type(cur).__name__.lower()}"

        name = type(cur).__name__
        msg = str(cur).lower()

        if "413" in msg or "payload too large" in msg or "request entity too large" in msg:
            return False, "http_413_payload_too_large"
        if name in _TERMINAL_EXC_NAMES and not isinstance(cur, (TimeoutError, ConnectionError)):
            return False, f"terminal_{name.lower()}"
        if any(m in msg for m in _TERMINAL_MARKERS):
            return False, "terminal_error"

        if name in _RETRYABLE_EXC_NAMES or isinstance(cur, (TimeoutError, ConnectionError, asyncio.TimeoutError)):
            return True, f"transient_{name.lower()}"

        for code in _RETRYABLE_STATUS_CODES:
            if f"status {code}" in msg or f"status_code={code}" in msg or f"{code}:" in msg or f" {code} " in f" {msg} ":
                return True, f"transient_http_{code}"

        if any(m in msg for m in _RETRYABLE_MARKERS):
            return True, "transient_marker"

        cur = cur.__cause__ or cur.__context__

    return False, f"terminal_{type(exc).__name__.lower()}"
