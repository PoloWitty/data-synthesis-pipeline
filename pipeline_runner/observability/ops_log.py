"""Allowlisted controller events for Alloy; never forward raw provider logs."""

import json
import os
import re


_TOKENS = tuple(
    "event capability execution stage phase status reason decision error_phase error_type cause_type "
    "operation component cleanup_status infrastructure_status trace_status watchdog probe "
    "transport transfer_kind direction".split()
)
_COUNTERS = ("outer", "inner", "attempt", "http_status", "retryable", "transfer_bytes", "duration_ms")
_IDENTIFIERS = ("run_id", "sandbox", "request_id")
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
_TOKEN = re.compile(r"[A-Za-z0-9_.-]{1,80}")


def append_event(directory, run_id, capability, event):
    row = {"at": event["at"], "run_id": run_id, "capability": capability}
    for key in _TOKENS + _IDENTIFIERS:
        value = event.get(key)
        pattern = _IDENTIFIER if key in _IDENTIFIERS else _TOKEN
        if isinstance(value, str) and pattern.fullmatch(value):
            row[key] = value
    for key in _COUNTERS:
        value = event.get(key)
        if type(value) in (bool, int):
            row[key] = value
    directory.mkdir(mode=0o700, exist_ok=True)
    flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW
    with os.fdopen(os.open(directory / f"{run_id}.jsonl", flags, 0o600), "a", encoding="utf-8") as stream:
        stream.write(json.dumps(row, ensure_ascii=True) + "\n")
