"""Low-cardinality Loki-safe JSONL event writer for typedgraph2env."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from typedgraph2env.runtime.observe import redact_secrets, utc_now_iso

ALLOWED_OPS_FIELDS: frozenset[str] = frozenset({
    "event",
    "stage",
    "status",
    "phase",
    "watchdog",
    "probe",
    "rework_round",
    "calibration_round",
    "duration_sec",
    "prompt_tokens",
    "completion_tokens",
    "cost_usd",
})

JOB_LABEL = "tg2e-pipeline"


def append_ops_event(
    loki_dir: Path,
    run_id: str,
    pillar: str,
    event: dict[str, Any],
) -> None:
    """Append a strictly allowlisted low-cardinality JSONL record to loki/events.jsonl."""
    try:
        loki_dir = Path(loki_dir)
        loki_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        record: dict[str, Any] = {
            "ts": str(event.get("at") or utc_now_iso()),
            "job": JOB_LABEL,
            "run_id": str(run_id)[:64],
            "pillar": str(pillar)[:16],
        }
        for key in ALLOWED_OPS_FIELDS:
            if key not in event or event[key] is None:
                continue
            val = event[key]
            if isinstance(val, str):
                record[key] = redact_secrets(val)[:128]
            elif isinstance(val, (int, float, bool)):
                record[key] = val
        target = loki_dir / "events.jsonl"
        line = json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n"
        fd = os.open(str(target), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8") as stream:
            stream.write(line)
    except OSError:
        # Observability I/O must never disrupt pipeline execution.
        pass
