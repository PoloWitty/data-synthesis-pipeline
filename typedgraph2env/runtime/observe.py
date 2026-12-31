"""Non-intrusive observability, secret redaction, disk gates, and full token-cost ledger."""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .checkpoints import atomic_write_json

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----"), "[REDACTED_PEM_KEY]"),
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{16,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bBearer\s+[A-Za-z0-9_\-\.]{16,}\b", re.IGNORECASE), "Bearer [REDACTED_TOKEN]"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[REDACTED_AWS_KEY]"),
    (re.compile(r"(?i)((?:api[_-]?key|auth[_-]?token|secret|password)\s*[:=]\s*['\"]?)([^\s'\",;]{8,})"), r"\1[REDACTED]"),
)

_ENV_SECRET_KEYS = (
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_API_KEY",
    "OPENROUTER_API_KEY",
    "HATCHET_CLIENT_TOKEN",
    "X5_VERIFIER_AUTH_TOKEN",
    "E2B_API_KEY",
)


def redact_secrets(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    """Redact API keys, Bearer tokens, PEM blocks, and active env secret values."""
    if not text:
        return ""
    out = text
    for key in _ENV_SECRET_KEYS:
        val = os.environ.get(key, "").strip()
        if len(val) >= 8 and val in out:
            out = out.replace(val, f"[REDACTED_{key}]")
    for val in extra_secrets:
        if val and len(val) >= 8 and val in out:
            out = out.replace(val, "[REDACTED_SECRET]")
    for pat, repl in _SECRET_PATTERNS:
        out = pat.sub(repl, out)
    return out


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def check_disk_space(
    path: Path,
    *,
    min_free_mb: int = 256,
    warn_free_mb: int = 1024,
) -> tuple[bool, float, str]:
    """Check disk space on filesystem hosting `path`. Returns (ok, free_mb, status)."""
    target = Path(path)
    while not target.exists() and target != target.parent:
        target = target.parent
    usage = shutil.disk_usage(str(target))
    free_mb = usage.free / (1024 * 1024)
    if free_mb < min_free_mb:
        return False, free_mb, "blocked"
    if free_mb < warn_free_mb:
        return True, free_mb, "warning"
    return True, free_mb, "ok"


class RunObserver:
    """Non-intrusive 5s heartbeat writer and JSONL event logger.

    Every I/O error is silently caught so observability NEVER disrupts the pipeline.
    """

    def __init__(
        self,
        run_dir: Path,
        *,
        heartbeat_interval_sec: int = 5,
        stale_sec: int = 30,
        component: str = "typedgraph2env",
    ) -> None:
        self.run_dir = Path(run_dir)
        self.heartbeat_path = self.run_dir / "heartbeat.json"
        self.events_path = self.run_dir / "ops_events.jsonl"
        self.heartbeat_interval_sec = heartbeat_interval_sec
        self.stale_sec = stale_sec
        self.component = component
        self._lock = threading.Lock()
        self._stop_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None
        self._current_phase: str = "init"
        self._counters: dict[str, int] = {}

    def set_phase(self, phase: str) -> None:
        self._current_phase = str(phase)

    def inc_counter(self, name: str, delta: int = 1) -> None:
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + delta

    def write_heartbeat(self) -> None:
        try:
            with self._lock:
                payload = {
                    "component": self.component,
                    "phase": self._current_phase,
                    "ts": utc_now_iso(),
                    "epoch": time.time(),
                    "counters": dict(self._counters),
                }
            atomic_write_json(self.heartbeat_path, payload)
        except Exception:
            # Silent degradation per stability spec.
            pass

    def emit(self, event: str, **fields: Any) -> None:
        try:
            self.run_dir.mkdir(parents=True, exist_ok=True)
            safe_fields: dict[str, Any] = {}
            for k, v in fields.items():
                if isinstance(v, str):
                    safe_fields[k] = redact_secrets(v)[:2048]
                else:
                    safe_fields[k] = v
            record = {
                "ts": utc_now_iso(),
                "component": self.component,
                "event": event,
                **safe_fields,
            }
            line = json.dumps(record, ensure_ascii=False) + "\n"
            with self._lock:
                with self.events_path.open("a", encoding="utf-8") as stream:
                    stream.write(line)
        except Exception:
            pass

    def is_stale(self) -> bool:
        try:
            data = json.loads(self.heartbeat_path.read_text(encoding="utf-8"))
            age = time.time() - float(data.get("epoch", 0.0))
            return age > self.stale_sec
        except Exception:
            return False

    async def _heartbeat_loop(self) -> None:
        assert self._stop_event is not None
        while not self._stop_event.is_set():
            self.write_heartbeat()
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.heartbeat_interval_sec)
            except asyncio.TimeoutError:
                continue

    async def start(self) -> None:
        if self._task is not None:
            return
        self._stop_event = asyncio.Event()
        self.write_heartbeat()
        self._task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=2.0)
            except Exception:
                self._task.cancel()
            self._task = None
        self.write_heartbeat()


@dataclass
class TokenCostLedger:
    """Atomic accounting of 100% of token spend across delivered, discarded, repair, and infra retries."""

    path: Path | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    records: list[dict[str, Any]] = field(default_factory=list)

    def record(
        self,
        *,
        seed_id: str,
        stage: str,
        outcome: str,  # "delivered" | "discarded" | "repair" | "infra_retry" | "intermediate"
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        cached_tokens: int = 0,
        cost_usd: float = 0.0,
        model: str = "",
    ) -> None:
        entry = {
            "ts": utc_now_iso(),
            "seed_id": seed_id,
            "stage": stage,
            "outcome": outcome,
            "model": model,
            "prompt_tokens": int(prompt_tokens),
            "completion_tokens": int(completion_tokens),
            "cached_tokens": int(cached_tokens),
            "cost_usd": float(cost_usd),
        }
        with self._lock:
            self.records.append(entry)
            if self.path is not None:
                try:
                    atomic_write_json(self.path, self._summary_locked())
                except Exception:
                    pass

    def _summary_locked(self) -> dict[str, Any]:
        totals = {
            "calls": len(self.records),
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "cached_tokens": 0,
            "cost_usd": 0.0,
        }
        by_stage: dict[str, dict[str, Any]] = {}
        by_seed: dict[str, dict[str, Any]] = {}
        by_outcome: dict[str, dict[str, Any]] = {}

        for rec in self.records:
            p = rec["prompt_tokens"]
            c = rec["completion_tokens"]
            ca = rec["cached_tokens"]
            usd = rec["cost_usd"]
            totals["prompt_tokens"] += p
            totals["completion_tokens"] += c
            totals["cached_tokens"] += ca
            totals["cost_usd"] = round(totals["cost_usd"] + usd, 8)
            for bucket, key in (
                (by_stage, rec["stage"]),
                (by_seed, rec["seed_id"]),
                (by_outcome, rec["outcome"]),
            ):
                agg = bucket.setdefault(key, {
                    "calls": 0,
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                    "cost_usd": 0.0,
                })
                agg["calls"] += 1
                agg["prompt_tokens"] += p
                agg["completion_tokens"] += c
                agg["cached_tokens"] += ca
                agg["cost_usd"] = round(agg["cost_usd"] + usd, 8)

        return {
            "totals": totals,
            "by_stage": by_stage,
            "by_seed": by_seed,
            "by_outcome": by_outcome,
            "records": list(self.records),
        }

    def summary(self) -> dict[str, Any]:
        with self._lock:
            return self._summary_locked()

    def total_tokens(self) -> int:
        with self._lock:
            return sum(r["prompt_tokens"] + r["completion_tokens"] for r in self.records)

    def load_if_exists(self) -> None:
        if self.path is None or not self.path.is_file():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            recs = data.get("records")
            if isinstance(recs, list):
                with self._lock:
                    self.records = [r for r in recs if isinstance(r, dict)]
        except Exception:
            pass
