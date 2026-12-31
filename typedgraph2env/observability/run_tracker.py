"""Per-run observability state tracker mirroring analysis_pipeline/observability/observe.py."""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from typedgraph2env.runtime.checkpoints import atomic_write_json
from typedgraph2env.runtime.observe import redact_secrets, utc_now_iso

from .ops_log import append_ops_event

HEARTBEAT_SEC = 5
STALE_SEC = 30


def _ensure_private_dir(path: Path) -> Path:
    path = Path(path)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        os.chmod(str(path), 0o700)
    except OSError:
        pass
    return path


class PipelineRunTracker:
    """Tracks one seed run's lifecycle, stage executions, decisions, and heartbeats."""

    def __init__(
        self,
        obs_root: Path,
        *,
        seed_id: str,
        pillar: str,
        ablation_mode: str = "full",
        run_id: str | None = None,
        heartbeat_sec: int = HEARTBEAT_SEC,
    ) -> None:
        self.obs_root = _ensure_private_dir(Path(obs_root))
        self.state_dir = _ensure_private_dir(self.obs_root / "state")
        self.loki_dir = self.obs_root / "loki"
        self.run_id = run_id or uuid4().hex
        self.seed_id = seed_id
        self.pillar = pillar
        self.ablation_mode = ablation_mode
        self.heartbeat_sec = heartbeat_sec
        self.snapshot_path = self.state_dir / f"{self.run_id}.json"
        self.journal_path = self.state_dir / f"{self.run_id}.jsonl"
        self._lock = threading.Lock()
        self._stop_event: asyncio.Event | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None

        now = utc_now_iso()
        self.state: dict[str, Any] = {
            "run_id": self.run_id,
            "seed_id": seed_id,
            "pillar": pillar,
            "ablation_mode": ablation_mode,
            "status": "running",
            "phase": "starting",
            "started_at": now,
            "heartbeat_at": now,
            "finished_at": None,
            "release_digest": None,
            "difficulty_profile": None,
            "calibration": None,
            "tokens_used": 0,
            "cost_usd": 0.0,
            "rework_rounds": 0,
            "executions": [],
            "stages": [],
            "events": [],
        }
        self.event("run_started", phase="starting")

    def _save_locked(self) -> None:
        self.state["heartbeat_at"] = utc_now_iso()
        atomic_write_json(self.snapshot_path, self.state, mode=0o600)

    def write_heartbeat(self) -> None:
        try:
            with self._lock:
                self._save_locked()
        except OSError:
            pass

    def event(self, kind: str, **fields: Any) -> None:
        safe: dict[str, Any] = {}
        for k, v in fields.items():
            safe[k] = redact_secrets(v)[:512] if isinstance(v, str) else v
        entry = {"at": utc_now_iso(), "event": kind, **safe}
        with self._lock:
            self.state["events"] = [*self.state["events"][-39:], entry]
            if "phase" in safe and isinstance(safe["phase"], str):
                self.state["phase"] = safe["phase"]
            try:
                fd = os.open(str(self.journal_path), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
                with os.fdopen(fd, "a", encoding="utf-8") as stream:
                    stream.write(json.dumps({"run_id": self.run_id, **entry}, ensure_ascii=False) + "\n")
                self._save_locked()
            except OSError:
                pass
        append_ops_event(self.loki_dir, self.run_id, self.pillar, entry)

    def start_execution(
        self,
        stage: str,
        *,
        sandbox: str = "e2b",
        rework_round: int = 0,
        calibration_round: int = 0,
    ) -> dict[str, Any]:
        with self._lock:
            idx = len(self.state["executions"]) + 1
            execution: dict[str, Any] = {
                "id": f"{idx:02d}-{stage}",
                "stage": stage,
                "sandbox": sandbox,
                "rework_round": int(rework_round),
                "calibration_round": int(calibration_round),
                "status": "running",
                "phase": stage,
                "started_at": utc_now_iso(),
                "finished_at": None,
                "duration_sec": None,
                "watchdog": "healthy",
                "probe": None,
                "last_progress_at": None,
                "last_signal": None,
                "tokens": 0,
                "cost_usd": 0.0,
                "trace_archived": False,
                "_t0": time.monotonic(),
            }
            self.state["executions"].append(execution)
        self.event(
            "execution_started",
            execution=execution["id"],
            stage=stage,
            phase=stage,
            rework_round=rework_round,
            calibration_round=calibration_round,
        )
        return execution

    def update_execution(self, execution: dict[str, Any], event_name: str, **fields: Any) -> None:
        with self._lock:
            for k, v in fields.items():
                if not k.startswith("_"):
                    execution[k] = v
        self.event(
            event_name,
            execution=execution["id"],
            stage=execution["stage"],
            **{k: v for k, v in fields.items() if not k.startswith("_")},
        )

    def finish_execution(
        self,
        execution: dict[str, Any],
        *,
        status: str,
        decision: str = "",
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        cost_usd: float = 0.0,
        trace_archived: bool = False,
        summary: str = "",
        mean_reward: float | None = None,
        rewards: list[float] | None = None,
        watchdog: str = "healthy",
    ) -> None:
        t0 = execution.pop("_t0", None)
        dur = round(time.monotonic() - t0, 3) if isinstance(t0, (int, float)) else 0.0
        toks = int(prompt_tokens) + int(completion_tokens)
        with self._lock:
            execution.update(
                status=status,
                finished_at=utc_now_iso(),
                duration_sec=dur,
                tokens=toks,
                cost_usd=round(float(cost_usd), 8),
                trace_archived=bool(trace_archived),
                watchdog=watchdog,
            )
            self.state["tokens_used"] = int(self.state.get("tokens_used", 0)) + toks
            self.state["cost_usd"] = round(float(self.state.get("cost_usd", 0.0)) + float(cost_usd), 8)
            stage_rec: dict[str, Any] = {
                "stage": execution["stage"],
                "state": decision or status,
                "rework_round": execution["rework_round"],
                "calibration_round": execution["calibration_round"],
                "duration_sec": dur,
                "summary": redact_secrets(summary)[:240] if summary else "",
            }
            if mean_reward is not None:
                stage_rec["mean_reward"] = mean_reward
            if rewards is not None:
                stage_rec["rewards"] = list(rewards)
            self.state["stages"].append(stage_rec)
        self.event(
            "execution_finished",
            execution=execution["id"],
            stage=execution["stage"],
            status=decision or status,
            duration_sec=dur,
            prompt_tokens=int(prompt_tokens),
            completion_tokens=int(completion_tokens),
            cost_usd=round(float(cost_usd), 8),
        )

    def finish(
        self,
        *,
        status: str,
        reason: str = "",
        release_digest: str | None = None,
        difficulty_profile: dict[str, Any] | None = None,
        calibration: dict[str, Any] | None = None,
        rework_rounds: int = 0,
    ) -> None:
        now_iso = utc_now_iso()
        closed_status = "failed" if status in {"failed", "error"} else "aborted"
        with self._lock:
            for ex in self.state.get("executions") or ():
                if isinstance(ex, dict) and ex.get("status") == "running":
                    t0 = ex.pop("_t0", None)
                    dur = round(time.monotonic() - t0, 3) if isinstance(t0, (int, float)) else 0.0
                    ex.update(
                        status=closed_status,
                        finished_at=now_iso,
                        duration_sec=dur,
                    )
            self.state.update(
                status=status,
                reason=redact_secrets(reason)[:512] if reason else "",
                finished_at=now_iso,
                release_digest=release_digest,
                rework_rounds=int(rework_rounds),
            )
            if difficulty_profile is not None:
                self.state["difficulty_profile"] = difficulty_profile
            if calibration is not None:
                self.state["calibration"] = calibration
        self.event("run_finished", status=status, phase="finished")

    async def _heartbeat_loop(self) -> None:
        assert self._stop_event is not None
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.heartbeat_sec)
            except asyncio.TimeoutError:
                self.write_heartbeat()

    async def start(self) -> None:
        if self._heartbeat_task is not None:
            return
        self._stop_event = asyncio.Event()
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        if self._heartbeat_task is not None:
            try:
                await asyncio.wait_for(self._heartbeat_task, timeout=2.0)
            except Exception:
                self._heartbeat_task.cancel()
            self._heartbeat_task = None
        self.write_heartbeat()


def load_run_snapshots(obs_root: Path, *, stale_sec: int = STALE_SEC) -> list[dict[str, Any]]:
    """Load run snapshots from <obs_root>/state/*.json, marking stale heartbeats as runner_stale."""
    state_dir = Path(obs_root) / "state"
    if not state_dir.is_dir():
        return []
    now = datetime.now(timezone.utc)
    runs: list[dict[str, Any]] = []
    for path in sorted(state_dir.glob("*.json")):
        if path.is_symlink():
            continue
        try:
            run = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(run, dict) or not run.get("run_id"):
                continue
            hb_raw = run.get("heartbeat_at")
            if isinstance(hb_raw, str) and run.get("status") == "running":
                hb_dt = datetime.fromisoformat(hb_raw.replace("Z", "+00:00"))
                if hb_dt.tzinfo is None:
                    hb_dt = hb_dt.replace(tzinfo=timezone.utc)
                if (now - hb_dt).total_seconds() > stale_sec:
                    run["status"] = "runner_stale"
            run.setdefault("executions", [])
            run.setdefault("stages", [])
            run.setdefault("events", [])
            runs.append(run)
        except (OSError, ValueError, TypeError):
            continue

    runs.sort(key=lambda r: (str(r.get("started_at", "")), str(r.get("run_id", ""))))
    groups: dict[str, list[dict[str, Any]]] = {}
    for run in runs:
        groups.setdefault(str(run.get("seed_id", "")), []).append(run)
    for group in groups.values():
        for idx, run in enumerate(group, 1):
            run["segment_index"] = idx

    runs.sort(key=lambda r: (str(r.get("started_at", "")), str(r.get("run_id", ""))), reverse=True)
    return runs
