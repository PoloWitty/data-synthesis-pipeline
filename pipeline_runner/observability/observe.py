"""Private local state and structured events for X5."""

import asyncio
import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from .ops_log import append_event

DEFAULT_ROOT = Path(".x5-observability")
HEARTBEAT_SEC = 5
STALE_SEC = 30


def now():
    return datetime.now(UTC).isoformat()


def write_atomic(path, data):
    tmp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            stream.write(data)
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def private_root(root):
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    if root.is_symlink() or root.stat().st_uid != os.getuid() or root.stat().st_mode & 0o077:
        raise ValueError("Observability directory must be private (owned by you, mode 0700)")
    return root.resolve()


class RunObserver:
    def __init__(self, root, capability, paper_id):
        self.root = private_root(root)
        self.id = uuid4().hex
        state_dir = self.root / "state"
        state_dir.mkdir(exist_ok=True, mode=0o700)
        self.snapshot = state_dir / f"{self.id}.json"
        self.journal = state_dir / f"{self.id}.jsonl"
        self.state = {
            "run_id": self.id, "capability": capability, "paper_id": paper_id,
            "status": "running", "phase": "starting", "started_at": now(),
            "executions": [], "events": [],
        }
        self.current = None
        self.event("run_started")

    def _save(self):
        self.state["heartbeat_at"] = now()
        write_atomic(self.snapshot, json.dumps(self.state, ensure_ascii=False))

    @classmethod
    def load(cls, root, run_id):
        """Reopen an existing run so a recovered stage can continue it."""
        if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", run_id):
            raise ValueError("Invalid observability run id")
        self = cls.__new__(cls)
        self.root = private_root(root)
        self.id = run_id
        state_dir = self.root / "state"
        self.snapshot = state_dir / f"{run_id}.json"
        self.journal = state_dir / f"{run_id}.jsonl"
        self.state = json.loads(self.snapshot.read_text(encoding="utf-8"))
        if self.state.get("run_id") != run_id:
            raise ValueError("Observability snapshot does not match the run id")
        self.state.setdefault("executions", [])
        self.state.setdefault("events", [])
        self.current = None
        return self

    def event(self, kind, **fields):
        event = {"at": now(), "event": kind, **fields}
        self.state["events"] = [*self.state["events"][-39:], event]
        if phase := fields.get("phase"):
            self.state["phase"] = phase
        try:
            with os.fdopen(os.open(self.journal, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600), "a") as stream:
                stream.write(json.dumps({"run_id": self.id, **event}, ensure_ascii=False) + "\n")
            self._save()
        except OSError:
            # Observability I/O must not change qualification, retry or release.
            pass
        try:
            append_event(self.root / "loki", self.id, self.state["capability"], event)
        except OSError:
            # Independent of both the dashboard and collector availability.
            pass

    async def heartbeat(self):
        while True:
            await asyncio.sleep(HEARTBEAT_SEC)
            try:
                self._save()
            except OSError:
                pass

    def start(self, role, sandbox, outer, inner):
        execution = {
            "id": f"{len(self.state['executions']) + 1:02d}-{role}",
            "stage": role, "sandbox": sandbox, "outer": outer, "inner": inner,
            "started_at": now(), "status": "running", "phase": "staging_inputs",
        }
        self.current = execution
        self.state["executions"].append(execution)
        self.event("execution_started", execution=execution["id"], stage=role, sandbox=sandbox,
                   outer=outer, inner=inner, phase="staging_inputs")
        return execution

    def update(self, execution, event, **fields):
        execution.update(fields)
        self.event(event, execution=execution["id"], stage=execution["stage"],
                   sandbox=execution["sandbox"], outer=execution["outer"], inner=execution["inner"], **fields)

    def decision(self, state):
        if self.current:
            self.update(self.current, "stage_decision", decision=state)

    def finish(self, status, reason, digest=None, *, infrastructure_status=None, calibration=None):
        self.state.update(status=status, reason=reason, finished_at=now(), package_sha256=digest,
                           infrastructure_status=infrastructure_status)
        if calibration is not None:
            self.state["calibration"] = calibration
        self.event("run_finished", status=status, reason=reason, phase="finished",
                   infrastructure_status=infrastructure_status)
