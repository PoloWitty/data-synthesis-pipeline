"""Decoupled E2B batch control plane mirroring analysis_pipeline/controller.py.

Key guarantees:
- Live E2B metadata (`tg2e.role=control`, `tg2e.batch=<batch>`) is the sole arbitration
  authority against split-brain (never a stale local heartbeat).
- Idempotent create (`tg2e-control-<launch_id>`) with `creating` / `create_unknown` reconciliation.
- Kill-confirmed retirement: `down` polls `api.info()` up to KILL_CONFIRM_SEC (60s) before
  marking `phase="dead"` and permitting `--resume`.
- Zero long-lived HTTP driver stream: driver runs detached under remote `flock -n` with atomic
  exit marker; host polls every POLL_SEC (15s), renews SANDBOX_TIMEOUT lease every LEASE_SEC (120s),
  mirrors lightweight redacted state files, and can trigger periodic trace sync cycles.
"""

from __future__ import annotations

import asyncio
import json
import os
import posixpath
import re
import shlex
import stat
from contextlib import suppress
from pathlib import Path, PurePosixPath
from typing import Any, Awaitable, Callable, Protocol
from uuid import uuid4

from typedgraph2env.runtime.checkpoints import FileLock, atomic_write_bytes, atomic_write_json
from typedgraph2env.runtime.failures import classify_exception
from typedgraph2env.runtime.nfs_storage import NFS_RW_MOUNT_OPTIONS
from typedgraph2env.runtime.observe import redact_secrets, utc_now_iso

CONTROL_ROLE = "control"
CONTROL_DIR = "/tmp/tg2e-control"
STATE_SCHEMA = 1
POLL_SEC = 15
LEASE_SEC = 120
KILL_CONFIRM_SEC = 60
SANDBOX_TIMEOUT = 3600
DRIVER_COMMAND_TIMEOUT = 0
MIRROR_LIMIT = 8 * 1024 * 1024
MANIFEST_LIMIT = 4 * 1024 * 1024
MIN_FREE_MB = 256
WARN_FREE_MB = 1024

_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")
_LAUNCH_RE = re.compile(r"^[a-f0-9]{32}$")
_SANDBOX_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")
_SECRET_NAME_RE = re.compile(r"(?:API[_-]?KEY|AUTH|TOKEN|SECRET|PASSWORD|CREDENTIAL)", re.I)

ALLOWLISTED_ENV_KEYS: tuple[str, ...] = (
    "E2B_API_KEY",
    "E2B_API_URL",
    "E2B_DOMAIN",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_CUSTOM_HEADERS",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "X5_CLAUDE_MODEL",
    "TG2E_AUTHORING_MODEL",
    "TG2E_HACKCHECK_MODEL",
    "TG2E_ROLLOUT_MODEL",
    "TG2E_WORKER_TEMPLATE",
    "TG2E_SAMPLING_SEED",
    "TG2E_HARBOR_BIN",
    "TG2E_DOCKER_BASE_IMAGE",
    "TG2E_DOCKER_REGISTRY_MIRROR",
    "TG2E_PYPI_INDEX_URL",
    "TG2E_PYPI_TRUSTED_HOST",
    "TG2E_CA_BUNDLE",
    "X5_E2B_POOL",
    "SETA_HARBOR_BIN",
    "TG2E_NFS_SERVER",
    "TG2E_NFS_SOURCE",
    "TG2E_HANDOFF_NFS_ROOT",
    "LITELLM_LOCAL_MODEL_COST_MAP",
    "X5_MODEL_PRICES",
    "TG2E_MODEL_PRICES",
    "PYTHONUNBUFFERED",
)


class ControlError(RuntimeError):
    """Raised when a control plane action is unsafe or cannot be reconciled."""


class ControlBusy(ControlError):
    """Raised when another local launcher already owns this batch lock."""


def _validate_batch_name(batch: str) -> str:
    if not isinstance(batch, str) or not _NAME_RE.fullmatch(batch):
        raise ControlError("batch must be 1-80 safe ASCII characters")
    return batch


def _validate_abs_posix(value: str, label: str) -> str:
    if not isinstance(value, str) or not value.startswith("/"):
        raise ControlError(f"{label} must be an absolute path")
    if any(ord(ch) < 32 for ch in value) or "\\" in value:
        raise ControlError(f"{label} contains invalid characters")
    norm = posixpath.normpath(value)
    if norm == "/" or norm.startswith("//"):
        raise ControlError(f"{label} must be below /")
    return norm


def _collect_secret_values(env: dict[str, str]) -> tuple[str, ...]:
    vals: set[str] = set()
    for src in (os.environ, env):
        for key, val in src.items():
            if isinstance(val, str) and len(val) >= 6 and _SECRET_NAME_RE.search(key):
                vals.add(val)
    return tuple(sorted(vals, key=len, reverse=True))


def _contains_secret(text: str, secrets: tuple[str, ...]) -> bool:
    return any(sec in text for sec in secrets)


def _private_dir(path: Path) -> Path:
    path = Path(path).expanduser().absolute()
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.is_symlink() or not stat.S_ISDIR(path.lstat().st_mode):
        raise ControlError(f"Control directory must be a real directory: {path}")
    with suppress(OSError):
        os.chmod(str(path), 0o700)
    return path


def _state_path(workspace: Path, batch: str) -> Path:
    return _private_dir(Path(workspace) / "control") / f"{_validate_batch_name(batch)}.json"


def _load_state(path: Path, batch: str) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ControlError("Local control state is unreadable") from exc
    if (
        not isinstance(state, dict)
        or state.get("schema") != STATE_SCHEMA
        or state.get("batch") != batch
        or not _LAUNCH_RE.fullmatch(str(state.get("launch_id", "")))
        or (state.get("sandbox_id") is not None and not _SANDBOX_RE.fullmatch(str(state["sandbox_id"])))
    ):
        raise ControlError("Local control state schema is invalid")
    return state


def build_whitelisted_env(source: dict[str, str] | None = None) -> dict[str, str]:
    src = source if source is not None else dict(os.environ)
    env = {k: src[k] for k in ALLOWLISTED_ENV_KEYS if src.get(k)}
    env.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    env.setdefault("PYTHONUNBUFFERED", "1")
    return env


class ControlAPIProtocol(Protocol):
    async def info(self, sandbox_id: str) -> dict[str, Any] | None: ...
    async def find(self, batch: str) -> list[dict[str, Any]]: ...
    async def create(self, metadata: dict[str, str], launch_id: str) -> Any: ...
    async def connect(self, sandbox_id: str) -> Any: ...
    async def renew(self, sandbox_id: str) -> None: ...
    async def kill(self, sandbox_id: str) -> None: ...


class E2BControlAPI:
    """Lazy-imported E2B AsyncSandbox adapter for control sandbox arbitration."""

    def __init__(self, *, pool: str, template: str | None = None) -> None:
        self.template = template
        self.headers = {"X-E2B-Pool": pool}

    @staticmethod
    def _normalize(info: Any) -> dict[str, Any]:
        state = getattr(info.state, "value", info.state)
        return {
            "sandbox_id": str(info.sandbox_id),
            "state": str(state).lower(),
            "metadata": dict(getattr(info, "metadata", {}) or {}),
        }

    async def info(self, sandbox_id: str) -> dict[str, Any] | None:
        from e2b import AsyncSandbox

        try:
            res = await AsyncSandbox.get_info(sandbox_id, api_headers=self.headers, request_timeout=15)
            return self._normalize(res)
        except Exception as exc:
            if type(exc).__name__ == "SandboxNotFoundException":
                return None
            raise ControlError(f"Cannot verify control sandbox: {type(exc).__name__}") from exc

    async def find(self, batch: str) -> list[dict[str, Any]]:
        from e2b import AsyncSandbox
        from e2b.sandbox.sandbox_api import SandboxQuery

        try:
            page = AsyncSandbox.list(
                query=SandboxQuery(metadata={"tg2e.role": CONTROL_ROLE, "tg2e.batch": batch}),
                limit=50,
                api_headers=self.headers,
                request_timeout=20,
            )
            found: list[dict[str, Any]] = []
            while page.has_next:
                for item in await page.next_items():
                    found.append(self._normalize(item))
            return found
        except Exception as exc:
            raise ControlError(f"Cannot list control sandboxes: {type(exc).__name__}") from exc

    async def create(self, metadata: dict[str, str], launch_id: str) -> Any:
        from e2b import AsyncSandbox

        return await AsyncSandbox.create(
            template=self.template,
            timeout=SANDBOX_TIMEOUT,
            metadata=metadata,
            secure=True,
            api_headers=self.headers,
            idempotency_key=f"tg2e-control-{launch_id}",
        )

    async def connect(self, sandbox_id: str) -> Any:
        from e2b import AsyncSandbox

        return await AsyncSandbox.connect(sandbox_id, timeout=SANDBOX_TIMEOUT, api_headers=self.headers)

    async def renew(self, sandbox_id: str) -> None:
        from e2b import AsyncSandbox

        await AsyncSandbox.set_timeout(sandbox_id, SANDBOX_TIMEOUT, api_headers=self.headers)

    async def kill(self, sandbox_id: str) -> None:
        from e2b import AsyncSandbox

        await AsyncSandbox.kill(sandbox_id, api_headers=self.headers)


class BatchController:
    """Host-side supervisor managing one remote E2B control sandbox per batch."""

    def __init__(
        self,
        *,
        workspace: Path,
        batch: str,
        template: str,
        pool: str = "pilot",
        allow_production: bool = False,
        remote_workspace: str = "/workspace/tg2e-runs",
        remote_cwd: str = "/workspace/typedgraph2env",
        remote_python: str = "/opt/tg2e-python",
        sandbox_user: str = "user",
        manifest_path: Path | None = None,
        ablation_mode: str = "full",
        difficulty_tier: str | None = None,
        precomputed_graphs_dir: str | None = None,
        concurrency: int = 4,
        target_se: int | None = None,
        target_paper: int | None = None,
        nfs_source: str | None = None,
        nfs_mount_root: str = "/mnt/tg2e-nfs",
        environment: dict[str, str] | None = None,
        once: bool = False,
        resume: bool = False,
        api: ControlAPIProtocol | None = None,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        trace_sync_hook: Callable[[Any], Awaitable[Any]] | None = None,
        sync_traces_interval_sec: int = 0,
        poll_sec: float = POLL_SEC,
        lease_sec: float = LEASE_SEC,
        kill_confirm_sec: float = KILL_CONFIRM_SEC,
    ) -> None:
        self.workspace = Path(workspace).expanduser().absolute()
        self.batch = _validate_batch_name(batch)
        self.template = str(template)
        self.pool = str(pool)
        if self.pool == "production" and not allow_production:
            raise ControlError("--pool production requires --allow-production")
        if sandbox_user == "root" or not remote_python:
            raise ControlError("Control sandbox requires a non-root sandbox_user and valid remote_python")
        self.remote_workspace = _validate_abs_posix(remote_workspace, "remote_workspace")
        self.remote_cwd = _validate_abs_posix(remote_cwd, "remote_cwd")
        self.nfs_source = nfs_source
        self.nfs_mount_root = _validate_abs_posix(nfs_mount_root, "nfs_mount_root")
        self.remote_python = remote_python
        self.sandbox_user = sandbox_user
        self.ablation_mode = ablation_mode
        self.difficulty_tier = difficulty_tier.strip().lower() if difficulty_tier else None
        self.precomputed_graphs_dir = (
            _validate_abs_posix(precomputed_graphs_dir, "precomputed_graphs_dir")
            if precomputed_graphs_dir
            else None
        )
        self.concurrency = int(concurrency)
        self.target_se = int(target_se) if target_se is not None else None
        self.target_paper = int(target_paper) if target_paper is not None else None
        self.once = bool(once)
        self.resume = bool(resume)
        self.manifest_path: Path | None = None
        if manifest_path is not None:
            mp = Path(manifest_path).expanduser().absolute()
            if not mp.is_file() or mp.is_symlink():
                raise ControlError("--manifest must be a regular local JSONL file")
            self.manifest_path = mp

        self.environment = build_whitelisted_env(environment)
        self.environment.update({
            "TG2E_CONTROL_BATCH": self.batch,
            "TG2E_CONTROL_WORKSPACE": self.remote_workspace,
            "TG2E_CONTROL_POOL": self.pool,
            "X5_E2B_POOL": self.pool,
        })
        if self.nfs_source:
            self.environment["TG2E_NFS_SOURCE"] = self.nfs_source
            self.environment["TG2E_HANDOFF_NFS_ROOT"] = self.nfs_mount_root
        self.secrets = _collect_secret_values(self.environment)
        self.api: ControlAPIProtocol = api or E2BControlAPI(pool=self.pool, template=self.template)
        self.sleep = sleep
        self.trace_sync_hook = trace_sync_hook
        self.sync_traces_interval_sec = int(sync_traces_interval_sec)
        self.poll_sec = float(poll_sec)
        self.lease_sec = float(lease_sec)
        self.kill_confirm_sec = float(kill_confirm_sec)

        self.state_path = _state_path(self.workspace, self.batch)
        self.lock_path = self.state_path.with_suffix(".lock")
        self.control_dir = f"{CONTROL_DIR}/{self.batch}"
        self.remote_batch_dir = f"{self.remote_workspace}/batches/{self.batch}"
        self.remote_manifest = f"{self.remote_batch_dir}/manifest.jsonl"
        self.remote_lock = f"{self.control_dir}/driver.lock"
        self.remote_exit = f"{self.control_dir}/driver.exit"
        self.remote_log = f"{self.remote_batch_dir}/logs/control-driver.log"
        self.state: dict[str, Any] = {}

    def _new_state(self) -> dict[str, Any]:
        return {
            "schema": STATE_SCHEMA,
            "batch": self.batch,
            "launch_id": uuid4().hex,
            "sandbox_id": None,
            "phase": "new",
            "template": self.template,
            "pool": self.pool,
            "remote_workspace": self.remote_workspace,
            "remote_cwd": self.remote_cwd,
            "sandbox_user": self.sandbox_user,
            "nfs_mount_root": self.nfs_mount_root,
            "nfs_source": self.nfs_source,
            "created_at": utc_now_iso(),
            "driver_started_at": None,
            "driver_exit": None,
            "resume_pending": False,
            "launch_consumed": False,
        }

    def _save(self) -> None:
        encoded = json.dumps(self.state, sort_keys=True, ensure_ascii=False, indent=2) + "\n"
        if _contains_secret(encoded, self.secrets):
            raise ControlError("Refusing to write a credential into local control state")
        atomic_write_bytes(self.state_path, encoded.encode("utf-8"), mode=0o600)

    def _validate_state_config(self, state: dict[str, Any]) -> None:
        expected = {
            "template": self.template,
            "pool": self.pool,
            "remote_workspace": self.remote_workspace,
            "remote_cwd": self.remote_cwd,
            "sandbox_user": self.sandbox_user,
            "nfs_mount_root": self.nfs_mount_root,
            "nfs_source": self.nfs_source,
        }
        if any(state.get(k) != v for k, v in expected.items()):
            raise ControlError("Local control state disagrees with current launch configuration (config drift)")

    def _verify_metadata(self, info: dict[str, Any]) -> dict[str, Any]:
        md = info.get("metadata") or {}
        if md.get("tg2e.role") != CONTROL_ROLE or md.get("tg2e.batch") != self.batch:
            raise ControlError("Sandbox metadata does not identify this control batch")
        return md

    async def _run(
        self,
        sandbox: Any,
        command: str,
        *,
        user: str | None = None,
        timeout: int = 60,
        background: bool = False,
        envs: dict[str, str] | None = None,
    ) -> Any:
        try:
            return await sandbox.commands.run(
                command,
                user=user or self.sandbox_user,
                timeout=timeout,
                request_timeout=60 if background else timeout + 15,
                background=background,
                envs=envs,
            )
        except Exception as exc:
            if hasattr(exc, "exit_code"):
                return exc
            raise ControlError(f"Remote command failed: {type(exc).__name__}") from exc

    async def _mount_if_needed(self, sandbox: Any) -> None:
        if not self.nfs_source:
            return
        root = shlex.quote(self.nfs_mount_root)
        src = shlex.quote(self.nfs_source)
        opts = shlex.quote(NFS_RW_MOUNT_OPTIONS)
        res = await self._run(
            sandbox,
            f"set -eu; mkdir -p {root}; "
            f"if ! mountpoint -q {root}; then timeout -k 5 60 mount -t nfs -o {opts} {src} {root}; fi; "
            f'test "$(findmnt -rn -o SOURCE -T {root})" = {src}',
            user="root",
            timeout=90,
        )
        if getattr(res, "exit_code", 1) != 0:
            raise ControlError("Failed to mount NFS export read-write inside control sandbox")

    async def _prepare_remote(self, sandbox: Any) -> None:
        bdir = shlex.quote(self.remote_batch_dir)
        res = await self._run(
            sandbox,
            f"set -eu; mkdir -p {bdir}/logs {bdir}/observability/state {shlex.quote(self.control_dir)}",
            timeout=30,
        )
        if getattr(res, "exit_code", 1) != 0:
            raise ControlError("Failed to prepare remote batch workspace")
        if self.manifest_path is None:
            return
        data = self.manifest_path.read_bytes()
        if not data or len(data) > MANIFEST_LIMIT:
            raise ControlError("--manifest is empty or exceeds size limit")
        existing: bytes | None = None
        try:
            raw = await sandbox.files.read(self.remote_manifest, format="bytes", user=self.sandbox_user, request_timeout=30)
            existing = bytes(raw) if isinstance(raw, (bytes, bytearray)) else str(raw).encode("utf-8")
        except Exception as exc:
            if type(exc).__name__ not in ("FileNotFoundException", "FileNotFoundError"):
                raise ControlError(f"Cannot inspect remote manifest: {type(exc).__name__}") from exc
        if existing is not None and existing != data:
            raise ControlError("Remote manifest differs from local --manifest; use a new batch name")
        if existing is None:
            await sandbox.files.write(self.remote_manifest, data, user=self.sandbox_user, request_timeout=30)

    async def _preflight(self, sandbox: Any) -> None:
        res = await self._run(sandbox, "df -Pk / | awk 'NR==2 {print $4}'", timeout=15)
        lines = (getattr(res, "stdout", "") or "").strip().splitlines()
        try:
            free_kb = int(lines[-1])
        except (IndexError, ValueError):
            raise ControlError("Cannot read free disk space in control sandbox")
        if free_kb < MIN_FREE_MB * 1024:
            raise ControlError(f"Control sandbox disk critically low: {free_kb // 1024} MiB free")
        if free_kb < WARN_FREE_MB * 1024:
            print(f"[tg2e-control] warning: {free_kb // 1024} MiB free on control sandbox", flush=True)

    async def _probe(self, sandbox: Any) -> tuple[str, int | None]:
        res = await self._run(
            sandbox,
            f"mkdir -p {shlex.quote(self.control_dir)}; "
            f"if [ -f {shlex.quote(self.remote_exit)} ]; then "
            f"printf 'finished '; cat {shlex.quote(self.remote_exit)}; exit 0; fi; "
            f"{shlex.quote(self.remote_python)} -c 'import fcntl,os,sys\n"
            "fd=os.open(sys.argv[1],os.O_CREAT|os.O_RDWR,0o600)\n"
            "try: fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)\n"
            'except BlockingIOError: print("running")\n'
            f'else: print("idle")\' {shlex.quote(self.remote_lock)}',
            timeout=30,
        )
        parts = (getattr(res, "stdout", "") or "").strip().split()
        if getattr(res, "exit_code", 1) != 0 or not parts:
            raise ControlError("Cannot probe remote batch driver")
        if parts[0] == "finished" and len(parts) == 2 and parts[1].lstrip("-").isdigit():
            return "finished", int(parts[1])
        if parts[0] in {"running", "idle"}:
            return parts[0], None
        raise ControlError(f"Unknown remote driver probe response: {parts}")

    async def _start_driver(self, sandbox: Any) -> None:
        args = [
            "-m", "typedgraph2env", "batch",
            "--manifest", self.remote_manifest,
            "--run-dir", self.remote_batch_dir,
            "--ablation-mode", self.ablation_mode,
            "--concurrency", str(self.concurrency),
        ]
        if self.difficulty_tier is not None:
            args.extend(["--difficulty-tier", self.difficulty_tier])
        if self.precomputed_graphs_dir is not None:
            args.extend(["--precomputed-graphs-dir", self.precomputed_graphs_dir])
        if self.target_se is not None:
            args.extend(["--target-se", str(self.target_se)])
        if self.target_paper is not None:
            args.extend(["--target-paper", str(self.target_paper)])
        if self.resume or self.state.get("resume_pending"):
            args.append("--resume")
        cmd = (
            "set -u; umask 077; "
            f"mkdir -p {shlex.quote(self.control_dir)} {shlex.quote(posixpath.dirname(self.remote_log))}; "
            f"exec 9>{shlex.quote(self.remote_lock)}; "
            "flock -n 9 || { echo 'driver already running' >&2; exit 75; }; "
            f"rm -f {shlex.quote(self.remote_exit)}; cd {shlex.quote(self.remote_cwd)}; "
            f"{shlex.quote(self.remote_python)} " + " ".join(shlex.quote(a) for a in args)
            + f" >> {shlex.quote(self.remote_log)} 2>&1; rc=$?; "
            f"printf '%s\\n' \"$rc\" > {shlex.quote(self.remote_exit)}.tmp && "
            f"mv -f {shlex.quote(self.remote_exit)}.tmp {shlex.quote(self.remote_exit)}; exit \"$rc\""
        )
        if _contains_secret(cmd, self.secrets):
            raise ControlError("Refusing to start remote driver with a credential in argv")
        self.state["driver_started_at"] = utc_now_iso()
        self.state["phase"] = "running"
        self._save()
        await self._run(sandbox, cmd, timeout=DRIVER_COMMAND_TIMEOUT, background=True, envs=self.environment)
        self.state["resume_pending"] = False
        self._save()

    async def _retire(self, sandbox_id: str) -> None:
        info = await self.api.info(sandbox_id)
        if info is not None:
            self._verify_metadata(info)
            await self.api.kill(sandbox_id)
        deadline = asyncio.get_running_loop().time() + self.kill_confirm_sec
        while await self.api.info(sandbox_id) is not None:
            if asyncio.get_running_loop().time() >= deadline:
                raise ControlError(f"Old control sandbox {sandbox_id} still present after kill confirmation timeout")
            await self.sleep(2.0)

    async def _resolve(self) -> tuple[Any, bool]:
        state = _load_state(self.state_path, self.batch)
        if state is not None:
            if self.resume and state.get("phase") in {"dead", "finished"}:
                state["template"] = self.template
            self._validate_state_config(state)
            self.state = state

        if state and state.get("sandbox_id"):
            info = await self.api.info(state["sandbox_id"])
            if info is None:
                state.update(sandbox_id=None, phase="dead")
                self._save()
            elif info["state"] == "running":
                if self.resume:
                    raise ControlError("--resume is allowed only after old sandbox is confirmed dead")
                self._verify_metadata(info)
                live = [i for i in await self.api.find(self.batch) if i["state"] == "running"]
                if len(live) != 1 or live[0]["sandbox_id"] != state["sandbox_id"]:
                    raise ControlError("Multiple or conflicting live control sandboxes exist for this batch")
                return await self.api.connect(state["sandbox_id"]), True
            else:
                raise ControlError(f"Control sandbox is {info['state']}; run down, then up --resume")

        resume = self.resume or bool(state and state.get("resume_pending"))
        if self.resume and (state is None or state.get("phase") not in {"dead", "finished", "creating", "create_unknown"}):
            raise ControlError("--resume requires a prior retired/unknown control sandbox")

        found = await self.api.find(self.batch)
        running = [i for i in found if i["state"] == "running"]
        if len(running) > 1:
            raise ControlError("Multiple live control sandboxes exist for this batch (split-brain detected)")
        if running:
            item = running[0]
            md = self._verify_metadata(item)
            if (
                state
                and state.get("phase") not in {"new", "creating", "create_unknown"}
                and md.get("tg2e.launch") not in (None, state["launch_id"])
            ):
                raise ControlError("Live control sandbox launch_id disagrees with local state")
            self.state = state or self._new_state()
            self.state.update(sandbox_id=item["sandbox_id"], phase="running", launch_consumed=True)
            if _LAUNCH_RE.fullmatch(str(md.get("tg2e.launch", ""))):
                self.state["launch_id"] = md["tg2e.launch"]
            self._save()
            return await self.api.connect(item["sandbox_id"]), True

        if any(i["state"] != "running" for i in found):
            raise ControlError("A non-running control sandbox exists; run down first")
        if state and state.get("phase") == "finished" and not resume:
            raise ControlError("Batch already finished; use --resume to rerun")
        if state and state.get("driver_started_at") and not resume:
            raise ControlError("Previous control sandbox is gone; use --resume")

        self.state = state or self._new_state()
        if self.state.get("launch_consumed") or self.state.get("phase") in {"dead", "finished"}:
            self.state.update(launch_id=uuid4().hex, launch_consumed=False)
            if resume:
                self.state.update(resume_pending=True, driver_started_at=None, driver_exit=None)
        self.state.update(sandbox_id=None, phase="creating")
        self._save()

        metadata = {
            "tg2e.role": CONTROL_ROLE,
            "tg2e.batch": self.batch,
            "tg2e.launch": self.state["launch_id"],
            "tg2e.template": self.template,
            "tg2e.pool": self.pool,
        }
        try:
            sandbox = await self.api.create(metadata, self.state["launch_id"])
        except Exception as exc:
            self.state["phase"] = "create_unknown"
            self._save()
            raise ControlError("Sandbox creation unconfirmed; rerun up to reconcile by live metadata") from exc
        self.state.update(sandbox_id=sandbox.sandbox_id, phase="running", launch_consumed=True)
        self._save()
        return sandbox, False

    async def _mirror(self, sandbox: Any) -> int:
        local_batch = _private_dir(self.workspace / "batches" / self.batch)
        _private_dir(local_batch / "observability" / "state")
        bdir = shlex.quote(self.remote_batch_dir)
        res = await self._run(
            sandbox,
            f"{{ find {bdir}/observability/state -maxdepth 1 -type f \\( -name '*.json' -o -name '*.jsonl' \\) 2>/dev/null || true; "
            f"for f in cost_ledger.json summary.json plan.json; do [ -f {bdir}/$f ] && echo {bdir}/$f || true; done; }} | sort -u",
            timeout=60,
        )
        mirrored = 0
        for remote in (getattr(res, "stdout", "") or "").splitlines():
            remote = remote.strip()
            if not remote.startswith(self.remote_batch_dir + "/"):
                continue
            rel = PurePosixPath(remote[len(self.remote_batch_dir) + 1 :])
            if rel.is_absolute() or any(p in ("", ".", "..") for p in rel.parts):
                continue
            try:
                raw = await sandbox.files.read(remote, format="bytes", user=self.sandbox_user, request_timeout=60)
            except Exception:
                continue
            data = bytes(raw) if isinstance(raw, (bytes, bytearray)) else str(raw).encode("utf-8")
            if len(data) > MIRROR_LIMIT:
                continue
            redacted = redact_secrets(data.decode("utf-8", errors="replace"), self.secrets).encode("utf-8")
            dst = local_batch.joinpath(*rel.parts)
            try:
                if dst.read_bytes() == redacted:
                    continue
            except OSError:
                pass
            atomic_write_bytes(dst, redacted, mode=0o600)
            mirrored += 1
        return mirrored

    async def _finish(self, sandbox: Any, exit_code: int) -> int:
        await self._mirror(sandbox)
        if self.trace_sync_hook is not None:
            with suppress(Exception):
                await self.trace_sync_hook(sandbox)
        await self._retire(str(self.state["sandbox_id"]))
        self.state.update(
            sandbox_id=None,
            phase="finished",
            driver_exit=exit_code,
            resume_pending=False,
            finished_at=utc_now_iso(),
        )
        self._save()
        return exit_code

    async def up(self) -> int:
        try:
            lock_cm = FileLock(self.lock_path, non_blocking=True)
            lock_cm.__enter__()
        except BlockingIOError as exc:
            raise ControlBusy(f"Batch {self.batch} already has an active local launcher") from exc
        try:
            state = _load_state(self.state_path, self.batch)
            if state and state.get("phase") == "finished" and not self.resume:
                return int(state.get("driver_exit") or 0)
            sandbox, _adopted = await self._resolve()
            await self._mount_if_needed(sandbox)
            await self._prepare_remote(sandbox)
            await self._preflight(sandbox)
            status, code = await self._probe(sandbox)
            if status == "running":
                self.state["driver_started_at"] = self.state.get("driver_started_at") or utc_now_iso()
                self.state["resume_pending"] = False
                self._save()
            elif status == "finished":
                self.state["driver_exit"] = code
                self._save()
                return await self._finish(sandbox, int(code or 0))
            elif self.state.get("driver_started_at"):
                raise ControlError("Driver stopped without an exit marker; run down, then up --resume")
            else:
                await self._start_driver(sandbox)

            await self._mirror(sandbox)
            if self.once:
                return 0

            loop = asyncio.get_running_loop()
            last_lease = loop.time()
            last_sync = loop.time()
            consecutive_poll_errors = 0
            while True:
                await self.sleep(self.poll_sec)
                try:
                    status, code = await self._probe(sandbox)
                    if status == "finished":
                        self.state["driver_exit"] = code
                        self._save()
                        return await self._finish(sandbox, int(code or 0))
                    if status == "idle":
                        raise ControlError("Driver stopped without an exit marker; run down, then up --resume")
                    now = loop.time()
                    if now - last_lease >= self.lease_sec:
                        await self.api.renew(str(self.state["sandbox_id"]))
                        last_lease = now
                    await self._mirror(sandbox)
                    if (
                        self.trace_sync_hook is not None
                        and self.sync_traces_interval_sec > 0
                        and (now - last_sync) >= self.sync_traces_interval_sec
                    ):
                        with suppress(Exception):
                            await self.trace_sync_hook(sandbox)
                        last_sync = now
                    consecutive_poll_errors = 0
                except ControlError as exc:
                    cause = exc.__cause__
                    retryable = False
                    if cause is not None:
                        retryable, _cat = classify_exception(cause)
                        if not retryable and type(cause).__name__ in {
                            "SandboxNotRunningException",
                            "ConnectError",
                            "SandboxException",
                        }:
                            with suppress(Exception):
                                live = await self.api.find(self.batch)
                                if any(
                                    item.get("sandbox_id") == self.state.get("sandbox_id")
                                    and item.get("state") == "running"
                                    for item in live
                                ):
                                    retryable = True
                    consecutive_poll_errors += 1
                    if not retryable or consecutive_poll_errors > 10:
                        raise
                    print(
                        json.dumps({
                            "ts": utc_now_iso(),
                            "event": "control_poll_retry",
                            "attempt": consecutive_poll_errors,
                            "error": type(cause or exc).__name__,
                            "message": redact_secrets(str(cause or exc)),
                        }),
                        flush=True,
                    )
                    with suppress(Exception):
                        sandbox = await self.api.connect(str(self.state["sandbox_id"]))
                except Exception as exc:
                    retryable, _cat = classify_exception(exc)
                    consecutive_poll_errors += 1
                    if not retryable or consecutive_poll_errors > 10:
                        raise
                    print(
                        json.dumps({
                            "ts": utc_now_iso(),
                            "event": "control_poll_retry",
                            "attempt": consecutive_poll_errors,
                            "error": type(exc).__name__,
                            "message": redact_secrets(str(exc)),
                        }),
                        flush=True,
                    )
                    with suppress(Exception):
                        sandbox = await self.api.connect(str(self.state["sandbox_id"]))
        finally:
            lock_cm.__exit__(None, None, None)

    async def status(self) -> dict[str, Any]:
        state = _load_state(self.state_path, self.batch)
        found = await self.api.find(self.batch)
        summary_path = self.workspace / "batches" / self.batch / "summary.json"
        summary = None
        if summary_path.is_file():
            with suppress(OSError, ValueError):
                summary = json.loads(summary_path.read_text(encoding="utf-8"))
        return {
            "batch": self.batch,
            "local_state": state,
            "live_sandboxes": found,
            "summary": summary,
        }

    async def down(self) -> dict[str, Any]:
        try:
            lock_cm = FileLock(self.lock_path, non_blocking=True)
            lock_cm.__enter__()
        except BlockingIOError as exc:
            raise ControlBusy(f"Batch {self.batch} already has an active local launcher") from exc
        try:
            state = _load_state(self.state_path, self.batch)
            ids = [state["sandbox_id"]] if state and state.get("sandbox_id") else []
            if not ids:
                found = await self.api.find(self.batch)
                ids = [i["sandbox_id"] for i in found if i["state"] in {"running", "paused"}]
            if len(ids) > 1:
                raise ControlError("Refusing to stop multiple live control sandboxes")
            if not ids:
                if state and state.get("phase") in {"creating", "create_unknown"}:
                    return {"stopped": [], "unconfirmed": True}
                return {"stopped": [], "already_absent": True}
            sid = ids[0]
            await self._retire(sid)
            if state is not None:
                state.update(sandbox_id=None, phase="dead", stopped_at=utc_now_iso())
                self.state = state
                self._save()
            return {"stopped": [sid], "confirmed_absent": True}
        finally:
            lock_cm.__exit__(None, None, None)
