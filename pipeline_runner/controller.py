"""Launch one NFS-backed X5 batch in an E2B control sandbox.

The prebuilt control template supplies the repo, Python, Harbor and a non-root
UID-1000 account.  Every start mounts the project NFS export as root (templates
do not preserve mounts), then runs the batch driver as that account.  The local
mirror contains only observability state snapshots, batch status and stage
events.

A per-batch local flock covers launch/attach/teardown.  Live E2B metadata, never
a local heartbeat, decides takeover.  A lost create reply is recorded and
reconciled by metadata and idempotency key.  --resume is accepted only after the
old sandbox is confirmed absent and is forwarded to the driver.  Credentials go
only through the remote environment, never argv or local state.  Backend stage
archive transfer stays in the runner's handoff path.
"""

import argparse
import asyncio
import fcntl
import json
import os
import posixpath
import re
import shlex
import stat
import sys
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from uuid import uuid4

from .backends.handoff_nfs import MOUNT_OPTIONS as HANDOFF_OPTIONS
from .backends.scratch_nfs import NFS_SOURCE
from .runtime.env_file import load_env_file

CONTROL_UID = 1000
CONTROL_ROLE = "control"
SCRATCH_NAMESPACE = "x5-controller-scratch-v1"
MOUNT_OPTIONS = "rw," + HANDOFF_OPTIONS
STATE_SCHEMA = 1
POLL_SEC, LEASE_SEC, KILL_CONFIRM_SEC = 15, 120, 60
SANDBOX_TIMEOUT = 3600
DRIVER_COMMAND_TIMEOUT = 36000
MIRROR_LIMIT = 8 * 1024 * 1024
CATALOG_LIMIT = 1024 * 1024
MIN_FREE_MB = 256
WARN_FREE_MB = 1024
WORKER_ROLES = ("build", "hackCheck")
CONTROL_DIR = "/tmp/x5-control"
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
LAUNCH = re.compile(r"[a-f0-9]{32}")
SANDBOX = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
SECRET_NAME = re.compile(r"(?:API[_-]?KEY|AUTH|TOKEN|SECRET|PASSWORD|CREDENTIAL)", re.I)
ENV_KEYS = (
    "E2B_API_KEY", "E2B_API_URL", "E2B_DOMAIN", "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "CLAUDE_CODE_OAUTH_TOKEN",
    "X5_VERIFIER_AUTH_TOKEN", "X5_VERIFIER_BASE_URL", "X5_VERIFIER_MODEL",
    "X5_CLAUDE_MODEL", "X5_E2B_TEMPLATE_ID", "X5_ROLLOUT_BASE_TEMPLATE",
    "X5_ROLLOUT_MODEL", "X5_PIPELINE_SKILLS_DIR", "X5_MODEL_PRICES",
    "X5_NFS_SERVER", "X5_NFS_EXPORT",
    "X5_DOCKER_BASE_IMAGE", "X5_PYPI_INDEX_URL", "X5_PYPI_TRUSTED_HOST",
    "X5_MIRROR_CA_SOURCE", "X5_MIRROR_CA_TARGET",
    "X5_CHECKPOINT_BATCH", "X5_SCRATCH_BATCH",
    "LITELLM_LOCAL_MODEL_COST_MAP", "PYTHONUNBUFFERED",
)
# The host launcher may need SSL_CERT_FILE for its own E2B/model calls, but
# that host path usually does not exist inside the control sandbox. The
# sandbox system CA is used by default; pass --remote-ssl-cert-file when a
# deployment's sandbox needs an explicit bundle.
SECRETS = tuple(sorted({
    value for key, value in os.environ.items()
    if isinstance(value, str) and len(value) >= 6 and SECRET_NAME.search(key)
}, key=len, reverse=True))


class ControlError(RuntimeError):
    """The request is unsafe or cannot be reconciled."""


class ControlBusy(ControlError):
    """Another local launcher owns this batch."""


def _now():
    return datetime.now(UTC).isoformat(timespec="seconds")


def _batch(value):
    if not isinstance(value, str) or not NAME.fullmatch(value):
        raise ControlError("batch must be 1-80 safe ASCII characters")
    return value


def _path(value, label):
    if not isinstance(value, str) or not value.startswith("/"):
        raise ControlError(f"{label} must be an absolute path")
    if any(ord(ch) < 32 for ch in value) or "\\" in value:
        raise ControlError(f"{label} contains invalid characters")
    value = posixpath.normpath(value)
    if value == "/" or value.startswith("//"):
        raise ControlError(f"{label} must be below /")
    return value


def _under(value, root):
    return (PurePosixPath(value) != PurePosixPath(root)
            and PurePosixPath(value).is_relative_to(PurePosixPath(root)))


def _redact(text, values=SECRETS):
    if isinstance(text, (bytes, bytearray)):
        for value in values:
            text = bytes(text).replace(
                value.encode("utf-8", "surrogateescape"), b"[redacted]")
        return bytes(text)
    for value in values:
        text = text.replace(value, "[redacted]")
    return text


def _private_dir(path):
    path = Path(path).expanduser().absolute()
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if (path.is_symlink() or path.resolve() != path
            or not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
            or info.st_mode & 0o077):
        raise ControlError("Directory must be private, owned by you, and not a symlink")
    return path


def _state_path(workspace, batch):
    return _private_dir(Path(workspace) / "control") / f"{_batch(batch)}.json"


def _atomic_write(path, data):
    path = Path(path)
    _private_dir(path.parent)
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            fd = None
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if fd is not None:
            os.close(fd)
        temporary.unlink(missing_ok=True)


def _load_state(path, batch):
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise ControlError("Local control state is unreadable; inspect it") from exc
    if (not isinstance(state, dict) or state.get("schema") != STATE_SCHEMA
            or state.get("batch") != batch
            or not LAUNCH.fullmatch(str(state.get("launch_id", "")))
            or (state.get("sandbox_id") is not None
                and not SANDBOX.fullmatch(str(state["sandbox_id"])))):
        raise ControlError("Local control state is invalid")
    return state


@contextmanager
def _lock(workspace, batch):
    path = _state_path(workspace, batch).with_suffix(".lock")
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ControlError("Batch lock must be a regular file")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ControlBusy(f"Batch {batch} already has an active local launcher") from exc
        yield
    finally:
        os.close(fd)


def _environment(handoff):
    env = {key: os.environ[key] for key in ENV_KEYS if os.environ.get(key)}
    env["X5_HANDOFF_NFS_ROOT"] = handoff
    env.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    env.setdefault("PYTHONUNBUFFERED", "1")
    return env


class E2B:
    """Minimal E2B adapter; tests replace this object."""

    def __init__(self, *, pool, template=None):
        self.template, self.headers = template, {"X-E2B-Pool": pool}

    @staticmethod
    def _item(info):
        state = getattr(info.state, "value", info.state)
        return {"sandbox_id": info.sandbox_id, "state": str(state).lower(),
                "metadata": dict(getattr(info, "metadata", {}) or {})}

    async def info(self, sandbox_id):
        from e2b import AsyncSandbox
        try:
            return self._item(await AsyncSandbox.get_info(
                sandbox_id, api_headers=self.headers, request_timeout=15))
        except Exception as exc:
            if type(exc).__name__ == "SandboxNotFoundException":
                return None
            raise ControlError(f"Cannot verify sandbox: {type(exc).__name__}") from exc

    async def find(self, batch):
        from e2b import AsyncSandbox
        from e2b.sandbox.sandbox_api import SandboxQuery
        try:
            page = AsyncSandbox.list(
                query=SandboxQuery(metadata={"x5.role": CONTROL_ROLE, "x5.batch": batch}),
                limit=50, api_headers=self.headers, request_timeout=20)
            found = []
            while page.has_next:
                found.extend(self._item(item) for item in await page.next_items())
            return found
        except Exception as exc:
            raise ControlError(f"Cannot list sandboxes: {type(exc).__name__}") from exc

    async def find_workers(self, batch, run_id=None):
        from e2b import AsyncSandbox
        from e2b.sandbox.sandbox_api import SandboxQuery
        metadata = {"x5.batch": batch}
        if run_id:
            metadata["x5.run"] = run_id
        try:
            page = AsyncSandbox.list(
                query=SandboxQuery(metadata=metadata),
                limit=50, api_headers=self.headers, request_timeout=20)
            found = []
            while page.has_next:
                for item in await page.next_items():
                    entry = self._item(item)
                    if entry["metadata"].get("x5.role") in WORKER_ROLES:
                        found.append(entry)
            return found
        except Exception as exc:
            raise ControlError(f"Cannot list worker sandboxes: {type(exc).__name__}") from exc

    async def create(self, metadata, launch_id):
        from e2b import AsyncSandbox
        try:
            return await AsyncSandbox.create(
                template=self.template, timeout=SANDBOX_TIMEOUT, metadata=metadata, secure=True,
                api_headers=self.headers, idempotency_key=f"x5-control-{launch_id}")
        except Exception as exc:
            message = str(exc)
            if "does not exist for template" in message and "tag" in message:
                raise ControlError(
                    f"Template {self.template} is not available in the "
                    f"{self.headers.get('X-E2B-Pool')} pool; build and run it in the same pool"
                ) from exc
            raise

    async def connect(self, sandbox_id):
        from e2b import AsyncSandbox
        try:
            return await AsyncSandbox.connect(sandbox_id, timeout=SANDBOX_TIMEOUT,
                                              api_headers=self.headers)
        except Exception as exc:
            raise ControlError(f"Cannot connect to sandbox: {type(exc).__name__}") from exc

    async def renew(self, sandbox_id):
        from e2b import AsyncSandbox
        try:
            await AsyncSandbox.set_timeout(sandbox_id, SANDBOX_TIMEOUT,
                                           api_headers=self.headers)
        except Exception as exc:
            raise ControlError(f"Cannot renew sandbox: {type(exc).__name__}") from exc

    async def kill(self, sandbox_id):
        from e2b import AsyncSandbox
        try:
            return await AsyncSandbox.kill(sandbox_id, api_headers=self.headers)
        except Exception as exc:
            raise ControlError(f"Cannot kill sandbox: {type(exc).__name__}") from exc


class Controller:
    def __init__(self, *, workspace, batch, template, pool, remote_workspace,
                 remote_cwd, driver, driver_args=(), handoff_nfs_root="/mnt/x5-nfs",
                 sandbox_user="user", remote_python="python3", papers_catalog=None,
                 environment, once=False, resume=False, api=None, sleep=asyncio.sleep):
        self.workspace = Path(workspace).expanduser().absolute()
        self.batch, self.template, self.pool = _batch(batch), template, pool
        self.remote_workspace = _path(remote_workspace, "remote workspace")
        self.remote_cwd = _path(remote_cwd, "remote working directory")
        self.driver = _path(driver, "remote driver")
        self.handoff = _path(handoff_nfs_root, "handoff NFS root")
        if not _under(self.remote_workspace, self.handoff):
            raise ControlError("The remote workspace must be below --handoff-nfs-root")
        if sandbox_user == "root" or not remote_python:
            raise ControlError("Use a non-root account and a valid --remote-python")
        self.sandbox_user, self.remote_python = sandbox_user, remote_python
        self.driver_args = tuple(str(arg) for arg in driver_args)
        self.papers_catalog = None
        if papers_catalog is not None:
            catalog = Path(papers_catalog).expanduser().absolute()
            if not catalog.is_file() or catalog.is_symlink():
                raise ControlError("--papers must name a regular local JSON catalog")
            self.papers_catalog = catalog
        self.once, self.resume = once, resume
        self.api = api or E2B(pool=pool, template=template)
        self.sleep = sleep
        self.environment = dict(environment)
        self.environment.update({
            "X5_HANDOFF_NFS_ROOT": self.handoff,
            "X5_CONTROL_BATCH": self.batch,
            "X5_CONTROL_WORKSPACE": self.remote_workspace,
            "X5_CONTROL_BATCH_DIR": f"{self.remote_workspace}/batches/{self.batch}",
            "X5_CONTROL_POOL": self.pool,
        })
        self.environment.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
        self.environment.setdefault("PYTHONUNBUFFERED", "1")
        self.secrets = tuple(sorted(
            set(SECRETS) | {value for key, value in self.environment.items()
                            if isinstance(value, str) and len(value) >= 6
                            and SECRET_NAME.search(key)}, key=len, reverse=True))
        self.state_path = _state_path(self.workspace, self.batch)
        self.control = f"{CONTROL_DIR}/{self.batch}"
        self.remote_batch = f"{self.remote_workspace}/batches/{self.batch}"
        self.remote_papers = f"{self.remote_workspace}/papers/{self.batch}.json"
        self.lock_path = f"{self.control}/driver.lock"
        self.exit_path = f"{self.control}/driver.exit"
        self.log_path = f"{self.remote_batch}/logs/control-driver.log"

    def _save(self):
        data = json.dumps(self.state, sort_keys=True, ensure_ascii=False)
        if any(value in data for value in self.secrets):
            raise ControlError("Refusing to write a credential into local state")
        _atomic_write(self.state_path, data.encode("utf-8"))

    def _new_state(self):
        return {
            "schema": STATE_SCHEMA, "batch": self.batch, "launch_id": uuid4().hex,
            "sandbox_id": None, "phase": "new", "template": self.template,
            "pool": self.pool, "remote_workspace": self.remote_workspace,
            "remote_cwd": self.remote_cwd, "driver": self.driver,
            "handoff_nfs_root": self.handoff, "sandbox_user": self.sandbox_user,
            "created_at": _now(), "driver_started_at": None, "driver_exit": None,
            "resume_pending": False, "launch_consumed": False,
        }

    def _validate(self, state):
        expected = {
            "template": self.template, "pool": self.pool,
            "remote_workspace": self.remote_workspace, "remote_cwd": self.remote_cwd,
            "driver": self.driver, "handoff_nfs_root": self.handoff,
            "sandbox_user": self.sandbox_user,
        }
        if any(state.get(key) != value for key, value in expected.items()):
            raise ControlError("Local state disagrees with this launch")

    def _metadata(self, info):
        metadata = info.get("metadata") or {}
        if metadata.get("x5.role") != CONTROL_ROLE or metadata.get("x5.batch") != self.batch:
            raise ControlError("Sandbox metadata does not identify this batch")
        return metadata

    async def _run(self, sandbox, command, *, user=None, timeout=60, background=False,
                   envs=None):
        try:
            return await sandbox.commands.run(
                command, user=user or self.sandbox_user, timeout=timeout,
                request_timeout=60 if background else timeout + 15,
                background=background, envs=envs)
        except Exception as exc:
            if hasattr(exc, "exit_code"):
                return exc
            raise ControlError(f"Remote command failed: {type(exc).__name__}") from exc

    async def _mount(self, sandbox):
        root = shlex.quote(self.handoff)
        result = await self._run(sandbox, (
            "set -eu; "
            f"mkdir -p {root}; "
            f"if ! mountpoint -q {root}; then timeout -k 5 60 mount -t nfs "
            f"-o {shlex.quote(MOUNT_OPTIONS)} {shlex.quote(NFS_SOURCE)} {root}; fi; "
            f"findmnt -rn -T {root} -o SOURCE,FSTYPE,OPTIONS"), user="root", timeout=90)
        fields = (result.stdout or "").strip().split(None, 2)
        if (getattr(result, "exit_code", 1) != 0 or len(fields) < 2
                or fields[0] != NFS_SOURCE or fields[1] not in ("nfs", "nfs4")
                or "rw" not in (fields[2] if len(fields) > 2 else "").split(",")):
            raise ControlError("Could not mount the project NFS export read-write")

    async def _prepare(self, sandbox):
        """Create the remote batch workspace and seed the approved catalog."""
        ws, batch = map(shlex.quote, (
            self.remote_workspace, self.remote_batch,
        ))
        result = await self._run(sandbox, (
            "set -eu; "
            f"install -d -o {CONTROL_UID} -g {CONTROL_UID} -m 0700 "
            f"{ws} {ws}/papers {ws}/batches {batch}; "
            f"chown {CONTROL_UID}:{CONTROL_UID} {ws} {ws}/papers {ws}/batches {batch}"),
            user="root", timeout=30)
        if getattr(result, "exit_code", 1) != 0:
            raise ControlError("Cannot prepare the remote batch workspace")
        if self.papers_catalog is None:
            return
        data = self.papers_catalog.read_bytes()
        if not data or len(data) > CATALOG_LIMIT:
            raise ControlError("--papers catalog is empty or too large")
        try:
            existing = await sandbox.files.read(
                self.remote_papers, format="bytes", user="root")
        except Exception as exc:
            if type(exc).__name__ not in ("FileNotFoundException", "FileNotFoundError"):
                raise ControlError("Cannot read the remote papers catalog") from exc
            existing = None
        if isinstance(existing, str):
            existing = existing.encode()
        if existing is not None and bytes(existing) != data:
            raise ControlError(
                "Remote papers catalog differs from --papers; "
                "use a new batch or update the remote catalog explicitly")
        if existing is None:
            await sandbox.files.write(self.remote_papers, data, user="root")
            result = await self._run(sandbox, (
                f"chown {CONTROL_UID}:{CONTROL_UID} {shlex.quote(self.remote_papers)}; "
                f"chmod 0644 {shlex.quote(self.remote_papers)}"), user="root", timeout=15)
            if getattr(result, "exit_code", 1) != 0:
                raise ControlError("Cannot publish the remote papers catalog")

    async def _preflight(self, sandbox):
        root, ws, cwd = map(shlex.quote,
                            (self.handoff, self.remote_workspace, self.remote_cwd))
        result = await self._run(sandbox, (
            "set -u; "
            f'[ "$(id -u)" = "{CONTROL_UID}" ] || {{ echo uid; exit 10; }}; '
            f"test -d {cwd} && test -d {ws} && test -w {ws} "
            f"&& test -d {shlex.quote(self.remote_batch)} "
            f"&& test -w {shlex.quote(self.remote_batch)} "
            f"&& test -r {shlex.quote(self.driver)} || exit 11; "
            f"test -w {root} || exit 12; "
            f'p="{root}/{SCRATCH_NAMESPACE}"; '
            f'if [ -e "$p" ]; then set -- $(stat -c "%u %a" "$p"); '
            f'[ "$1" = "{CONTROL_UID}" ] && [ $((0$2 & 077)) -eq 0 ] && [ -w "$p" ] || exit 13; fi'),
            timeout=30)
        if getattr(result, "exit_code", 1) != 0:
            raise ControlError("Control sandbox preflight failed: "
                               + (result.stdout or result.stderr or "unknown").strip())
        disk = await self._run(
            sandbox, "df -Pk / | awk 'NR==2 {print $4}'", timeout=15)
        text = (getattr(disk, "stdout", "") or "").strip().splitlines()
        try:
            free_kb = int(text[-1])
        except (IndexError, ValueError):
            raise ControlError("Cannot read free disk in the control sandbox")
        if free_kb < MIN_FREE_MB * 1024:
            raise ControlError(
                f"Control sandbox has only {free_kb // 1024} MiB free; "
                "rebuild the control template or free space")
        if free_kb < WARN_FREE_MB * 1024:
            print(f"[x5-control] warning: control sandbox has "
                  f"{free_kb // 1024} MiB free", flush=True)

    async def _probe(self, sandbox):
        result = await self._run(sandbox, (
            f"mkdir -p {shlex.quote(self.control)}; "
            f"if [ -f {shlex.quote(self.exit_path)} ]; then "
            f"printf 'finished '; cat {shlex.quote(self.exit_path)}; exit 0; fi; "
            f"{shlex.quote(self.remote_python)} -c 'import fcntl,os,sys\n"
            f"fd=os.open(sys.argv[1],os.O_CREAT|os.O_RDWR,0o600)\n"
            f"try: fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)\n"
            f"except BlockingIOError: print(\"running\")\n"
            f"else: print(\"idle\")' {shlex.quote(self.lock_path)}"), timeout=30)
        parts = (result.stdout or "").strip().split()
        if getattr(result, "exit_code", 1) != 0 or not parts:
            raise ControlError("Cannot probe the remote batch driver")
        if parts[0] == "finished" and len(parts) == 2 and parts[1].lstrip("-").isdigit():
            return "finished", int(parts[1])
        if parts[0] in ("running", "idle"):
            return parts[0], None
        raise ControlError("Remote driver returned an unknown state")

    async def _start(self, sandbox):
        args = list(self.driver_args)
        if self.resume or self.state.get("resume_pending"):
            args.append("--resume")
        command = (
            "set -u; umask 077; "
            f"mkdir -p {shlex.quote(self.control)} "
            f"{shlex.quote(posixpath.dirname(self.log_path))}; "
            f"exec 9>{shlex.quote(self.lock_path)}; "
            f"flock -n 9 || {{ echo 'driver already running' >&2; exit 75; }}; "
            f"rm -f {shlex.quote(self.exit_path)}; cd {shlex.quote(self.remote_cwd)}; "
            f"{shlex.quote(self.remote_python)} {shlex.quote(self.driver)} "
            + " ".join(shlex.quote(arg) for arg in args)
            + f" >> {shlex.quote(self.log_path)} 2>&1; code=$?; "
              f"printf '%s\\n' \"$code\" > {shlex.quote(self.exit_path)}; exit \"$code\"")
        if any(value in command for value in self.secrets):
            raise ControlError("Refusing to start the driver with a credential in argv")
        self.state["driver_started_at"] = _now()
        self.state["phase"] = "running"
        self._save()
        await self._run(sandbox, command, timeout=DRIVER_COMMAND_TIMEOUT, background=True,
                        envs=self.environment)
        self.state["resume_pending"] = False
        self._save()

    async def _retire(self, sandbox_id):
        info = await self.api.info(sandbox_id)
        if info is not None:
            self._metadata(info)
            await self.api.kill(sandbox_id)
        deadline = asyncio.get_running_loop().time() + KILL_CONFIRM_SEC
        while await self.api.info(sandbox_id) is not None:
            if asyncio.get_running_loop().time() >= deadline:
                raise ControlError("Old sandbox is still present after kill")
            await self.sleep(2)

    async def _resolve(self):
        state = _load_state(self.state_path, self.batch)
        if state is not None:
            self._validate(state)
            self.state = state
        if state and state.get("sandbox_id"):
            info = await self.api.info(state["sandbox_id"])
            if info is None:
                state.update(sandbox_id=None, phase="dead")
                self._save()
            elif info["state"] == "running":
                if self.resume:
                    raise ControlError("--resume is allowed only after the old sandbox is dead")
                self._metadata(info)
                found = [item for item in await self.api.find(self.batch)
                         if item["state"] == "running"]
                if len(found) != 1 or found[0]["sandbox_id"] != state["sandbox_id"]:
                    raise ControlError("Another live control sandbox exists for this batch")
                return await self.api.connect(state["sandbox_id"]), True
            else:
                raise ControlError(
                    f"Control sandbox is {info['state']}; run down, then up --resume")
        resume = self.resume or bool(state and state.get("resume_pending"))
        if self.resume and (state is None or state.get("phase") not in
                            ("dead", "finished", "create_unknown", "creating")):
            raise ControlError("--resume requires a prior control sandbox")
        found = await self.api.find(self.batch)
        running = [item for item in found if item["state"] == "running"]
        if len(running) > 1:
            raise ControlError("Multiple live control sandboxes exist for this batch")
        if running:
            item = running[0]
            metadata = self._metadata(item)
            if (state and state.get("phase") not in ("new", "creating", "create_unknown")
                    and metadata.get("x5.launch") not in (None, state["launch_id"])):
                raise ControlError("Live sandbox metadata does not match local state")
            self.state = state or self._new_state()
            self.state.update(sandbox_id=item["sandbox_id"], phase="running",
                              launch_consumed=True)
            if LAUNCH.fullmatch(str(metadata.get("x5.launch", ""))):
                self.state["launch_id"] = metadata["x5.launch"]
            self._save()
            return await self.api.connect(item["sandbox_id"]), True
        if any(item["state"] != "running" for item in found):
            raise ControlError("A non-running control sandbox exists; run down first")
        if state and state.get("phase") == "finished" and not resume:
            raise ControlError("This batch already finished; use --resume to run it again")
        if state and state.get("driver_started_at") and not resume:
            raise ControlError("The previous sandbox is gone; use --resume")
        self.state = state or self._new_state()
        if self.state.get("launch_consumed") or self.state.get("phase") in ("dead", "finished"):
            self.state.update(launch_id=uuid4().hex, launch_consumed=False)
            if resume:
                self.state.update(resume_pending=True, driver_started_at=None,
                                  driver_exit=None)
        self.state.update(sandbox_id=None, phase="creating")
        self._save()
        metadata = {"x5.role": CONTROL_ROLE, "x5.batch": self.batch,
                    "x5.launch": self.state["launch_id"], "x5.template": self.template,
                    "x5.pool": self.pool}
        try:
            sandbox = await self.api.create(metadata, self.state["launch_id"])
        except Exception as exc:
            if isinstance(exc, ControlError) and "not available in the" in str(exc):
                self.state["phase"] = "new"
                self._save()
                raise
            self.state["phase"] = "create_unknown"
            self._save()
            raise ControlError(
                "Sandbox creation was not confirmed; rerun to reconcile by metadata") from exc
        self.state.update(sandbox_id=sandbox.sandbox_id, phase="running",
                          launch_consumed=True)
        self._save()
        return sandbox, False

    async def _mirror(self, sandbox):
        _private_dir(self.workspace / "intermediates" / self.batch / "observability")
        base = shlex.quote(f"{self.remote_workspace}/intermediates/{self.batch}")
        result = await self._run(sandbox, (
            f"{{ find {base}/observability/state -maxdepth 1 -type f -name '*.json' "
            f"-print 2>/dev/null || true; "
            f"find {base} -mindepth 3 -maxdepth 3 -path '*/private/events.json' "
            f"-type f -print 2>/dev/null || true; "
            f"find {shlex.quote(self.remote_batch)} -maxdepth 1 -type f "
            f"-name status.json -print 2>/dev/null || true; }} | sort -u"), timeout=60)
        if getattr(result, "exit_code", 1) != 0:
            raise ControlError("Cannot list dashboard files")
        for remote in (result.stdout or "").splitlines():
            remote = remote.strip()
            if not remote.startswith(self.remote_workspace + "/"):
                continue
            relative = PurePosixPath(remote[len(self.remote_workspace) + 1:])
            if relative.is_absolute() or any(p in ("", ".", "..") for p in relative.parts):
                continue
            try:
                data = await sandbox.files.read(remote, format="bytes",
                                                user=self.sandbox_user, request_timeout=60)
            except Exception as exc:
                if type(exc).__name__ in ("FileNotFoundException", "FileNotFoundError"):
                    continue
                raise ControlError(f"Cannot read dashboard file: {type(exc).__name__}") from exc
            if not isinstance(data, (bytes, bytearray)):
                data = str(data).encode()
            if len(data) > MIRROR_LIMIT:
                continue
            destination = self.workspace / relative
            data = _redact(bytes(data), self.secrets)
            try:
                if destination.read_bytes() == data:
                    continue
            except OSError:
                pass
            _atomic_write(destination, data)

    async def up(self):
        with _lock(self.workspace, self.batch):
            state = _load_state(self.state_path, self.batch)
            if state and state.get("phase") == "finished" and not self.resume:
                print(f"[x5-control] already finished (exit {state.get('driver_exit')}); "
                      "use --resume to run again", flush=True)
                return int(state.get("driver_exit") or 0)
            sandbox, adopted = await self._resolve()
            print(f"[x5-control] {'adopted' if adopted else 'created'} "
                  f"{self.state['sandbox_id']} for {self.batch}", flush=True)
            await self._mount(sandbox)
            await self._prepare(sandbox)
            await self._preflight(sandbox)
            status, code = await self._probe(sandbox)
            if status == "running":
                self.state["driver_started_at"] = self.state.get("driver_started_at") or _now()
                self.state["resume_pending"] = False
                self._save()
            elif status == "finished":
                self.state["driver_exit"] = code
                self._save()
                return await self._finish(sandbox, code)
            elif self.state.get("driver_started_at"):
                raise ControlError("Driver stopped without an exit marker; run down, then up --resume")
            else:
                await self._start(sandbox)
            await self._mirror(sandbox)
            if self.once:
                print("[x5-control] driver left running; rerun up to supervise", flush=True)
                return 0
            last_lease = asyncio.get_running_loop().time()
            while True:
                await self.sleep(POLL_SEC)
                status, code = await self._probe(sandbox)
                if status == "finished":
                    self.state["driver_exit"] = code
                    self._save()
                    return await self._finish(sandbox, code)
                if status == "idle":
                    raise ControlError("Driver stopped without an exit marker; run down, then up --resume")
                if asyncio.get_running_loop().time() - last_lease >= LEASE_SEC:
                    await self.api.renew(self.state["sandbox_id"])
                    last_lease = asyncio.get_running_loop().time()
                await self._mirror(sandbox)

    async def _finish(self, sandbox, code):
        await self._mirror(sandbox)
        await self._retire(self.state["sandbox_id"])
        self.state.update(sandbox_id=None, phase="finished", driver_exit=code,
                          resume_pending=False, finished_at=_now())
        self._save()
        print(f"[x5-control] driver finished with exit code {code}; sandbox retired", flush=True)
        return code


async def _down(workspace, batch, pool):
    api = E2B(pool=pool)
    with _lock(workspace, batch):
        path = _state_path(workspace, batch)
        state = _load_state(path, batch)
        ids = [state["sandbox_id"]] if state and state.get("sandbox_id") else []
        if not ids:
            found = await api.find(batch)
            ids = [item["sandbox_id"] for item in found
                   if item["state"] in ("running", "paused")]
        if len(ids) > 1:
            raise ControlError("Refusing to stop multiple control sandboxes")
        if not ids:
            if state and state.get("phase") in ("creating", "create_unknown"):
                return {"stopped": [], "unconfirmed": True}
            return {"stopped": [], "already_absent": True}
        info = await api.info(ids[0])
        if info is not None:
            if (info.get("metadata", {}).get("x5.role") != CONTROL_ROLE
                    or info.get("metadata", {}).get("x5.batch") != batch):
                raise ControlError("Sandbox metadata does not identify this batch")
            await api.kill(ids[0])
        deadline = asyncio.get_running_loop().time() + KILL_CONFIRM_SEC
        while await api.info(ids[0]) is not None:
            if asyncio.get_running_loop().time() >= deadline:
                raise ControlError("Sandbox is still present after kill")
            await asyncio.sleep(2)
        if state is not None:
            state.update(sandbox_id=None, phase="dead")
            _atomic_write(path, json.dumps(state, sort_keys=True).encode())
        return {"stopped": [ids[0]], "already_absent": info is None}


async def _cleanup_workers(batch, pool, run_id=None, apply=False):
    """Kill or preview worker sandboxes belonging to one batch.

    Worker sandboxes are created by the runner with x5.batch/x5.run metadata
    from the current contract. Older sandboxes without that metadata are not
    matched; inspect them by role and start time instead of killing blindly.
    """
    api = E2B(pool=pool)
    found = await api.find_workers(batch, run_id)
    workers = [item["sandbox_id"] for item in found]
    killed = []
    if apply:
        for sandbox_id in workers:
            await api.kill(sandbox_id)
            killed.append(sandbox_id)
    return {
        "batch": batch, "pool": pool, "dry_run": not apply,
        "workers": workers, "killed": killed,
    }


def _parser():
    parser = argparse.ArgumentParser(
        prog="python -m pipeline_runner.controller",
        description="Launch or take over one E2B control sandbox for a batch")
    sub = parser.add_subparsers(dest="action", required=True)
    up = sub.add_parser("up", help="start, adopt, mirror, or resume one batch")
    up.add_argument("--workspace", required=True, type=Path)
    up.add_argument("--batch", required=True)
    up.add_argument("--template", default=os.environ.get("X5_CONTROL_TEMPLATE_ID"))
    up.add_argument("--pool", choices=["pilot", "production"], default="pilot")
    up.add_argument("--allow-production", action="store_true")
    up.add_argument("--remote-workspace", required=True)
    up.add_argument("--remote-cwd", default="/workspace/analysis_pipeline")
    up.add_argument("--driver", default=None, help="absolute .py path in the sandbox")
    up.add_argument("--remote-python", default="python3",
                    help="for example /opt/venv/bin/python")
    up.add_argument("--driver-arg", action="append", default=[], metavar="ARG")
    up.add_argument("--papers", type=Path, default=None,
                    help="approved local JSON catalog copied to <remote-workspace>/papers/<batch>.json")
    up.add_argument("--remote-ssl-cert-file", default=None,
                    help="CA bundle path inside the control sandbox; default uses the sandbox system CA")
    up.add_argument("--handoff-nfs-root", default="/mnt/x5-nfs")
    up.add_argument("--sandbox-user", default="user")
    up.add_argument("--once", action="store_true",
                    help="start/adopt and mirror once, leaving the driver running")
    up.add_argument("--resume", action="store_true",
                    help="run again after the previous sandbox is confirmed dead")
    down = sub.add_parser("down")
    down.add_argument("--workspace", required=True, type=Path)
    down.add_argument("--batch", required=True)
    down.add_argument("--pool", choices=["pilot", "production"], default="pilot")
    cleanup = sub.add_parser(
        "cleanup-workers", help="preview or kill worker sandboxes for one batch")
    cleanup.add_argument("--batch", required=True)
    cleanup.add_argument("--pool", choices=["pilot", "production"], default="pilot")
    cleanup.add_argument("--run-id", default=None)
    cleanup.add_argument("--apply", action="store_true",
                         help="kill the listed workers; default is a dry run")
    return parser


def cli(argv=None):
    parser = _parser()
    args = parser.parse_args(argv)
    load_env_file(Path.cwd() / ".env", override=False)
    if args.action == "cleanup-workers":
        if not os.environ.get("E2B_API_KEY"):
            print("E2B_API_KEY missing; configure it in your environment or .env", file=sys.stderr)
            return 2
        try:
            batch = _batch(args.batch)
            result = asyncio.run(_cleanup_workers(
                batch, args.pool, args.run_id, args.apply))
        except ControlError as exc:
            print(_redact(str(exc)), file=sys.stderr)
            return 2
        print(json.dumps(result, sort_keys=True))
        return 0
    if args.action == "down":
        if not os.environ.get("E2B_API_KEY"):
            print("E2B_API_KEY missing; configure it in your environment or .env", file=sys.stderr)
            return 2
        try:
            result = asyncio.run(_down(args.workspace, args.batch, args.pool))
        except ControlBusy as exc:
            print(str(exc), file=sys.stderr)
            return 3
        except ControlError as exc:
            print(_redact(str(exc)), file=sys.stderr)
            return 2
        print(json.dumps(result, sort_keys=True))
        return 0
    if not args.template:
        parser.error("Set --template (or X5_CONTROL_TEMPLATE_ID)")
    if args.pool == "production" and not args.allow_production:
        parser.error("Production pool requires --allow-production")
    if args.sandbox_user == "root":
        parser.error("The control driver must run as a non-root account")
    try:
        batch = _batch(args.batch)
        remote_workspace = _path(args.remote_workspace, "remote workspace")
        handoff = _path(args.handoff_nfs_root, "handoff NFS root")
        driver = _path(args.driver or f"{remote_workspace}/batches/{batch}/run.py",
                       "remote driver")
    except ControlError as exc:
        parser.error(str(exc))
    if not _under(remote_workspace, handoff):
        parser.error("--remote-workspace must be below --handoff-nfs-root")
    environment = _environment(handoff)
    if args.remote_ssl_cert_file:
        if not args.remote_ssl_cert_file.startswith("/"):
            parser.error("--remote-ssl-cert-file must be an absolute sandbox path")
        environment["SSL_CERT_FILE"] = args.remote_ssl_cert_file
    if not environment.get("E2B_API_KEY"):
        parser.error("Configure E2B_API_KEY in the environment or .env")
    controller = Controller(
        workspace=args.workspace, batch=batch, template=args.template, pool=args.pool,
        remote_workspace=remote_workspace, remote_cwd=args.remote_cwd, driver=driver,
        driver_args=args.driver_arg, handoff_nfs_root=handoff,
        sandbox_user=args.sandbox_user, remote_python=args.remote_python,
        papers_catalog=args.papers, environment=environment,
        once=args.once, resume=args.resume)
    try:
        return asyncio.run(controller.up())
    except ControlBusy as exc:
        print(str(exc), file=sys.stderr)
        return 3
    except ControlError as exc:
        print(_redact(str(exc), controller.secrets), file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("[x5-control] local supervisor stopped; the remote driver is left running",
              file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(cli())
