"""Periodic incremental trace synchronizer mirroring analysis_pipeline/observability/sync_traces.py."""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import signal
import time
from pathlib import Path, PurePosixPath
from typing import Any, Protocol

from typedgraph2env.runtime.checkpoints import atomic_write_bytes, atomic_write_json
from typedgraph2env.runtime.nfs_storage import NFS_RO_MOUNT_OPTIONS
from typedgraph2env.runtime.observe import redact_secrets, utc_now_iso

TRACE_LIMIT = 64 * 1024 * 1024
METADATA_LIMIT = 2 * 1024 * 1024
DEFAULT_INTERVAL = 300
DEFAULT_MAX_BYTES = 512 * 1024 * 1024
MANIFEST_NAME = "trace-sync.json"
MOUNT_POINT = "/mnt/tg2e-trace-sync"


def _ensure_private_dir(path: Path) -> Path:
    path = Path(path)
    if path.is_symlink():
        raise ValueError(f"Trace mirror directory must not be a symlink: {path}")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        os.chmod(str(path), 0o700)
    except OSError:
        pass
    return path


def _private_tree(root: Path, target: Path) -> None:
    cur = root
    for part in target.relative_to(root).parts[:-1]:
        cur = cur / part
        _ensure_private_dir(cur)


def parse_find_output(output: str) -> list[tuple[str, int, float]]:
    """Parse `find -printf '%s %T@ %p\\n'` lines into (path, size, mtime) tuples."""
    rows: list[tuple[str, int, float]] = []
    for line in (output or "").splitlines():
        parts = line.split(" ", 2)
        if len(parts) != 3:
            continue
        try:
            size = int(parts[0])
            mtime = float(parts[1])
        except ValueError:
            continue
        rows.append((parts[2].strip(), size, mtime))
    return rows


def is_allowed_trace_path(remote_path: str, remote_root: str) -> bool:
    """Strictly allow only archived trace/config/result and observability state files."""
    try:
        rel = PurePosixPath(remote_path).relative_to(PurePosixPath(remote_root))
    except ValueError:
        return False
    parts = rel.parts
    if not parts or any(p in ("", ".", "..") for p in parts):
        return False
    # state/*.json or state/*.jsonl
    if len(parts) == 2 and parts[0] == "state" and (parts[1].endswith(".json") or parts[1].endswith(".jsonl")):
        return True
    # jobs/<run_id>/config.json | result.json | <exec_id>/config.json | result.json | agent/trajectory.json
    if len(parts) >= 3 and parts[0] == "jobs":
        if rel.name in ("config.json", "result.json"):
            return True
        if rel.name == "trajectory.json" and parts[-2:] == ("agent", "trajectory.json"):
            return True
    return False


def _local_dest_path(local_obs_dir: Path, remote_path: str, remote_root: str) -> Path:
    rel = PurePosixPath(remote_path).relative_to(PurePosixPath(remote_root))
    if any(p in ("", ".", "..") for p in rel.parts):
        raise ValueError(f"Unsafe remote trace path: {remote_path}")
    return local_obs_dir.joinpath(*rel.parts)


def load_sync_manifest(path: Path) -> dict[str, dict[str, Any]]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    files = payload.get("files") if isinstance(payload, dict) else None
    return files if isinstance(files, dict) else {}


def save_sync_manifest(path: Path, files: dict[str, dict[str, Any]], last_summary: dict[str, Any] | None = None) -> None:
    _ensure_private_dir(path.parent)
    atomic_write_json(path, {
        "schema": 1,
        "updated_at": utc_now_iso(),
        "files": files,
        "last_summary": last_summary or {},
    }, mode=0o600)


class TraceReaderProtocol(Protocol):
    async def list_files(self, remote_root: str) -> list[tuple[str, int, float]]: ...
    async def read_file(self, remote_path: str, limit_bytes: int) -> bytes: ...
    async def close(self) -> None: ...


class LocalTraceReader:
    """Offline filesystem reader for unit tests and local-mode mirroring."""

    async def list_files(self, remote_root: str) -> list[tuple[str, int, float]]:
        root = Path(remote_root)
        if not root.is_dir():
            return []
        rows: list[tuple[str, int, float]] = []
        for item in sorted(root.rglob("*")):
            if item.is_symlink() or not item.is_file():
                continue
            st = item.stat()
            rows.append((item.as_posix(), int(st.st_size), float(st.st_mtime)))
        return rows

    async def read_file(self, remote_path: str, limit_bytes: int) -> bytes:
        path = Path(remote_path)
        if path.is_symlink():
            raise ValueError(f"Refusing to read symlink: {remote_path}")
        size = path.stat().st_size
        if size > limit_bytes:
            raise ValueError(f"File exceeds limit ({size} > {limit_bytes})")
        return path.read_bytes()

    async def close(self) -> None:
        return None


class E2BNFSTraceReader:
    """One short-lived read-only NFS E2B sandbox per sync cycle (egress locked to NFS server)."""

    def __init__(
        self,
        *,
        template: str,
        pool: str,
        batch: str,
        nfs_server: str,
        nfs_source: str,
        mount_options: str = NFS_RO_MOUNT_OPTIONS,
        sandbox_user: str = "user",
    ) -> None:
        self.template = template
        self.pool = pool
        self.batch = batch
        self.nfs_server = nfs_server
        self.nfs_source = nfs_source
        self.mount_options = mount_options
        self.sandbox_user = sandbox_user
        self._sandbox: Any = None

    async def _ensure_open(self) -> Any:
        if self._sandbox is not None:
            return self._sandbox
        from e2b import AsyncSandbox

        errors: list[str] = []
        net_modes: tuple[bool, ...] = (True, False) if self.nfs_server else (False,)
        for use_net_acl in net_modes:
            create_kw: dict[str, Any] = {
                "template": self.template,
                "timeout": 600,
                "secure": True,
                "api_headers": {"X-E2B-Pool": self.pool},
                "metadata": {"tg2e.role": "trace-sync", "tg2e.batch": self.batch},
            }
            if use_net_acl:
                create_kw["network"] = {
                    "allow_out": [self.nfs_server],
                    "deny_out": ["0.0.0.0/0"],
                    "allow_public_traffic": False,
                }
            sbx = await AsyncSandbox.create(**create_kw)
            try:
                res = await sbx.commands.run(
                    f"set -eu; test ! -L {MOUNT_POINT}; mkdir -p {MOUNT_POINT}; "
                    f"if ! mountpoint -q {MOUNT_POINT}; then "
                    f"timeout -k 5 20 mount -t nfs -o {shlex.quote(self.mount_options)} "
                    f"{shlex.quote(self.nfs_source)} {MOUNT_POINT}; fi",
                    user="root",
                    timeout=35,
                )
                if getattr(res, "exit_code", 1) != 0:
                    raise RuntimeError("Could not mount read-only trace NFS export")
                self._sandbox = sbx
                return sbx
            except BaseException as exc:
                errors.append(f"net_acl={use_net_acl}:{type(exc).__name__}:{exc}")
                try:
                    await asyncio.wait_for(sbx.kill(), timeout=15)
                except Exception:
                    pass
        raise RuntimeError(f"Could not mount read-only trace NFS export ({'; '.join(errors)})")

    async def list_files(self, remote_root: str) -> list[tuple[str, int, float]]:
        sbx = await self._ensure_open()
        res = await sbx.commands.run(
            f"root={shlex.quote(remote_root)}; "
            '[ -d "$root" ] || exit 0; '
            'find "$root" -type f '
            "\\( -path '*/agent/trajectory.json' -o -name config.json -o -name result.json "
            "-o -path '*/state/*.json' -o -path '*/state/*.jsonl' \\) "
            "-printf '%s %T@ %p\\n'",
            user=self.sandbox_user,
            timeout=120,
        )
        return parse_find_output(getattr(res, "stdout", "") or "")

    async def read_file(self, remote_path: str, limit_bytes: int) -> bytes:
        sbx = await self._ensure_open()
        payload = bytearray()
        async with await sbx.files.read(remote_path, format="stream", user=self.sandbox_user) as stream:
            async for chunk in stream:
                if len(payload) + len(chunk) > limit_bytes:
                    raise ValueError(f"Remote trace exceeds {limit_bytes} bytes")
                payload.extend(chunk)
        return bytes(payload)

    async def close(self) -> None:
        if self._sandbox is not None:
            sbx = self._sandbox
            self._sandbox = None
            try:
                await asyncio.wait_for(sbx.kill(), timeout=15)
            except Exception:
                pass


class E2BControlTraceReader:
    """Reads trace files directly from an active control sandbox when NFS is unavailable."""

    def __init__(self, *, sandbox_id: str, pool: str, sandbox_user: str = "agent") -> None:
        self.sandbox_id = sandbox_id
        self.pool = pool
        self.sandbox_user = sandbox_user
        self._sandbox: Any = None

    async def _ensure_open(self) -> Any:
        if self._sandbox is not None:
            return self._sandbox
        from e2b import AsyncSandbox

        self._sandbox = await AsyncSandbox.connect(
            self.sandbox_id,
            timeout=3600,
            api_headers={"X-E2B-Pool": self.pool},
        )
        return self._sandbox

    async def list_files(self, remote_root: str) -> list[tuple[str, int, float]]:
        sbx = await self._ensure_open()
        res = await sbx.commands.run(
            f"root={shlex.quote(remote_root)}; "
            '[ -d "$root" ] || exit 0; '
            'find "$root" -type f '
            "\\( -path '*/agent/trajectory.json' -o -name config.json -o -name result.json "
            "-o -path '*/state/*.json' -o -path '*/state/*.jsonl' \\) "
            "-printf '%s %T@ %p\\n'",
            user=self.sandbox_user,
            timeout=120,
        )
        return parse_find_output(getattr(res, "stdout", "") or "")

    async def read_file(self, remote_path: str, limit_bytes: int) -> bytes:
        sbx = await self._ensure_open()
        raw = await sbx.files.read(remote_path, format="bytes", user=self.sandbox_user, request_timeout=120)
        data = bytes(raw) if isinstance(raw, (bytes, bytearray)) else str(raw).encode("utf-8")
        if len(data) > limit_bytes:
            raise ValueError(f"Remote trace exceeds {limit_bytes} bytes")
        return data

    async def close(self) -> None:
        self._sandbox = None


async def sync_traces_once(
    local_obs_dir: Path,
    remote_root: str,
    reader: TraceReaderProtocol,
    *,
    run_id: str | None = None,
    max_bytes: int = DEFAULT_MAX_BYTES,
) -> dict[str, Any]:
    """Run one incremental (size, mtime) trace sync cycle with bounded caps and secret redaction."""
    local_obs_dir = _ensure_private_dir(Path(local_obs_dir))
    manifest_file = local_obs_dir / MANIFEST_NAME
    known = load_sync_manifest(manifest_file)
    summary: dict[str, Any] = {
        "started_at": utc_now_iso(),
        "finished_at": None,
        "listed": 0,
        "changed": 0,
        "skipped": 0,
        "errors": 0,
        "bytes": 0,
        "run_id": run_id,
    }
    try:
        rows = await reader.list_files(remote_root)
        summary["listed"] = len(rows)
        for remote_path, size, mtime in rows:
            if not is_allowed_trace_path(remote_path, remote_root):
                continue
            rel_key = str(PurePosixPath(remote_path).relative_to(PurePosixPath(remote_root)))
            if run_id:
                parts = PurePosixPath(rel_key).parts
                if parts[0] == "jobs" and len(parts) >= 2 and parts[1] != run_id:
                    continue
                if parts[0] == "state" and not parts[1].startswith(run_id):
                    continue
            is_traj = remote_path.endswith("/agent/trajectory.json")
            file_limit = TRACE_LIMIT if is_traj else METADATA_LIMIT
            if size < 0 or size > file_limit:
                summary["errors"] += 1
                continue
            if summary["bytes"] + size > max_bytes:
                summary["errors"] += 1
                continue
            dest = _local_dest_path(local_obs_dir, remote_path, remote_root)
            prior = known.get(rel_key)
            if (
                isinstance(prior, dict)
                and prior.get("size") == size
                and abs(float(prior.get("mtime", -1.0)) - mtime) < 0.001
                and dest.is_file()
            ):
                summary["skipped"] += 1
                continue
            try:
                raw = await reader.read_file(remote_path, file_limit)
                text = raw.decode("utf-8", errors="replace")
                if remote_path.endswith(".json"):
                    parsed = json.loads(text)
                    if not isinstance(parsed, dict):
                        raise ValueError("JSON file is not an object")
                redacted = redact_secrets(text).encode("utf-8")
            except Exception:
                summary["errors"] += 1
                continue
            _private_tree(local_obs_dir, dest)
            atomic_write_bytes(dest, redacted, mode=0o600)
            known[rel_key] = {"size": size, "mtime": mtime}
            summary["changed"] += 1
            summary["bytes"] += len(redacted)
        summary["finished_at"] = utc_now_iso()
        save_sync_manifest(manifest_file, known, summary)
        return summary
    finally:
        await reader.close()


async def run_trace_sync_loop(
    local_obs_dir: Path,
    remote_root: str,
    reader_factory: Any,
    *,
    run_id: str | None = None,
    interval_sec: int = DEFAULT_INTERVAL,
    max_bytes: int = DEFAULT_MAX_BYTES,
    once: bool = False,
    stop_event: asyncio.Event | None = None,
) -> list[dict[str, Any]]:
    """Background daemon loop executing sync_traces_once every `interval_sec` seconds."""
    stop = stop_event or asyncio.Event()
    if stop_event is None:
        try:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            pass

    history: list[dict[str, Any]] = []
    while not stop.is_set():
        t0 = time.monotonic()
        try:
            reader = reader_factory()
            summary = await sync_traces_once(
                local_obs_dir,
                remote_root,
                reader,
                run_id=run_id,
                max_bytes=max_bytes,
            )
            summary["elapsed_sec"] = round(time.monotonic() - t0, 2)
            history.append(summary)
            if not once:
                print(json.dumps(summary, ensure_ascii=False), flush=True)
        except Exception as exc:
            err_rec = {
                "ts": utc_now_iso(),
                "error": type(exc).__name__,
                "message": redact_secrets(str(exc))[:300],
            }
            history.append(err_rec)
            if once:
                raise
            print(json.dumps(err_rec, ensure_ascii=False), flush=True)
        if once:
            return history
        try:
            await asyncio.wait_for(stop.wait(), timeout=max(0.05, float(interval_sec)))
        except asyncio.TimeoutError:
            continue
    return history
