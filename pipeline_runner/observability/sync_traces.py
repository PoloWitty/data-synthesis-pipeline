"""Periodically mirror archived Harbor trials into the local X5 dashboard.

The control sandbox mirrors lightweight status files only. Raw ATIF trajectories
stay in the private remote workspace; this command opens one short-lived,
read-only NFS reader per cycle (not one per trial), copies changed
``agent/trajectory.json`` / ``config.json`` / ``result.json`` files into the
local mirror, and records a size/mtime manifest so later cycles only fetch new
or updated trials.

    python -m pipeline_runner.observability.sync_traces \
      --workspace /path/to/x5-dashboard --batch BATCH --interval 300
"""

import argparse
import asyncio
import json
import shlex
import signal
import time
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

from ..backends.handoff_nfs import MOUNT_OPTIONS, NFS_SOURCE
from ..backends.scratch_nfs import NFS_SERVER
from ..controller import (
    LAUNCH,
    NAME,
    ControlError,
    _atomic_write,
    _load_state,
    _path,
    _private_dir,
    _state_path,
    _under,
)
from ..runtime.env_file import load_env_file

MOUNT = "/mnt/x5-trace-sync"
TRACE_LIMIT = 64 * 1024 * 1024
METADATA_LIMIT = 2 * 1024 * 1024
DEFAULT_INTERVAL = 300
DEFAULT_MAX_BYTES = 512 * 1024 * 1024
MANIFEST = "trace-sync.json"


def _now():
    return datetime.now(UTC).isoformat(timespec="seconds")


def _local_path(root, remote, remote_root):
    relative = PurePosixPath(remote).relative_to(PurePosixPath(remote_root))
    if any(part in ("", ".", "..") for part in relative.parts):
        raise ControlError("Remote trace path is unsafe")
    return root.joinpath(*relative.parts)


def _ensure_private(path):
    if path.is_symlink():
        raise ControlError("Trace mirror directory is a symbolic link")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    path.chmod(0o700)
    return _private_dir(path)


def _private_tree(root, target):
    """Create every directory down to target.parent as a private directory."""
    current = root
    for part in target.relative_to(root).parts[:-1]:
        current = current / part
        _ensure_private(current)


def parse_find(output):
    """Return (path, size, mtime) rows from find -printf '%s %T@ %p'."""
    rows = []
    for line in (output or "").splitlines():
        parts = line.split(" ", 2)
        if len(parts) != 3:
            continue
        try:
            size, mtime = int(parts[0]), float(parts[1])
        except ValueError:
            continue
        rows.append((parts[2], size, mtime))
    return rows


def allowed(path, remote_root):
    try:
        relative = PurePosixPath(path).relative_to(PurePosixPath(remote_root))
    except ValueError:
        return False
    parts = relative.parts
    if any(part in ("", ".", "..") for part in parts):
        return False
    if len(parts) < 3:
        return False
    return (
        relative.name in ("config.json", "result.json")
        or (relative.name == "trajectory.json" and parts[-2:] == ("agent", "trajectory.json"))
    )


def manifest_path(workspace, batch):
    return workspace / "intermediates" / batch / "observability" / MANIFEST


def load_manifest(path):
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(payload, dict) or not isinstance(payload.get("files"), dict):
        return {}
    return payload["files"]


def save_manifest(path, files):
    _private_dir(path.parent)
    _atomic_write(path, json.dumps(
        {"schema": 1, "updated_at": _now(), "files": files},
        sort_keys=True,
    ).encode("utf-8"))


async def _read_json(sandbox, path, user, limit):
    payload = bytearray()
    async with await sandbox.files.read(path, format="stream", user=user) as stream:
        async for chunk in stream:
            if len(payload) + len(chunk) > limit:
                raise ControlError("Archived Harbor file exceeds the read limit")
            payload.extend(chunk)
    if not payload or not isinstance(json.loads(payload), dict):
        raise ControlError("Archived Harbor file is not a JSON object")
    return bytes(payload)


async def sync_once(workspace, batch, state, run_id=None, max_bytes=DEFAULT_MAX_BYTES):
    handoff = _path(state["handoff_nfs_root"], "handoff root")
    remote = _path(state["remote_workspace"], "remote workspace")
    if not _under(remote, handoff):
        raise ControlError("The remote workspace is outside the project export")
    relative = PurePosixPath(remote).relative_to(handoff)
    remote_root = str(
        PurePosixPath(MOUNT) / relative / "intermediates" / batch / "observability" / "jobs"
    )
    local_root = workspace / "intermediates" / batch / "observability" / "jobs"
    _ensure_private(local_root.parent)
    _ensure_private(local_root)
    manifest_file = manifest_path(workspace, batch)
    known = load_manifest(manifest_file)

    from e2b import AsyncSandbox

    sandbox = await AsyncSandbox.create(
        template=state["template"], timeout=600, secure=True,
        api_headers={"X-E2B-Pool": state["pool"]},
        network={
            "allow_out": [NFS_SERVER],
            "deny_out": ["0.0.0.0/0"],
            "allow_public_traffic": False,
        },
        metadata={"x5.role": "trace-sync", "x5.batch": batch},
    )
    summary = {
        "started_at": _now(), "listed": 0, "changed": 0, "skipped": 0,
        "errors": 0, "bytes": 0, "run_id": run_id,
    }
    try:
        mount = [
            f"test ! -L {MOUNT}",
            f"mkdir -p {MOUNT}",
            f"timeout -k 5 45 mount -t nfs -o ro,{MOUNT_OPTIONS} {NFS_SOURCE} {MOUNT}",
            f'test "$(findmnt -rn -o SOURCE -M {MOUNT})" = {NFS_SOURCE}',
        ]
        result = await sandbox.commands.run(
            "set -eu; " + "; ".join(mount), user="root", timeout=60)
        if getattr(result, "exit_code", 1) != 0:
            raise ControlError("Could not mount the trace NFS export")
        find = await sandbox.commands.run(
            "set -eu; "
            f"root={shlex.quote(remote_root)}; "
            'test -d "$root"; '
            'find "$root" -type f '
            "\\( -path '*/agent/trajectory.json' -o -name config.json -o -name result.json \\) "
            "-printf '%s %T@ %p\\n'",
            user=state["sandbox_user"], timeout=120,
        )
        if getattr(find, "exit_code", 1) != 0:
            # The first stage may not have archived a trace yet.
            if "No such file" in (find.stderr or "") or not (find.stdout or "").strip():
                summary["empty"] = True
                return summary
            raise ControlError("Could not list remote trace files")
        rows = parse_find(find.stdout)
        summary["listed"] = len(rows)
        for remote_file, size, mtime in rows:
            if run_id and not remote_file.startswith(str(PurePosixPath(remote_root) / run_id) + "/"):
                continue
            if not allowed(remote_file, remote_root):
                continue
            if size > TRACE_LIMIT or size < 0:
                summary["errors"] += 1
                continue
            if summary["bytes"] + size > max_bytes:
                summary["errors"] += 1
                continue
            key = str(PurePosixPath(remote_file).relative_to(PurePosixPath(remote_root)))
            prior = known.get(key)
            if (
                isinstance(prior, dict)
                and prior.get("size") == size
                and abs(float(prior.get("mtime", -1)) - mtime) < 0.001
                and _local_path(local_root, remote_file, remote_root).is_file()
            ):
                summary["skipped"] += 1
                continue
            limit = TRACE_LIMIT if remote_file.endswith("/agent/trajectory.json") else METADATA_LIMIT
            try:
                payload = await _read_json(
                    sandbox, remote_file, state["sandbox_user"], limit)
            except Exception:
                summary["errors"] += 1
                continue
            target = _local_path(local_root, remote_file, remote_root)
            _private_tree(local_root, target)
            _atomic_write(target, payload)
            known[key] = {"size": size, "mtime": mtime}
            summary["changed"] += 1
            summary["bytes"] += len(payload)
        save_manifest(manifest_file, known)
        summary["finished_at"] = _now()
        return summary
    finally:
        try:
            await sandbox.kill()
        except Exception:
            pass


async def run(args):
    workspace = args.workspace.expanduser().absolute()
    batch = args.batch
    if not NAME.fullmatch(batch):
        raise ControlError("Invalid batch name")
    if args.run_id is not None and not LAUNCH.fullmatch(args.run_id):
        raise ControlError("Invalid Harbor run ID")
    state = _load_state(_state_path(workspace, batch), batch)
    if state is None or state["pool"] not in ("pilot", "production"):
        raise ControlError("No controller record for this batch")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    while not stop.is_set():
        started = time.monotonic()
        try:
            summary = await sync_once(
                workspace, batch, state, args.run_id, args.max_bytes)
        except Exception as exc:
            print(json.dumps({
                "time": _now(), "error": type(exc).__name__,
                "message": str(exc)[:300],
            }, ensure_ascii=False), flush=True)
            if args.once:
                raise
        else:
            summary["elapsed_sec"] = round(time.monotonic() - started, 1)
            print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
        if args.once:
            return 0
        try:
            await asyncio.wait_for(stop.wait(), timeout=args.interval)
        except asyncio.TimeoutError:
            pass
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--batch", required=True)
    parser.add_argument("--run-id", default=None,
                        help="Only sync one 32-character Harbor run ID")
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL,
                        help="Seconds between cycles (default 300)")
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES,
                        help="Per-cycle byte budget (default 512 MiB)")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    load_env_file(Path.cwd() / ".env", override=False)
    if not args.interval > 0:
        parser.error("--interval must be positive")
    try:
        return asyncio.run(run(args))
    except ControlError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
