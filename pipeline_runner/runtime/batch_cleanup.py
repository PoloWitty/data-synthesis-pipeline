"""Batch-scoped cleanup for the local agent workspace.

The cleanup scope is everything under
``<workspace>/intermediates/<batch>/`` (including its ``observability``
subdirectory), because only the final delivered ``task/`` is not an
intermediate.  ``papers/``, ``deliverables/``, other batches and the
``cleanup/`` directory itself are never removed.  Batch names are not reused.
The generated script refuses network filesystems and any extra mountpoint on
the path to or inside the target batch (including a same-device bind mount),
before it scans or deletes anything.

Runs and cleanup coordinate through ``<workspace>/cleanup/<batch>.lock``:
a run holds a shared lock through :func:`batch_lock`, and cleanup takes an
exclusive lock.  The generated ``<workspace>/cleanup/<batch>.sh`` is a
preview unless it is explicitly invoked with ``--apply``.
"""

import errno
import os
import re
import stat
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
from pathlib import Path
from uuid import uuid4

# Keep this in step with the managed workspace's batch/run component rule.
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")

NETWORK_FILESYSTEMS = frozenset({
    "9p", "afs", "autofs", "beegfs", "ceph", "cifs", "davfs", "fuse.ceph",
    "fuse.gcsfuse", "fuse.juicefs", "fuse.rclone", "fuse.s3fs", "fuse.sshfs",
    "glusterfs", "gpfs", "lustre", "smb3", "smbfs", "sshfs",
})


class BatchCleanupError(ValueError):
    """A batch cleanup request is invalid or unsafe."""


class BatchBusy(BatchCleanupError):
    """A run or another cleanup currently holds an incompatible batch lock."""


def _validate_batch(batch):
    if not isinstance(batch, str) or not NAME.fullmatch(batch):
        raise BatchCleanupError(
            "batch must be 1-80 ASCII characters, start with a letter or digit, "
            "and contain only letters, digits, '.', '_' or '-'"
        )
    return batch


def _workspace_root(workspace):
    root = Path(workspace)
    if not root.is_absolute():
        root = Path(os.path.abspath(root))
    try:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as exc:
        raise BatchCleanupError("Cannot create the workspace directory") from exc
    try:
        info = os.lstat(root)
    except OSError as exc:
        raise BatchCleanupError("Workspace directory is not accessible") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise BatchCleanupError("Workspace path must be a regular directory")
    if os.path.realpath(root) != str(root):
        raise BatchCleanupError("Workspace path must not contain symbolic links")
    return root


def _open_dir(path):
    try:
        return os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise BatchCleanupError("Workspace path must be a regular directory") from exc


def _open_cleanup(root_fd):
    try:
        os.mkdir("cleanup", 0o700, dir_fd=root_fd)
    except FileExistsError:
        pass
    except OSError as exc:
        raise BatchCleanupError("Cannot create the cleanup directory") from exc
    try:
        return os.open(
            "cleanup", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd,
        )
    except OSError as exc:
        raise BatchCleanupError("Cleanup directory must be a regular directory") from exc


def _open_lock(cleanup_fd, name):
    try:
        info = os.stat(name, dir_fd=cleanup_fd, follow_symlinks=False)
    except FileNotFoundError:
        info = None
    except OSError as exc:
        raise BatchCleanupError("Cannot inspect the batch lock") from exc
    if info is not None and (stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode)):
        raise BatchCleanupError("Batch lock must be a regular file")
    try:
        fd = os.open(
            name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=cleanup_fd,
        )
    except OSError as exc:
        raise BatchCleanupError("Cannot open the batch lock") from exc
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise BatchCleanupError("Batch lock must be a regular file")
    return fd


@contextmanager
def batch_lock(workspace: Path, batch: str, *, exclusive: bool = False):
    """Hold the shared (run) or exclusive (cleanup) lock for one batch.

    Locks are non-blocking.  ``BatchBusy`` means another process holds an
    incompatible lock; the caller must not start a run or cleanup in that
    case.  The lock file is created owner-only and is never removed.
    """
    if type(exclusive) is not bool:
        raise TypeError("exclusive must be a bool")
    batch = _validate_batch(batch)
    root = _workspace_root(workspace)
    root_fd = _open_dir(root)
    cleanup_fd = lock_fd = None
    try:
        cleanup_fd = _open_cleanup(root_fd)
        name = f"{batch}.lock"
        lock_fd = _open_lock(cleanup_fd, name)
        try:
            flock(lock_fd, (LOCK_EX if exclusive else LOCK_SH) | LOCK_NB)
        except BlockingIOError as exc:
            raise BatchBusy(f"Batch {batch} is already in use") from exc
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise BatchBusy(f"Batch {batch} is already in use") from exc
            raise BatchCleanupError("Cannot lock the batch") from exc
        yield root / "cleanup" / name
    finally:
        if lock_fd is not None:
            os.close(lock_fd)
        if cleanup_fd is not None:
            os.close(cleanup_fd)
        os.close(root_fd)


def _sync_directory(fd):
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise BatchCleanupError("Cannot persist the cleanup script") from exc


def _write_script(cleanup_fd, name, data):
    try:
        info = os.stat(name, dir_fd=cleanup_fd, follow_symlinks=False)
    except FileNotFoundError:
        info = None
    except OSError as exc:
        raise BatchCleanupError("Cannot inspect the cleanup script") from exc
    if info is not None and (stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode)):
        raise BatchCleanupError("Cleanup script must be a regular file")
    temporary = f".{name}.{uuid4().hex}.tmp"
    fd = None
    try:
        fd = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o700,
            dir_fd=cleanup_fd,
        )
        with os.fdopen(fd, "wb") as stream:
            fd = None
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, name, src_dir_fd=cleanup_fd, dst_dir_fd=cleanup_fd)
        _sync_directory(cleanup_fd)
    finally:
        if fd is not None:
            os.close(fd)
        try:
            os.unlink(temporary, dir_fd=cleanup_fd)
        except FileNotFoundError:
            pass


def prepare_batch_cleanup(workspace: Path, batch: str) -> Path:
    """Generate ``<workspace>/cleanup/<batch>.sh`` and return its path.

    Generating the script never deletes workspace data.  The script itself is a
    preview until run with ``--apply``, and it refuses network filesystems and
    extra mounts at or below the target batch.
    """
    batch = _validate_batch(batch)
    root = _workspace_root(workspace)
    root_fd = _open_dir(root)
    cleanup_fd = None
    try:
        cleanup_fd = _open_cleanup(root_fd)
        _write_script(cleanup_fd, f"{batch}.sh", _render(root, batch).encode("utf-8"))
    finally:
        if cleanup_fd is not None:
            os.close(cleanup_fd)
        os.close(root_fd)
    return root / "cleanup" / f"{batch}.sh"


_SCRIPT = r'''#!/bin/sh
# Generated by pipeline_runner.runtime.batch_cleanup for one local batch.
# Preview by default; pass --apply to remove intermediates/<batch>/ entries.
# Refuses network filesystems and extra mounts at, above or below the target batch.
set -eu
umask 077
exec python3 - "$@" <<'PY'
# x5-batch-cleanup
import errno
import fcntl
import json
import os
import re
import stat
import sys

WORKSPACE = __X5_WORKSPACE__
BATCH = __X5_BATCH__
APPLY = False
BATCH_NAME = re.compile(__X5_NAME_PATTERN__)
NETWORK_FILESYSTEMS = frozenset(__X5_NETWORK_FILESYSTEMS__)


class Unsafe(Exception):
    pass


def emit(report, code=0):
    print(json.dumps(report, indent=2, sort_keys=True))
    raise SystemExit(code)


def error(reason, **fields):
    report = {
        "batch": BATCH, "workspace": WORKSPACE, "apply": APPLY,
        "batch_lock": "exclusive" if APPLY else "shared", "error": reason,
    }
    report.update(fields)
    emit(report, 2)


def unescape_mount(value):
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match.group(1), 8)), value)


def read_mounts():
    mounts = []
    try:
        with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as stream:
            for line in stream:
                left, separator, right = line.partition(" - ")
                if not separator:
                    continue
                fields = left.split()
                if len(fields) < 5:
                    continue
                kind = right.split()
                mounts.append((unescape_mount(fields[4]), kind[0] if kind else ""))
    except OSError:
        error("cannot-inspect-filesystem")
    return mounts


def mount_type(path, mounts):
    target = os.path.realpath(path)
    best = None
    for point, kind in mounts:
        prefix = point.rstrip("/") + "/"
        if target != point and not target.startswith(prefix):
            continue
        if best is None or len(point) > len(best[0]):
            best = (point, kind)
    return best[1] if best else None


def nested_mounts(mounts, batch_path):
    """Return extra mounts at, above or below the target batch."""
    workspace = os.path.normpath(WORKSPACE)
    workspace_prefix = workspace.rstrip("/") + "/"
    batch_path = os.path.normpath(batch_path)
    found = []
    for point, kind in mounts:
        point = os.path.normpath(point)
        if point == workspace or not point.startswith(workspace_prefix):
            continue
        if (
            point == batch_path
            or point.startswith(batch_path + "/")
            or batch_path.startswith(point + "/")
        ):
            found.append({"path": point, "fstype": kind})
    return sorted(found, key=lambda item: item["path"])


def network_filesystem(fstype):
    name = (fstype or "").lower()
    return name in NETWORK_FILESYSTEMS or name.startswith("nfs")


def workspace_fd(mounts):
    try:
        info = os.lstat(WORKSPACE)
    except OSError:
        error("missing-workspace")
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        error("unsafe-workspace")
    if os.path.realpath(WORKSPACE) != WORKSPACE:
        error("unsafe-workspace")
    fstype = mount_type(WORKSPACE, mounts)
    if fstype is None:
        error("cannot-inspect-filesystem")
    if network_filesystem(fstype):
        error("network-workspace")
    try:
        return os.open(WORKSPACE, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        error("unsafe-workspace")


def open_child(parent, name):
    try:
        return os.open(
            name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent,
        )
    except OSError:
        return None


def open_optional(parent, name):
    try:
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None, None
    except OSError:
        error("unsafe-entry")
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        error("unsafe-entry")
    child = open_child(parent, name)
    if child is None:
        error("unsafe-entry")
    return child, info


def acquire_lock(root_fd, apply):
    try:
        os.mkdir("cleanup", 0o700, dir_fd=root_fd)
    except FileExistsError:
        pass
    except OSError:
        error("unsafe-cleanup-directory")
    try:
        cleanup_fd = os.open(
            "cleanup", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd,
        )
    except OSError:
        error("unsafe-cleanup-directory")
    name = BATCH + ".lock"
    try:
        info = os.stat(name, dir_fd=cleanup_fd, follow_symlinks=False)
    except FileNotFoundError:
        info = None
    except OSError:
        os.close(cleanup_fd)
        error("unsafe-batch-lock")
    if info is not None and (stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode)):
        os.close(cleanup_fd)
        error("unsafe-batch-lock")
    try:
        lock_fd = os.open(
            name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=cleanup_fd,
        )
    except OSError:
        os.close(cleanup_fd)
        error("unsafe-batch-lock")
    if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
        os.close(lock_fd)
        os.close(cleanup_fd)
        error("unsafe-batch-lock")
    try:
        fcntl.flock(
            lock_fd, (fcntl.LOCK_EX if apply else fcntl.LOCK_SH) | fcntl.LOCK_NB,
        )
    except BlockingIOError:
        os.close(lock_fd)
        os.close(cleanup_fd)
        emit({
            "batch": BATCH, "workspace": WORKSPACE, "apply": apply,
            "batch_lock": "busy", "error": "batch-lock-active",
        }, 3)
    except OSError as exc:
        os.close(lock_fd)
        os.close(cleanup_fd)
        if exc.errno in (errno.EACCES, errno.EAGAIN):
            emit({
                "batch": BATCH, "workspace": WORKSPACE, "apply": apply,
                "batch_lock": "busy", "error": "batch-lock-active",
            }, 3)
        error("unsafe-batch-lock")
    os.close(cleanup_fd)
    return lock_fd


def run_lock_state(run_fd):
    try:
        info = os.stat(".run.lock", dir_fd=run_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    except OSError:
        return "unreadable-lock"
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return "unsafe-lock"
    try:
        fd = os.open(".run.lock", os.O_RDONLY | os.O_NOFOLLOW, dir_fd=run_fd)
    except OSError:
        return "unreadable-lock"
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return "controller-lock-active"
        except OSError:
            return "unreadable-lock"
        return None
    finally:
        os.close(fd)


def scan_tree(directory_fd, root_dev, stats, blockers):
    try:
        names = sorted(os.listdir(directory_fd))
    except OSError:
        blockers.append("unreadable-directory")
        return
    for name in names:
        try:
            info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        except OSError:
            blockers.append("unreadable-entry")
            continue
        if stat.S_ISLNK(info.st_mode):
            stats["symlinks"] += 1
        elif stat.S_ISDIR(info.st_mode):
            if info.st_dev != root_dev:
                blockers.append("foreign-filesystem")
                continue
            child = open_child(directory_fd, name)
            if child is None:
                blockers.append("unsafe-directory")
                continue
            try:
                scan_tree(child, root_dev, stats, blockers)
            finally:
                os.close(child)
        elif stat.S_ISREG(info.st_mode):
            stats["files"] += 1
            stats["bytes"] += info.st_size
        else:
            blockers.append("special-file")


def scan_run(batch_fd, name, root_dev):
    try:
        info = os.stat(name, dir_fd=batch_fd, follow_symlinks=False)
    except OSError:
        return None, ["unreadable-run"]
    if stat.S_ISLNK(info.st_mode):
        return None, ["symlink"]
    if not stat.S_ISDIR(info.st_mode):
        return None, ["not-a-directory"]
    if info.st_dev != root_dev:
        return None, ["foreign-filesystem"]
    run_fd = open_child(batch_fd, name)
    if run_fd is None:
        return None, ["unsafe-directory"]
    stats = {"files": 0, "bytes": 0, "symlinks": 0}
    blockers = []
    try:
        state = run_lock_state(run_fd)
        if state:
            blockers.append(state)
        scan_tree(run_fd, root_dev, stats, blockers)
    finally:
        os.close(run_fd)
    return (stats, blockers, (info.st_dev, info.st_ino))


def scan_batch(batch_fd, root_dev):
    entries = []
    skipped = []
    try:
        names = sorted(os.listdir(batch_fd))
    except OSError:
        error("unreadable-batch")
    for name in names:
        try:
            info = os.stat(name, dir_fd=batch_fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        except OSError:
            skipped.append({"name": name, "reason": "unreadable-entry"})
            continue
        if stat.S_ISLNK(info.st_mode):
            skipped.append({"name": name, "reason": "symlink"})
            continue
        if not stat.S_ISDIR(info.st_mode):
            skipped.append({"name": name, "reason": "not-a-directory"})
            continue
        result = scan_run(batch_fd, name, root_dev)
        if result[0] is None:
            skipped.append({"name": name, "reason": result[1][0]})
            continue
        stats, blockers, identity = result
        if "controller-lock-active" in blockers:
            status, reason = "blocked", "controller-lock-active"
        elif blockers:
            status, reason = "skipped", blockers[0]
        else:
            status, reason = "would-remove", None
        entries.append({
            "name": name, "status": status, "reason": reason,
            "files": stats["files"], "bytes": stats["bytes"],
            "symlinks": stats["symlinks"], "_identity": identity,
        })
    return entries, skipped


def delete_tree(directory_fd, root_dev):
    removed = {"files": 0, "bytes": 0, "symlinks": 0}
    for name in sorted(os.listdir(directory_fd)):
        try:
            info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode):
            try:
                os.unlink(name, dir_fd=directory_fd)
            except FileNotFoundError:
                continue
            removed["symlinks"] += 1
        elif stat.S_ISDIR(info.st_mode):
            if info.st_dev != root_dev:
                raise Unsafe()
            child = open_child(directory_fd, name)
            if child is None:
                raise Unsafe()
            try:
                nested = delete_tree(child, root_dev)
            finally:
                os.close(child)
            try:
                os.rmdir(name, dir_fd=directory_fd)
            except FileNotFoundError:
                continue
            for key in removed:
                removed[key] += nested[key]
        elif stat.S_ISREG(info.st_mode):
            try:
                os.unlink(name, dir_fd=directory_fd)
            except FileNotFoundError:
                continue
            removed["files"] += 1
            removed["bytes"] += info.st_size
        else:
            raise Unsafe()
    return removed


def apply_run(batch_fd, run, root_dev):
    name = run["name"]
    try:
        info = os.stat(name, dir_fd=batch_fd, follow_symlinks=False)
    except OSError:
        raise Unsafe()
    if (
        not stat.S_ISDIR(info.st_mode)
        or (info.st_dev, info.st_ino) != tuple(run["_identity"])
    ):
        raise Unsafe()
    run_fd = open_child(batch_fd, name)
    if run_fd is None:
        raise Unsafe()
    try:
        removed = delete_tree(run_fd, root_dev)
    finally:
        os.close(run_fd)
    try:
        os.rmdir(name, dir_fd=batch_fd)
    except FileNotFoundError:
        pass
    return removed


def sync_directory(fd):
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise


def main():
    global APPLY
    arguments = sys.argv[1:]
    if arguments in (["-h"], ["--help"]):
        print("usage: " + os.path.basename(sys.argv[0]) + " [--apply]")
        return 0
    if arguments == []:
        APPLY = False
    elif arguments == ["--apply"]:
        APPLY = True
    else:
        error("usage")
    if not BATCH_NAME.fullmatch(BATCH):
        error("invalid-batch")

    mounts = read_mounts()
    root_fd = workspace_fd(mounts)
    try:
        batch_path = os.path.normpath(
            os.path.join(WORKSPACE, "intermediates", BATCH),
        )
        nested = nested_mounts(mounts, batch_path)
        if nested:
            error("nested-mount", mountpoints=nested)
        acquire_lock(root_fd, APPLY)
        report = {
            "batch": BATCH, "workspace": WORKSPACE, "apply": APPLY,
            "scope": "intermediates/" + BATCH + "/",
            "batch_lock": "exclusive" if APPLY else "shared",
            "entries": [], "skipped": [],
            "total_files": 0, "total_bytes": 0,
            "removed_files": 0, "removed_bytes": 0,
            "errors": [],
        }
        root_dev = os.fstat(root_fd).st_dev
        intermediates_fd, intermediates_info = open_optional(root_fd, "intermediates")
        if intermediates_fd is None:
            emit(report, 0)
        try:
            if intermediates_info.st_dev != root_dev:
                error("foreign-filesystem")
            batch_fd, batch_info = open_optional(intermediates_fd, BATCH)
            if batch_fd is None:
                emit(report, 0)
            try:
                if batch_info.st_dev != root_dev:
                    error("foreign-filesystem")
                entries, skipped = scan_batch(batch_fd, root_dev)
                report["entries"] = entries
                report["skipped"] = skipped
                report["total_files"] = sum(entry["files"] for entry in entries)
                report["total_bytes"] = sum(entry["bytes"] for entry in entries)

                if APPLY:
                    nested = nested_mounts(read_mounts(), batch_path)
                    if nested:
                        for entry in entries:
                            entry.pop("_identity", None)
                        report["error"] = "nested-mount"
                        report["mountpoints"] = nested
                        emit(report, 2)

                active = [entry for entry in entries if entry["status"] == "blocked"]
                if APPLY and active:
                    for entry in entries:
                        entry.pop("_identity", None)
                    report["error"] = "run-lock-active"
                    emit(report, 4)

                failed = False
                if APPLY:
                    for entry in entries:
                        if entry["status"] != "would-remove":
                            continue
                        try:
                            removed = apply_run(batch_fd, entry, root_dev)
                        except Unsafe:
                            entry["status"] = "skipped"
                            entry["reason"] = "changed-during-cleanup"
                            continue
                        except OSError:
                            entry["status"] = "failed"
                            entry["reason"] = "delete-failed"
                            report["errors"].append(
                                {"name": entry["name"], "reason": "delete-failed"},
                            )
                            failed = True
                            continue
                        entry["status"] = "removed"
                        entry["removed_files"] = removed["files"]
                        entry["removed_bytes"] = removed["bytes"]
                        entry["removed_symlinks"] = removed["symlinks"]
                        report["removed_files"] += removed["files"]
                        report["removed_bytes"] += removed["bytes"]
                    sync_directory(batch_fd)
                for entry in entries:
                    entry.pop("_identity", None)
                if not APPLY:
                    report["note"] = (
                        "Preview only. No files were removed; rerun with --apply "
                        "to remove the listed entries."
                    )
                emit(report, 5 if failed else 0)
            finally:
                os.close(batch_fd)
        finally:
            os.close(intermediates_fd)
    finally:
        os.close(root_fd)


main()
PY
'''


def _render(root, batch):
    values = {
        "__X5_WORKSPACE__": repr(str(root)),
        "__X5_BATCH__": repr(batch),
        "__X5_NAME_PATTERN__": repr(NAME.pattern),
        "__X5_NETWORK_FILESYSTEMS__": repr(sorted(NETWORK_FILESYSTEMS)),
    }
    return re.sub(
        r"__X5_(?:WORKSPACE|BATCH|NAME_PATTERN|NETWORK_FILESYSTEMS)__",
        lambda match: values[match.group(0)], _SCRIPT,
    )


__all__ = [
    "BatchBusy",
    "BatchCleanupError",
    "batch_lock",
    "prepare_batch_cleanup",
]
