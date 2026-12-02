"""Durable checkpoint snapshots on the project NFS export.

This module owns a *separate* trusted E2B storage sandbox.  It is not an
authoring or audit sandbox: no agent, no model credentials and no agent
workspace are involved.  The VM is created with ``secure=True`` and with
outbound traffic limited to the NFS server, so it cannot reach the model
gateway or the public internet.  Nothing here changes the egress policy of
authoring or audit sandboxes.

Each snapshot load or save creates its own storage VM and unmounts and
destroys it when the operation finishes, rather than holding it open for a run.

The sandbox mounts only the assigned project subdirectory::

    <server-ipv4>:/exports/x5

There is deliberately no fallback to the shared export root.  A failed mount
is an infrastructure failure.  The export is documented as
``no_root_squash``; root is used only inside this storage VM to mount, create
the private namespace and transfer files.  No agent runs in that VM.  The
template must provide ``python3``, ``mount.nfs``, ``findmnt``/``mountpoint``
and coreutils, as the repository's X5 template does.

New checkpoints live at::

    /mnt/x5-checkpoint/x5-checkpoint-v1/<batch>/<32-lowercase-hex-run-id>/checkpoint.tar

Checkpoints written before the rename remain readable at::

    /mnt/x5-checkpoint/x5-scratch-v1/<batch>/<32-lowercase-hex-run-id>/scratch.tar

``load()`` prefers the checkpoint namespace and falls back to the legacy
scratch namespace only when the newer path is absent.  ``save()`` always
writes the checkpoint namespace, so no existing data is moved or deleted.

``save()`` uploads the tar bytes unchanged (they are never unpacked), stages
them in the same directory, fsyncs the staged file, reads it back, replaces
the target atomically with ``os.replace`` and fsyncs the containing
directory.  The previous snapshot therefore survives every failure before
the atomic replace.  ``load()`` streams at most :data:`CHECKPOINT_LIMIT` bytes.

``clean()`` is an operator command for one old batch.  It is dry-run by
default.  It only removes checkpoint/snapshot archives and the matching
staging files in the checkpoint and legacy scratch namespaces for that batch,
and removes those UUID directories only when they are empty.  It never
follows a symlink, never removes unknown files and never touches another
batch or the export root.
"""

import asyncio
import hashlib
import ipaddress
import json
import os
import re
import shlex
from contextlib import asynccontextmanager, suppress
from uuid import uuid4

from ..runtime.failures import InfrastructureFailure, rpc

CHECKPOINT_LIMIT = 32 * 1024 * 1024
CHECKPOINT_NAMESPACE = "x5-checkpoint-v1"
CHECKPOINT_SNAPSHOT = "checkpoint.tar"
LEGACY_SCRATCH_NAMESPACE = "x5-scratch-v1"
LEGACY_SCRATCH_SNAPSHOT = "scratch.tar"

# Old names remain importable for callers that still use them.  New code
# should use the CHECKPOINT_* names.
SCRATCH_LIMIT = CHECKPOINT_LIMIT
SCRATCH_NAMESPACE = CHECKPOINT_NAMESPACE
SCRATCH_SNAPSHOT = CHECKPOINT_SNAPSHOT

# Documentation-only addresses keep offline fixtures usable without an export.
_CONFIGURED_SERVER = os.environ.get("X5_NFS_SERVER")
_CONFIGURED_EXPORT = os.environ.get("X5_NFS_EXPORT")
NFS_SERVER = _CONFIGURED_SERVER or "192.0.2.10"
NFS_EXPORT = _CONFIGURED_EXPORT or "/exports/x5"
NFS_SOURCE = f"{NFS_SERVER}:{NFS_EXPORT}"
MOUNT_DIR = "/mnt/x5-checkpoint"

# Use soft timeouts for NFS operations. A soft
# timeout is only safe because a snapshot is staged, fsynced and read back
# before it replaces the last good target.  timeo is in tenths of a second;
# 150/2 gives roughly 45 seconds before an operation fails.
MOUNT_OPTIONS = (
    "rw,vers=3,tcp,soft,timeo=150,retrans=2,nolock,async,"
    "mountproto=tcp,rsize=1048576,wsize=1048576,retry=0"
)

# Backstop for orphaned VMs if the controller cannot run cleanup.
SANDBOX_TIMEOUT = 900
CREATE_TIMEOUT = 90
MOUNT_TIMEOUT = 75
MOUNT_CHECK_TIMEOUT = 30
PROBE_TIMEOUT = 90
COMMAND_TIMEOUT = 180
CLEAN_TIMEOUT = 180
READ_TIMEOUT = 120
STREAM_CLEANUP_TIMEOUT = 10
SANDBOX_CLEANUP_TIMEOUT = 30

_BATCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_RUN_ID = re.compile(r"[0-9a-f]{32}")
_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_CREDENTIALS = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "E2B_API_KEY",
)


def require_nfs_config():
    if not _CONFIGURED_SERVER or not _CONFIGURED_EXPORT:
        raise ValueError("Export X5_NFS_SERVER and X5_NFS_EXPORT before using NFS")
    try:
        server = ipaddress.IPv4Address(_CONFIGURED_SERVER)
    except ipaddress.AddressValueError:
        raise ValueError("X5_NFS_SERVER must be an IPv4 address") from None
    if server.is_unspecified or server.is_loopback or server.is_multicast or server.is_reserved:
        raise ValueError("X5_NFS_SERVER must be an IPv4 address reachable from E2B")
    components = _CONFIGURED_EXPORT.split("/")
    if len(components) < 2 or components[0] or not all(
        _TOKEN.fullmatch(component) for component in components[1:]
    ):
        raise ValueError("X5_NFS_EXPORT must be an absolute path to the assigned export")


def validate_batch(value):
    """Return ``value`` if it is a single safe path component.

    Batch names are 1-64 ASCII characters, start with a letter or digit and
    otherwise contain only letters, digits, ``.``, ``_`` or ``-``.  Hidden
    names, ``.``/``..``, slashes, whitespace and control characters are
    rejected rather than normalized.
    """
    if not isinstance(value, str) or not _BATCH.fullmatch(value):
        raise ValueError(
            "batch must be 1-64 ASCII characters, start with a letter or digit, "
            "and contain only letters, digits, '.', '_' or '-'"
        )
    return value


def validate_run_id(value):
    """Return ``value`` if it is exactly 32 lowercase hexadecimal characters."""
    if not isinstance(value, str) or not _RUN_ID.fullmatch(value):
        raise ValueError("run_id must be exactly 32 lowercase hexadecimal characters")
    return value


def _validate_token(name, value):
    if not isinstance(value, str) or not _TOKEN.fullmatch(value):
        raise ValueError(
            f"{name} must be 1-128 ASCII characters, start with a letter or digit, "
            "and contain only letters, digits, '.', '_' or '-'"
        )
    return value


def _failure(operation, cause_type, *, retryable, sandbox=None):
    return InfrastructureFailure(
        operation, component="e2b", cause_type=cause_type,
        retryable=retryable, sandbox=sandbox,
    )


async def _bounded_rpc(operation, invoke, *, sandbox, timeout):
    # Keep the controller deadline independent of the remote command timeout.
    async def call():
        async with asyncio.timeout(timeout):
            return await invoke()

    return await rpc(operation, call, sandbox=sandbox)


def _python(script, *args):
    arguments = " ".join(shlex.quote(str(arg)) for arg in args)
    return f"python3 - {arguments} <<'PY'\n{script}\nPY"


_COMMIT_SCRIPT = r'''# x5-checkpoint-commit
import errno
import hashlib
import os
import re
import stat
import sys

NAMESPACE = "__CHECKPOINT_NAMESPACE__"
SNAPSHOT = "__CHECKPOINT_SNAPSHOT__"
LIMIT = __CHECKPOINT_LIMIT__
STAGING = re.compile(r"\." + re.escape(SNAPSHOT) + r"\.[0-9a-f]{32}\.tmp")
BATCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
RUN = re.compile(r"[0-9a-f]{32}")


def fail(code, reason):
    print("FAIL", reason)
    raise SystemExit(code)


def fsync_dir(fd):
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise


def open_dir(parent, name, create):
    if create:
        try:
            os.mkdir(name, 0o700, dir_fd=parent)
        except FileExistsError:
            pass
    try:
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        fail(4, "missing-directory")
    if not stat.S_ISDIR(info.st_mode):
        fail(4, "unsafe-directory")
    try:
        fd = os.open(
            name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent,
        )
    except OSError:
        fail(4, "unsafe-directory")
    if create:
        try:
            os.fchmod(fd, 0o700)
        except OSError:
            os.close(fd)
            fail(4, "permissions")
    return fd


def main():
    if len(sys.argv) != 8:
        fail(2, "arguments")
    source, root, batch, run, size_text, digest, staging = sys.argv[1:8]
    if not BATCH.fullmatch(batch) or not RUN.fullmatch(run) or not STAGING.fullmatch(staging):
        fail(2, "names")
    try:
        size = int(size_text)
    except ValueError:
        fail(2, "size")
    if not 0 < size <= LIMIT or not re.fullmatch(r"[0-9a-f]{64}", digest):
        fail(2, "size-or-digest")

    root_fd = base_fd = batch_fd = run_fd = source_fd = staging_fd = None
    committed = False
    try:
        # Validate the local upload before creating any NFS directory, so a
        # rejected request leaves no namespace residue.
        try:
            source_fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW)
        except OSError:
            fail(3, "source")
        info = os.fstat(source_fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size != size:
            fail(3, "source")

        try:
            root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError:
            fail(4, "unsafe-mount")
        base_fd = open_dir(root_fd, NAMESPACE, True)
        batch_fd = open_dir(base_fd, batch, True)
        run_fd = open_dir(batch_fd, run, True)

        try:
            staging_fd = os.open(
                staging,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600, dir_fd=run_fd,
            )
        except OSError:
            fail(3, "staging")

        hasher = hashlib.sha256()
        copied = 0
        while True:
            chunk = os.read(source_fd, 1024 * 1024)
            if not chunk:
                break
            hasher.update(chunk)
            copied += len(chunk)
            if copied > size:
                fail(3, "size")
            view = memoryview(chunk)
            while view:
                written = os.write(staging_fd, view)
                if written <= 0:
                    fail(3, "write")
                view = view[written:]
        if copied != size or hasher.hexdigest() != digest:
            fail(3, "digest")
        os.fsync(staging_fd)
        os.close(staging_fd)
        staging_fd = None

        # Verify the staged bytes through a fresh descriptor before replacing
        # the last good snapshot.  A failed readback leaves the old target.
        check_fd = os.open(staging, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=run_fd)
        try:
            checked_info = os.fstat(check_fd)
            if not stat.S_ISREG(checked_info.st_mode) or checked_info.st_size != size:
                fail(3, "readback")
            check = hashlib.sha256()
            total = 0
            while True:
                chunk = os.read(check_fd, 1024 * 1024)
                if not chunk:
                    break
                check.update(chunk)
                total += len(chunk)
            if total != size or check.hexdigest() != digest:
                fail(3, "readback")
        finally:
            os.close(check_fd)

        os.replace(staging, SNAPSHOT, src_dir_fd=run_fd, dst_dir_fd=run_fd)
        committed = True
        fsync_dir(run_fd)
        fsync_dir(batch_fd)
        fsync_dir(base_fd)
        fsync_dir(root_fd)
        print("OK", digest, size)
    finally:
        if not committed and run_fd is not None:
            try:
                os.unlink(staging, dir_fd=run_fd)
            except OSError:
                pass
        for fd in (staging_fd, source_fd, run_fd, batch_fd, base_fd, root_fd):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass


main()
'''


_PROBE_SCRIPT = r'''# x5-checkpoint-probe
import os
import re
import stat
import sys

CANDIDATES = (
    ("__CHECKPOINT_NAMESPACE__", "__CHECKPOINT_SNAPSHOT__", True),
    ("__LEGACY_SCRATCH_NAMESPACE__", "__LEGACY_SCRATCH_SNAPSHOT__", False),
)
BATCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
RUN = re.compile(r"[0-9a-f]{32}")


def emit(token, value=None):
    if value is None:
        print(token)
    else:
        print(token, value)
    raise SystemExit(0)


def open_dir(parent, name, create):
    """Open a directory without following symlinks; None when it is absent."""
    if create:
        try:
            os.mkdir(name, 0o700, dir_fd=parent)
        except FileExistsError:
            pass
    try:
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None
    except OSError:
        emit("INVALID")
    if not stat.S_ISDIR(info.st_mode):
        emit("INVALID")
    try:
        return os.open(
            name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent,
        )
    except OSError:
        emit("INVALID")


def probe(root_fd, batch, run, limit, namespace, snapshot, create):
    base_fd = batch_fd = run_fd = None
    try:
        base_fd = open_dir(root_fd, namespace, create)
        if base_fd is None:
            return
        batch_fd = open_dir(base_fd, batch, False)
        if batch_fd is None:
            return
        run_fd = open_dir(batch_fd, run, False)
        if run_fd is None:
            return
        try:
            info = os.stat(snapshot, dir_fd=run_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
        except OSError:
            print("ERROR stat")
            raise SystemExit(1)
        if not stat.S_ISREG(info.st_mode):
            emit("INVALID")
        if info.st_size <= 0:
            emit("INVALID")
        if info.st_size > limit:
            emit("LIMIT", info.st_size)
        emit("OK", f"{namespace} {snapshot} {info.st_size}")
    finally:
        for fd in (run_fd, batch_fd, base_fd):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass


def main():
    if len(sys.argv) != 5:
        emit("INVALID")
    root, batch, run, limit_text = sys.argv[1:5]
    try:
        limit = int(limit_text)
    except ValueError:
        emit("INVALID")
    if limit <= 0 or not BATCH.fullmatch(batch) or not RUN.fullmatch(run):
        emit("INVALID")

    try:
        root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        print("ERROR missing-mount")
        raise SystemExit(1)
    except OSError:
        print("ERROR unsafe-mount")
        raise SystemExit(1)
    try:
        for namespace, snapshot, create in CANDIDATES:
            probe(root_fd, batch, run, limit, namespace, snapshot, create)
        emit("MISSING")
    finally:
        os.close(root_fd)


main()
'''


_CLEAN_SCRIPT = r'''# x5-checkpoint-clean
import errno
import json
import os
import re
import stat
import sys

CANDIDATES = ("__CHECKPOINT_NAMESPACE__", "__LEGACY_SCRATCH_NAMESPACE__")
SNAPSHOTS = ("__CHECKPOINT_SNAPSHOT__", "__LEGACY_SCRATCH_SNAPSHOT__")
STAGING = re.compile(
    r"\.(?:" + "|".join(re.escape(name) for name in SNAPSHOTS)
    + r")\.[0-9a-f]{32}\.tmp"
)
BATCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
RUN = re.compile(r"[0-9a-f]{32}")


def fail(reason):
    print(json.dumps({"error": reason}, separators=(",", ":")))
    raise SystemExit(1)


def emit(report):
    print(json.dumps(report, sort_keys=True, separators=(",", ":")))


def fsync_dir(fd):
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise


def open_child(parent, name):
    return os.open(
        name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent,
    )


def scan_run(run_fd, batch_fd, name, apply, report):
    try:
        entries = sorted(os.listdir(run_fd))
    except OSError:
        fail("list-run")

    planned = []
    remaining = []
    for entry in entries:
        try:
            info = os.stat(entry, dir_fd=run_fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        if entry in SNAPSHOTS or STAGING.fullmatch(entry):
            if stat.S_ISREG(info.st_mode):
                planned.append((entry, "snapshot" if entry in SNAPSHOTS else "staging"))
                continue
            report["skipped"].append(
                {"run": name, "name": entry, "reason": "unsafe-file"},
            )
            remaining.append(entry)
            continue
        remaining.append(entry)

    if apply:
        for entry, reason in planned:
            try:
                os.unlink(entry, dir_fd=run_fd)
            except FileNotFoundError:
                pass
            except OSError:
                fail("unlink")
            report["files"].append({"run": name, "name": entry, "reason": reason})
        fsync_dir(run_fd)
    else:
        for entry, reason in planned:
            report["files"].append({"run": name, "name": entry, "reason": reason})

    if remaining:
        report["leftover"].append({"run": name, "names": remaining})
        return

    report["directories"].append(name)
    if not apply:
        return
    try:
        os.rmdir(name, dir_fd=batch_fd)
    except FileNotFoundError:
        pass
    except OSError as exc:
        if exc.errno != errno.ENOTEMPTY:
            fail("rmdir")
        try:
            leftovers = sorted(os.listdir(run_fd))
        except OSError:
            leftovers = ["<unknown>"]
        report["directories"].pop()
        report["leftover"].append({"run": name, "names": leftovers})
        return
    fsync_dir(batch_fd)


def scan_batch(batch_fd, apply, report):
    try:
        entries = sorted(os.listdir(batch_fd))
    except OSError:
        fail("list-batch")
    for name in entries:
        if not RUN.fullmatch(name):
            report["skipped"].append({"name": name, "reason": "not-run-id"})
            continue
        try:
            info = os.stat(name, dir_fd=batch_fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode):
            report["skipped"].append({"name": name, "reason": "symlink"})
            continue
        if not stat.S_ISDIR(info.st_mode):
            report["skipped"].append({"name": name, "reason": "not-directory"})
            continue
        try:
            run_fd = open_child(batch_fd, name)
        except OSError:
            report["skipped"].append({"name": name, "reason": "unsafe-directory"})
            continue
        try:
            scan_run(run_fd, batch_fd, name, apply, report)
        finally:
            os.close(run_fd)


def scan_namespace(root_fd, namespace, batch, apply, report):
    try:
        namespace_fd = open_child(root_fd, namespace)
    except FileNotFoundError:
        return
    except OSError:
        fail("unsafe-namespace")
    try:
        try:
            batch_fd = open_child(namespace_fd, batch)
        except FileNotFoundError:
            return
        except OSError:
            fail("unsafe-batch")
        try:
            scan_batch(batch_fd, apply, report)
        finally:
            os.close(batch_fd)
    finally:
        os.close(namespace_fd)


def empty_report(namespace):
    return {
        "namespace": namespace, "files": [], "directories": [],
        "skipped": [], "leftover": [],
    }


def main():
    if len(sys.argv) != 4:
        fail("arguments")
    root, batch, flag = sys.argv[1:4]
    if not BATCH.fullmatch(batch) or flag not in ("0", "1"):
        fail("arguments")
    apply = flag == "1"
    reports = []

    root_fd = None
    try:
        try:
            root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except FileNotFoundError:
            fail("missing-mount")
        except OSError:
            fail("unsafe-mount")

        for namespace in CANDIDATES:
            report = empty_report(namespace)
            scan_namespace(root_fd, namespace, batch, apply, report)
            reports.append(report)
    finally:
        if root_fd is not None:
            try:
                os.close(root_fd)
            except OSError:
                pass

    merged = {
        "batch": batch, "apply": apply, "namespaces": reports,
        "files": [], "directories": [], "skipped": [], "leftover": [],
    }
    for report in reports:
        namespace = report["namespace"]
        for key in ("files", "skipped", "leftover"):
            for item in report[key]:
                merged[key].append({"namespace": namespace, **item})
        for name in report["directories"]:
            merged["directories"].append({"namespace": namespace, "run": name})
    emit(merged)


main()
'''


def _render(script):
    return (
        script.replace("__CHECKPOINT_NAMESPACE__", CHECKPOINT_NAMESPACE)
        .replace("__CHECKPOINT_SNAPSHOT__", CHECKPOINT_SNAPSHOT)
        .replace("__LEGACY_SCRATCH_NAMESPACE__", LEGACY_SCRATCH_NAMESPACE)
        .replace("__LEGACY_SCRATCH_SNAPSHOT__", LEGACY_SCRATCH_SNAPSHOT)
        .replace("__CHECKPOINT_LIMIT__", str(CHECKPOINT_LIMIT))
    )


_COMMIT = _render(_COMMIT_SCRIPT)
_PROBE = _render(_PROBE_SCRIPT)
_CLEAN = _render(_CLEAN_SCRIPT)


class CheckpointNFS:
    """Per-batch checkpoint snapshots via short-lived, dedicated storage sandboxes.

    ``session(run_id)`` is lazy: no E2B VM is created until ``load()`` or
    ``save()`` runs.  Each operation uses its own VM, which is unmounted and
    killed before the operation returns.  ``clean()`` uses its own short-lived
    VM, so it can be called without an authoring run.
    """

    def __init__(self, template, pool, batch):
        self.template = _validate_token("template", template)
        self.pool = _validate_token("pool", pool)
        self.batch = validate_batch(batch)

    @asynccontextmanager
    async def session(self, run_id):
        yield _Stash(self, validate_run_id(run_id))

    async def clean(self, *, apply=False):
        """Remove this batch's checkpoints, or report what would be removed.

        ``apply`` defaults to false.  The caller must confirm that no run of
        this batch is active before passing ``apply=True``; this method has no
        way to observe controller state and intentionally does not prompt.
        Both the checkpoint namespace and the legacy scratch namespace are
        scanned; no data is moved or deleted unless ``apply`` is true.
        Returns the JSON report produced inside the storage sandbox.
        """
        if type(apply) is not bool:
            raise TypeError("apply must be a bool")
        storage = _Storage(self)
        try:
            await storage.open()
            result = await self._command(
                storage.sandbox, _python(
                    _CLEAN, MOUNT_DIR, self.batch, "1" if apply else "0",
                ), timeout=CLEAN_TIMEOUT,
            )
            if result.exit_code:
                raise _failure(
                    "checkpoint.clean", "CleanFailed", retryable=False,
                    sandbox=storage.sandbox.sandbox_id,
                )
            try:
                report = json.loads(result.stdout)
            except (TypeError, ValueError, RecursionError):
                raise _failure(
                    "checkpoint.clean", "CleanProtocol", retryable=False,
                    sandbox=storage.sandbox.sandbox_id,
                )
            if not isinstance(report, dict) or report.get("batch") != self.batch:
                raise _failure(
                    "checkpoint.clean", "CleanProtocol", retryable=False,
                    sandbox=storage.sandbox.sandbox_id,
                )
            namespaces = report.get("namespaces")
            if report.get("apply") is not apply or not all(
                isinstance(report.get(key), list)
                for key in ("files", "directories", "skipped", "leftover")
            ) or not isinstance(namespaces, list) or not all(
                isinstance(item, dict)
                and item.get("namespace") in (
                    CHECKPOINT_NAMESPACE, LEGACY_SCRATCH_NAMESPACE,
                )
                for item in namespaces
            ):
                raise _failure(
                    "checkpoint.clean", "CleanProtocol", retryable=False,
                    sandbox=storage.sandbox.sandbox_id,
                )
            return report
        finally:
            await storage.close()

    async def _load(self, sandbox, run_id):
        result = await self._command(
            sandbox, _python(
                _PROBE, MOUNT_DIR, self.batch, run_id, CHECKPOINT_LIMIT,
            ), timeout=PROBE_TIMEOUT,
        )
        if result.exit_code:
            raise _failure(
                "checkpoint.load", "ProbeFailed", retryable=True,
                sandbox=sandbox.sandbox_id,
            )
        fields = (result.stdout or "").split()
        if fields == ["MISSING"]:
            return None
        if fields == ["INVALID"]:
            raise _failure(
                "checkpoint.load", "SnapshotInvalid", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        if len(fields) == 2 and fields[0] == "LIMIT" and fields[1].isdigit():
            raise _failure(
                "checkpoint.load", "SnapshotTooLarge", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        candidates = {
            (CHECKPOINT_NAMESPACE, CHECKPOINT_SNAPSHOT),
            (LEGACY_SCRATCH_NAMESPACE, LEGACY_SCRATCH_SNAPSHOT),
        }
        if len(fields) != 4 or fields[0] != "OK":
            raise _failure(
                "checkpoint.load", "ProbeProtocol", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        namespace, snapshot, size_field = fields[1:]
        if (namespace, snapshot) not in candidates or not size_field.isdigit():
            raise _failure(
                "checkpoint.load", "ProbeProtocol", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        size = int(size_field)
        if not 0 < size <= CHECKPOINT_LIMIT:
            raise _failure(
                "checkpoint.load", "SnapshotInvalid", retryable=False,
                sandbox=sandbox.sandbox_id,
            )

        path = f"{MOUNT_DIR}/{namespace}/{self.batch}/{run_id}/{snapshot}"
        stream = await _bounded_rpc(
            "checkpoint.files_read",
            lambda: sandbox.files.read(path, format="stream", user="root"),
            sandbox=sandbox.sandbox_id, timeout=READ_TIMEOUT,
        )
        data = bytearray()
        end = object()
        try:
            async with asyncio.timeout(READ_TIMEOUT):
                iterator = aiter(stream)
                while True:
                    chunk = await _bounded_rpc(
                        "checkpoint.files_read",
                        lambda: anext(iterator, end),
                        sandbox=sandbox.sandbox_id, timeout=READ_TIMEOUT,
                    )
                    if chunk is end:
                        break
                    if not isinstance(chunk, (bytes, bytearray)):
                        raise _failure(
                            "checkpoint.load", "StreamProtocol", retryable=False,
                            sandbox=sandbox.sandbox_id,
                        )
                    if len(data) + len(chunk) > CHECKPOINT_LIMIT:
                        raise _failure(
                            "checkpoint.load", "SnapshotTooLarge", retryable=False,
                            sandbox=sandbox.sandbox_id,
                        )
                    data.extend(chunk)
        finally:
            close = getattr(stream, "aclose", None)
            if close:
                with suppress(Exception):
                    await _bounded_rpc(
                        "checkpoint.files_close", close,
                        sandbox=sandbox.sandbox_id, timeout=STREAM_CLEANUP_TIMEOUT,
                    )
        if len(data) != size:
            raise _failure(
                "checkpoint.load", "SnapshotCorrupt", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        return bytes(data)

    async def _save(self, sandbox, run_id, data):
        digest = hashlib.sha256(data).hexdigest()
        source, directory = await self._upload(sandbox, data)
        staging = f".{CHECKPOINT_SNAPSHOT}.{uuid4().hex}.tmp"
        try:
            result = await self._command(
                sandbox, _python(
                    _COMMIT, source, MOUNT_DIR, self.batch, run_id,
                    len(data), digest, staging,
                ), timeout=COMMAND_TIMEOUT,
            )
        finally:
            with suppress(Exception):
                await self._command(
                    sandbox, f"set +e; rm -rf -- {shlex.quote(directory)}",
                    timeout=SANDBOX_CLEANUP_TIMEOUT,
                )
        if result.exit_code == 0:
            fields = (result.stdout or "").split()
            if fields != ["OK", digest, str(len(data))]:
                raise _failure(
                    "checkpoint.commit", "CommitProtocol", retryable=False,
                    sandbox=sandbox.sandbox_id,
                )
            return
        # 2 = invalid request, 3 = source/digest/readback mismatch,
        # 4 = an unsafe path component.  These are deterministic.
        if result.exit_code in (2, 3, 4):
            raise _failure(
                "checkpoint.commit", "SnapshotRejected", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        raise _failure(
            "checkpoint.commit", "CommitFailed", retryable=True,
            sandbox=sandbox.sandbox_id,
        )

    async def _upload(self, sandbox, data):
        result = await self._command(
            sandbox, "set -eu; umask 077; mktemp -d /tmp/x5-checkpoint.XXXXXXXX",
            timeout=MOUNT_CHECK_TIMEOUT,
        )
        if result.exit_code:
            raise _failure(
                "checkpoint.upload", "UploadDirectory", retryable=True,
                sandbox=sandbox.sandbox_id,
            )
        directory = (result.stdout or "").strip()
        if not re.fullmatch(r"/tmp/x5-checkpoint\.[A-Za-z0-9]{8}", directory):
            raise _failure(
                "checkpoint.upload", "UploadDirectory", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        source = f"{directory}/{CHECKPOINT_SNAPSHOT}"
        try:
            await _bounded_rpc(
                "checkpoint.files_write",
                lambda: sandbox.files.write(source, data, user="root"),
                sandbox=sandbox.sandbox_id, timeout=COMMAND_TIMEOUT,
            )
        except BaseException:
            with suppress(Exception):
                await self._command(
                    sandbox, f"set +e; rm -rf -- {shlex.quote(directory)}",
                    timeout=SANDBOX_CLEANUP_TIMEOUT,
                )
            raise
        return source, directory

    async def _assert_isolated(self, sandbox):
        names = " ".join(_CREDENTIALS)
        result = await self._command(
            sandbox,
            "set -eu; umask 077; "
            f"for name in {names}; do "
            'eval "value=\\${$name-}"; [ -z "$value" ] || exit 9; '
            "done",
            timeout=MOUNT_CHECK_TIMEOUT,
        )
        if result.exit_code == 9:
            raise _failure(
                "checkpoint.isolation", "CredentialsPresent", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        if result.exit_code:
            raise _failure(
                "checkpoint.isolation", "IsolationCheckFailed", retryable=True,
                sandbox=sandbox.sandbox_id,
            )

    async def _mount(self, sandbox):
        prepare = await self._command(
            sandbox,
            "set -eu; umask 077; "
            f"test ! -L {MOUNT_DIR}; mkdir -p -- {MOUNT_DIR}; "
            f"test ! -L {MOUNT_DIR}; "
            f"if mountpoint -q {MOUNT_DIR}; then "
            f"findmnt -n -o SOURCE --target {MOUNT_DIR}; "
            "else echo UNMOUNTED; fi",
            timeout=MOUNT_CHECK_TIMEOUT,
        )
        if prepare.exit_code:
            raise _failure(
                "checkpoint.mount", "MountCheckFailed", retryable=True,
                sandbox=sandbox.sandbox_id,
            )
        state = (prepare.stdout or "").strip()
        if state == NFS_SOURCE:
            return
        if state != "UNMOUNTED":
            # Never silently reuse or replace a mount from another export.
            raise _failure(
                "checkpoint.mount", "WrongMount", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        result = await self._command(
            sandbox,
            "set -eu; umask 077; "
            "timeout -k 5 60 mount -t nfs "
            f"-o {MOUNT_OPTIONS} {shlex.quote(NFS_SOURCE)} {MOUNT_DIR}; "
            f"test \"$(findmnt -n -o SOURCE --target {MOUNT_DIR})\" = "
            f"{shlex.quote(NFS_SOURCE)}",
            timeout=MOUNT_TIMEOUT,
        )
        if result.exit_code:
            raise _failure(
                "checkpoint.mount", "MountFailed", retryable=True,
                sandbox=sandbox.sandbox_id,
            )

    async def _unmount(self, sandbox):
        with suppress(Exception):
            await self._command(
                sandbox,
                "set +e; "
                f"if mountpoint -q {MOUNT_DIR}; then "
                f"umount {MOUNT_DIR} 2>/dev/null || umount -l {MOUNT_DIR} 2>/dev/null; "
                "fi; "
                f"rmdir {MOUNT_DIR} 2>/dev/null; exit 0",
                timeout=SANDBOX_CLEANUP_TIMEOUT,
            )

    async def _command(self, sandbox, command, *, timeout):
        from e2b.sandbox.commands.command_handle import CommandExitException

        async def invoke():
            try:
                return await sandbox.commands.run(
                    command, user="root", timeout=timeout,
                )
            except CommandExitException as exc:
                # A remote nonzero exit is a result, not an RPC failure.
                return exc

        return await _bounded_rpc(
            "checkpoint.commands_run", invoke,
            sandbox=sandbox.sandbox_id, timeout=timeout + 10,
        )


# Backward-compatible class name used by older callers.
ScratchNFS = CheckpointNFS


class _Stash:
    def __init__(self, owner, run_id):
        self._owner = owner
        self.run_id = run_id

    async def load(self):
        storage = _Storage(self._owner)
        try:
            await storage.open()
            return await self._owner._load(storage.sandbox, self.run_id)
        finally:
            await storage.close()

    async def save(self, data):
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("checkpoint snapshot must be bytes or bytearray")
        if not 0 < len(data) <= CHECKPOINT_LIMIT:
            raise ValueError(f"checkpoint snapshot must be 1..{CHECKPOINT_LIMIT} bytes")
        payload = bytes(data)
        storage = _Storage(self._owner)
        try:
            await storage.open()
            await self._owner._save(storage.sandbox, self.run_id, payload)
        finally:
            await storage.close()


class _Storage:
    def __init__(self, owner):
        self.owner = owner
        self.sandbox = None

    async def open(self):
        if self.sandbox is not None:
            return
        from e2b import AsyncSandbox

        sandbox = await _bounded_rpc(
            "checkpoint.create",
            lambda: AsyncSandbox.create(
                template=self.owner.template,
                timeout=SANDBOX_TIMEOUT,
                api_headers={"X-E2B-Pool": self.owner.pool},
                secure=True,
                # This is the storage sandbox's own egress policy.  It is the
                # only host it may reach; no model gateway is allowed here.
                network={
                    "allow_out": [NFS_SERVER],
                    "deny_out": ["0.0.0.0/0"],
                },
                metadata={
                    "x5.role": "scratch-storage",
                    "x5.batch": self.owner.batch,
                },
            ),
            sandbox=None, timeout=CREATE_TIMEOUT,
        )
        self.sandbox = sandbox
        try:
            await self.owner._assert_isolated(sandbox)
            await self.owner._mount(sandbox)
        except BaseException:
            await self.close()
            raise

    async def close(self):
        sandbox, self.sandbox = self.sandbox, None
        if sandbox is None:
            return
        # The operation deadline can fire during teardown. Finish the bounded
        # cleanup before propagating cancellation so the VM is not orphaned.
        cleanup = asyncio.create_task(self._close(sandbox))
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            await cleanup
            raise

    async def _close(self, sandbox):
        with suppress(Exception):
            await self.owner._unmount(sandbox)
        with suppress(Exception):
            await _bounded_rpc(
                "checkpoint.kill", sandbox.kill,
                sandbox=sandbox.sandbox_id, timeout=SANDBOX_CLEANUP_TIMEOUT,
            )


__all__ = [
    "CHECKPOINT_LIMIT",
    "CHECKPOINT_NAMESPACE",
    "CHECKPOINT_SNAPSHOT",
    "CheckpointNFS",
    "LEGACY_SCRATCH_NAMESPACE",
    "LEGACY_SCRATCH_SNAPSHOT",
    "SCRATCH_LIMIT",
    "SCRATCH_NAMESPACE",
    "SCRATCH_SNAPSHOT",
    "ScratchNFS",
    "validate_batch",
    "validate_run_id",
]
