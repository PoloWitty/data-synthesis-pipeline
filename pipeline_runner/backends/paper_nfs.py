"""Read-only authoring access to approved papers already stored on the E2B NFS.

The controller keeps only a small reference manifest for such a paper.  The
paper and its attachments stay on the assigned project NFS export; the build
sandbox mounts the exact approved version directory read-only for the lifetime
of the VM.  Audit never receives this mount or the NFS network allowance.

An ingest-produced reference directory contains exactly one
``.x5-paper.json`` file::

    {"schema": "x5-paper-nfs-v1",
     "paper_id": "paper-d353af8fa1bc10759d907e95",
     "nfs_path": "x5-papers-v1/paper-d353.../<sha256>",
     "sha256": "<sha256>",
     "verify_contents": true}

``nfs_path`` is relative to the assigned export subdirectory.  It must name the
exact paper version directory so the sandbox cannot see sibling papers.  The
final path component is normally the content digest; a different digest may be
passed for layouts that do not use a content-addressed directory name.  The
digest is part of the resume identity, and the existing paper-store
immutability check rejects a changed reference for the same paper ID.

``paper_ingest.PaperIngest`` writes local approved files directly to a scoped
NFS staging directory and verifies the same tree digest before publishing.
External references may set ``verify_contents=false`` only when the operator
guarantees that the version directory is immutable.
"""

import errno
import ipaddress
import json
import re
import shlex
import shutil
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from uuid import uuid4

from ..packaging.artifacts import ArtifactError, read_json
from ..runtime.failures import InfrastructureFailure
from .scratch_nfs import NFS_EXPORT, NFS_SERVER

PAPER_REFERENCE = ".x5-paper.json"
PAPER_SCHEMA = "x5-paper-nfs-v1"
PAPER_NAMESPACE = "x5-papers-v1"
PAPER_MOUNT_DIR = "/opt/x5-paper"
MOUNT_TIMEOUT = 75
MOUNT_CHECK_TIMEOUT = 30
COMMAND_TIMEOUT = 120
SHA256 = re.compile(r"[0-9a-f]{64}")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
COMPONENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
MOUNT_OPTIONS = (
    "ro,vers=3,tcp,soft,timeo=150,retrans=2,nolock,async,"
    "mountproto=tcp,rsize=1048576,wsize=1048576,retry=0,"
    "nosuid,nodev,noexec"
)


def _normalized_path(value):
    if not isinstance(value, str) or not value:
        raise ValueError("NFS paper path must be a non-empty string")
    if len(value) > 1024 or any(ord(char) < 33 or ord(char) == 127 for char in value):
        raise ValueError("NFS paper path contains whitespace, control or non-ASCII characters")
    if "\\" in value or "//" in value or value.endswith("/"):
        raise ValueError("NFS paper path must use single '/' separators")
    text = value
    prefix = f"{NFS_SERVER}:{NFS_EXPORT}"
    if text.startswith(prefix + "/"):
        text = text[len(prefix) + 1:]
    elif text.startswith(NFS_EXPORT + "/"):
        text = text[len(NFS_EXPORT) + 1:]
    elif text.startswith(f"{NFS_SERVER}:"):
        raise ValueError(f"NFS paper path must be under {NFS_EXPORT}")
    if text.startswith("/"):
        raise ValueError(f"NFS paper path must be under {NFS_EXPORT}")
    path = PurePosixPath(text)
    if path.is_absolute():
        raise ValueError(f"NFS paper path must be relative to {NFS_EXPORT}")
    if not path.parts or any(
        part in {"", ".", ".."} or not COMPONENT.fullmatch(part) for part in path.parts
    ):
        raise ValueError("NFS paper path must contain safe single path components")
    return path.as_posix()


@dataclass(frozen=True)
class PaperNFS:
    """An approved paper version directory on the E2B NFS export.

    ``verify`` means the mount must hash the remote tree with the same
    ``release_digest`` algorithm before the agent starts.  Ingest-produced
    references set it; an external ``--paper-nfs`` path may omit it only when
    the operator guarantees that the version directory is immutable.
    """

    paper_id: str
    path: str
    digest: str
    verify: bool = False

    def __post_init__(self):
        if not isinstance(self.paper_id, str) or not NAME.fullmatch(self.paper_id):
            raise ValueError("Invalid NFS paper ID")
        object.__setattr__(self, "path", _normalized_path(self.path))
        if not isinstance(self.digest, str) or not SHA256.fullmatch(self.digest):
            raise ValueError("NFS paper digest must be 64 lowercase hexadecimal characters")
        final = PurePosixPath(self.path).parts[-1]
        if SHA256.fullmatch(final) and final != self.digest:
            raise ValueError("NFS paper path digest disagrees with the supplied SHA-256")

    @classmethod
    def parse(cls, path, paper_id, digest=None, verify=None):
        """Build a reference from an export-relative or absolute NFS path.

        Paths inside the runner's ``x5-papers-v1`` ingest namespace are checked
        by default.  An explicit digest also enables the check.  Other external
        paths are treated as immutable unless ``verify=True`` is passed.
        """
        normalized = _normalized_path(path)
        if digest is None:
            final = PurePosixPath(normalized).parts[-1]
            if not SHA256.fullmatch(final):
                raise ValueError(
                    "NFS paper path must end in a content SHA-256 or a digest must be supplied"
                )
            digest = final
        if verify is None:
            parts = PurePosixPath(normalized).parts
            verify = digest != parts[-1] or PAPER_NAMESPACE in parts
        return cls(paper_id=paper_id, path=normalized, digest=digest, verify=bool(verify))

    @property
    def source(self):
        return f"{NFS_SERVER}:{NFS_EXPORT}/{self.path}"

    def manifest(self):
        return {
            "schema": PAPER_SCHEMA,
            "paper_id": self.paper_id,
            "nfs_path": self.path,
            "sha256": self.digest,
            "verify_contents": self.verify,
        }

    def manifest_bytes(self):
        return (json.dumps(self.manifest(), ensure_ascii=True, sort_keys=True) + "\n").encode()


def write_paper_reference(directory, reference):
    """Write the canonical reference manifest into a new private directory."""
    if not isinstance(reference, PaperNFS):
        raise ArtifactError("Expected an NFS paper reference")
    directory = Path(directory)
    if directory.is_symlink() or not directory.is_dir():
        raise ArtifactError("Paper reference directory is not a regular directory")
    marker = directory / PAPER_REFERENCE
    if marker.exists() or marker.is_symlink():
        raise ArtifactError("Paper reference already exists")
    fd = marker.open("xb")
    try:
        fd.write(reference.manifest_bytes())
        fd.flush()
    finally:
        fd.close()
    marker.chmod(0o600)
    return marker


def materialize_paper_reference(parent, reference):
    """Create or validate ``<parent>/<paper-id>/`` for an NFS paper reference.

    This is the controller-side store shared by the managed workspace and a
    standalone run.  It never copies paper bytes and never overwrites a
    different reference for the same paper ID.
    """
    if not isinstance(reference, PaperNFS):
        raise ArtifactError("Expected an NFS paper reference")
    parent = Path(parent)
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if parent.is_symlink() or not parent.is_dir():
        raise ArtifactError("Paper reference root is not a regular directory")
    target = parent / reference.paper_id
    if target.exists() or target.is_symlink():
        if target.is_symlink() or not target.is_dir():
            raise ArtifactError("Paper reference is not a regular directory")
        existing = read_paper_reference(target)
        if existing != reference:
            raise ArtifactError("Paper content changed for an existing paper ID")
        marker = target / PAPER_REFERENCE
        if marker.read_bytes() != reference.manifest_bytes():
            raise ArtifactError("Paper content changed for an existing paper ID")
        if marker.stat().st_mode & 0o777 != 0o600:
            marker.chmod(0o600)
        return target
    staging = parent / f".{reference.paper_id}.{uuid4().hex}.tmp"
    try:
        staging.mkdir(mode=0o700)
        write_paper_reference(staging, reference)
        try:
            staging.rename(target)
        except OSError as exc:
            if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                raise
    finally:
        if staging.exists() and not staging.is_symlink():
            shutil.rmtree(staging, ignore_errors=True)
            if staging.is_symlink():
                staging.unlink(missing_ok=True)
    existing = read_paper_reference(target)
    if existing != reference:
        raise ArtifactError("Stored paper does not match its NFS reference")
    return target


def standalone_paper_reference(run_dir, reference):
    """Controller-side reference directory for a run without a managed workspace."""
    run_dir = Path(run_dir)
    if run_dir.name in {"", ".", ".."}:
        raise ArtifactError("Invalid standalone run directory")
    return materialize_paper_reference(
        run_dir.parent / f".{run_dir.name}.paper", reference,
    )


def read_paper_reference(value):
    """Return the NFS reference for a paper directory, or ``None`` for a local tree."""
    if isinstance(value, PaperNFS):
        return value
    if value is None:
        return None
    directory = Path(value)
    marker = directory / PAPER_REFERENCE
    if marker.is_symlink() or (marker.exists() and not marker.is_file()):
        raise ArtifactError("Invalid NFS paper reference file")
    if not marker.exists():
        return None
    record = read_json(marker)
    if record.get("schema") != PAPER_SCHEMA:
        raise ArtifactError("Unsupported NFS paper reference schema")
    verify = record.get("verify_contents", False)
    if type(verify) is not bool:
        raise ArtifactError("Invalid NFS paper reference")
    try:
        return PaperNFS(
            paper_id=record.get("paper_id"), path=record.get("nfs_path"),
            digest=record.get("sha256"), verify=verify,
        )
    except ValueError as exc:
        raise ArtifactError("Invalid NFS paper reference") from exc


_DIGEST_SCRIPT = r'''# x5-paper-digest
import hashlib
import json
import os
import stat
import sys

MAX_BYTES = __MAX_BYTES__
MAX_FILES = __MAX_FILES__


def fail(reason):
    print("ERROR", reason)
    raise SystemExit(1)


def main():
    if len(sys.argv) != 2:
        fail("arguments")
    root = sys.argv[1]
    try:
        info = os.lstat(root)
    except OSError:
        fail("read")
    if not stat.S_ISDIR(info.st_mode):
        fail("unsafe-root")
    total = 0
    records = []
    try:
        for base, dirs, files in os.walk(root, topdown=True, followlinks=False):
            dirs.sort()
            files.sort()
            for name in dirs:
                path = os.path.join(base, name)
                info = os.lstat(path)
                if not stat.S_ISDIR(info.st_mode):
                    fail("unsafe-entry")
            for name in files:
                path = os.path.join(base, name)
                info = os.lstat(path)
                if not stat.S_ISREG(info.st_mode):
                    fail("unsafe-entry")
                total += info.st_size
                if total > MAX_BYTES:
                    fail("too-large")
                if len(records) >= MAX_FILES:
                    fail("too-many-files")
                digest = hashlib.sha256()
                with open(path, "rb") as stream:
                    while True:
                        chunk = stream.read(1024 * 1024)
                        if not chunk:
                            break
                        digest.update(chunk)
                rel = os.path.relpath(path, root).replace(os.sep, "/")
                records.append([rel, info.st_mode & 0o777, digest.hexdigest()])
    except OSError:
        fail("read")
    records.sort(key=lambda record: record[0])
    tree = hashlib.sha256()
    for record in records:
        tree.update(json.dumps(record, ensure_ascii=True).encode() + b"\n")
    print(tree.hexdigest())


main()
'''


def digest_command(directory):
    """Shell command that prints the release-compatible tree digest."""
    from ..packaging.artifacts import PAPER_MAX_BYTES, PAPER_MAX_FILES

    script = (
        _DIGEST_SCRIPT.replace("__MAX_BYTES__", str(PAPER_MAX_BYTES))
        .replace("__MAX_FILES__", str(PAPER_MAX_FILES))
    )
    return f"python3 -I - {shlex.quote(str(directory))} <<'PY'\n{script}\nPY"


async def verify_paper_digest(environment, reference, directory=PAPER_MOUNT_DIR):
    """Check the mounted tree against the reference digest before the agent starts."""
    if not reference.verify:
        return
    result = await environment.exec(
        digest_command(directory), cwd="/", user="root", timeout_sec=COMMAND_TIMEOUT,
    )
    digest = (result.stdout or "").strip().rsplit("\n", 1)[-1]
    if result.return_code or digest != reference.digest:
        raise ArtifactError("NFS paper contents do not match the approved digest")


def _failure(operation, cause_type, *, retryable, sandbox=None):
    return InfrastructureFailure(
        operation, component="e2b", cause_type=cause_type,
        retryable=retryable, sandbox=sandbox,
    )


def _sandbox_id(environment):
    return getattr(getattr(environment, "sandbox", None), "sandbox_id", None)


async def _mount_state(environment):
    return await environment.exec(
        "set -eu; umask 077; "
        f"test -d /opt; test ! -L /opt; "
        "[ \"$(stat -c %u /opt)\" = 0 ]; "
        "[ $(( 0$(stat -c %a /opt) & 0022 )) -eq 0 ]; "
        f"test ! -L {PAPER_MOUNT_DIR}; "
        f"if mountpoint -q {PAPER_MOUNT_DIR}; then "
        f"findmnt -n -o SOURCE --target {PAPER_MOUNT_DIR}; "
        "else echo UNMOUNTED; fi",
        cwd="/", user="root", timeout_sec=MOUNT_CHECK_TIMEOUT,
    )


async def _verify_mounted(environment, reference):
    result = await environment.exec(
        "set -eu; "
        f"test \"$(findmnt -n -o SOURCE --target {PAPER_MOUNT_DIR})\" = "
        f"{shlex.quote(reference.source)}; "
        f"options=$(findmnt -n -o OPTIONS --target {PAPER_MOUNT_DIR}); "
        "case \",$options,\" in *,ro,*) ;; *) exit 11 ;; esac; "
        f"test -n \"$(find {PAPER_MOUNT_DIR} -mindepth 1 -maxdepth 1 -print -quit)\"; "
        f"test -z \"$(find {PAPER_MOUNT_DIR} -mindepth 1 ! -type d ! -type f -print -quit)\"",
        cwd="/", user="root", timeout_sec=COMMAND_TIMEOUT,
    )
    if result.return_code:
        raise _failure(
            "paper_nfs.mount", "PaperMountInvalid", retryable=True,
            sandbox=_sandbox_id(environment),
        )


async def mount_paper(environment, reference):
    """Mount one approved paper version read-only for this VM, or reuse it."""
    if not isinstance(reference, PaperNFS):
        raise ArtifactError("Expected an NFS paper reference")
    state = await _mount_state(environment)
    if state.return_code:
        raise _failure(
            "paper_nfs.mount", "PaperMountCheckFailed", retryable=True,
            sandbox=_sandbox_id(environment),
        )
    current = (state.stdout or "").strip().rsplit("\n", 1)[-1]
    if current == reference.source:
        await _verify_mounted(environment, reference)
        if getattr(environment, "paper_verified", None) != (reference.source, reference.digest):
            await verify_paper_digest(environment, reference)
            environment.paper_verified = (reference.source, reference.digest)
        environment.paper_mount = (reference.source, PAPER_MOUNT_DIR)
        return PAPER_MOUNT_DIR
    if current != "UNMOUNTED":
        # A stale mount from another paper version must never be reused.
        environment.paper_verified = None
        await environment.exec(
            f"set +e; umount {PAPER_MOUNT_DIR} 2>/dev/null || "
            f"umount -l {PAPER_MOUNT_DIR} 2>/dev/null; exit 0",
            cwd="/", user="root", timeout_sec=COMMAND_TIMEOUT,
        )
    result = await environment.exec(
        "set -eu; umask 077; "
        f"test ! -L {PAPER_MOUNT_DIR}; "
        f"install -d -m 0555 -o root -g root {PAPER_MOUNT_DIR}; "
        "timeout -k 5 60 mount -t nfs "
        f"-o {MOUNT_OPTIONS} {shlex.quote(reference.source)} {PAPER_MOUNT_DIR}",
        cwd="/", user="root", timeout_sec=MOUNT_TIMEOUT,
    )
    if result.return_code:
        await _unmount(environment)
        raise _failure(
            "paper_nfs.mount", "PaperMountFailed", retryable=True,
            sandbox=_sandbox_id(environment),
        )
    try:
        await _verify_mounted(environment, reference)
    except BaseException:
        await _unmount(environment)
        raise
    try:
        await verify_paper_digest(environment, reference)
        environment.paper_verified = (reference.source, reference.digest)
    except BaseException:
        await _unmount(environment)
        raise
    environment.paper_mount = (reference.source, PAPER_MOUNT_DIR)
    return PAPER_MOUNT_DIR


async def _unmount(environment):
    with suppress(Exception):
        await environment.exec(
            "set +e; "
            f"if mountpoint -q {PAPER_MOUNT_DIR}; then "
            f"umount {PAPER_MOUNT_DIR} 2>/dev/null || "
            f"umount -l {PAPER_MOUNT_DIR} 2>/dev/null; "
            "fi; exit 0",
            cwd="/", user="root", timeout_sec=COMMAND_TIMEOUT,
        )


async def bind_paper(environment, mount, target):
    """Bind-mount the read-only NFS paper tree onto a real stage directory.

    Exposing ``inbox/paper`` as a bind mount rather than a symlink ensures
    standard tools like ``find inbox`` traverse it without ``-L``.
    """
    target = str(target)
    parent = str(PurePosixPath(target).parent)
    result = await environment.exec(
        "set -eu; "
        f"test ! -L {shlex.quote(parent)}; mkdir -p -- {shlex.quote(parent)}; "
        f"test ! -L {shlex.quote(target)}; "
        f"if mountpoint -q {shlex.quote(target)}; then umount {shlex.quote(target)}; fi; "
        f"rm -rf -- {shlex.quote(target)}; "
        f"install -d -m 0555 -o root -g root {shlex.quote(target)}; "
        f"mount --bind {shlex.quote(mount)} {shlex.quote(target)}; "
        f"mount -o remount,ro,bind,nosuid,nodev,noexec {shlex.quote(target)}",
        cwd="/", user="root", timeout_sec=MOUNT_CHECK_TIMEOUT,
    )
    if result.return_code:
        raise ArtifactError("Could not bind-mount the approved NFS paper into the stage")
    binds = getattr(environment, "paper_binds", None)
    if binds is None:
        binds = set()
        environment.paper_binds = binds
    binds.add(target)


async def unbind_paper(environment, target):
    """Unmount a previously created stage bind mount before workspace cleanup."""
    binds = getattr(environment, "paper_binds", None)
    target = str(target)
    if not binds or target not in binds:
        return
    binds.discard(target)
    with suppress(Exception):
        await environment.exec(
            "set +e; "
            f"if mountpoint -q {shlex.quote(target)}; then "
            f"umount {shlex.quote(target)} 2>/dev/null || "
            f"umount -l {shlex.quote(target)} 2>/dev/null; "
            "fi; "
            f"rmdir {shlex.quote(target)} 2>/dev/null; exit 0",
            cwd="/", user="root", timeout_sec=MOUNT_CHECK_TIMEOUT,
        )


async def release_paper(environment):
    """Unmount any stage bind mounts and the paper before its authoring VM is destroyed."""
    for target in list(getattr(environment, "paper_binds", ())):
        await unbind_paper(environment, target)
    mount = getattr(environment, "paper_mount", None)
    environment.paper_mount = None
    environment.paper_verified = None
    if not mount:
        return
    await _unmount(environment)


def validate_server(value):
    """Return a single IPv4 NFS server address, for the egress allowlist."""
    try:
        address = ipaddress.IPv4Address(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("NFS server must be an IPv4 address") from exc
    if address.is_unspecified or address.is_loopback or address.is_multicast:
        raise ValueError("NFS server must be a usable unicast IPv4 address")
    return str(address)


__all__ = [
    "NFS_EXPORT",
    "NFS_SERVER",
    "PAPER_MOUNT_DIR",
    "PAPER_NAMESPACE",
    "PAPER_REFERENCE",
    "PAPER_SCHEMA",
    "PaperNFS",
    "bind_paper",
    "digest_command",
    "materialize_paper_reference",
    "mount_paper",
    "read_paper_reference",
    "release_paper",
    "standalone_paper_reference",
    "unbind_paper",
    "validate_server",
    "verify_paper_digest",
    "write_paper_reference",
]
