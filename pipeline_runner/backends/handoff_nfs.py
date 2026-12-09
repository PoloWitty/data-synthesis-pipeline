"""Private, one-transfer-at-a-time bridge to a controller-mounted NFS export."""

import hashlib
import os
import re
import shlex
import stat
import subprocess
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory

from ..packaging.artifacts import ArtifactError
from ..runtime.failures import InfrastructureFailure, report_issue
from .scratch_nfs import NFS_SOURCE

NAMESPACE = "x5-handoff-v1"
MOUNT_OPTIONS = "vers=3,tcp,soft,timeo=150,retrans=2,nolock,mountproto=tcp,retry=0,nosuid,nodev,noexec"
COPY_TIMEOUT = 120
_GUEST_ARCHIVE = re.compile(r"/tmp/x5-handoff\.[A-Za-z0-9]{10}/archive")
_RECEIPT = re.compile(r"([1-9][0-9]*) ([a-f0-9]{64})")

# Only this reader sees the agent-controlled path. It runs as the agent, so
# replacing an ancestor of the tar path cannot make root read a private file.
_READ_GUEST = """
import os, shutil, stat, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
with os.fdopen(fd, 'rb') as source:
    info = os.fstat(source.fileno())
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        sys.exit(2)
    shutil.copyfileobj(source, sys.stdout.buffer, 1024 * 1024)
"""

_COPY_GUEST = """
import hashlib, os, pwd, stat, subprocess, sys
from pathlib import Path

def copy(source, target, limit):
    size = 0
    digest = hashlib.sha256()
    while chunk := source.read(1024 * 1024):
        size += len(chunk)
        if size > limit:
            sys.exit(42)
        digest.update(chunk)
        target.write(chunk)
    if not size:
        sys.exit(43)
    return size, digest.hexdigest()

direction, directory, exchange, user, arg, cap = sys.argv[1:7]
base = Path(directory)
mount = base / 'nfs' / exchange
if mount.resolve(strict=True) != mount or not mount.is_dir():
    sys.exit(44)
limit = int(cap)
if direction == 'in':
    account = pwd.getpwnam(user)
    fd = os.open(mount / 'archive', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as source, (base / 'archive').open('xb') as target:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            sys.exit(44)
        size, sha = copy(source, target, limit)
        if size != limit or sha != arg:
            sys.exit(43)
        # Verify once, then let the stage read the copy without owning it.
        os.fchown(target.fileno(), 0, account.pw_gid)
        os.fchmod(target.fileno(), 0o440 if account.pw_uid else 0o400)
else:
    owner = mount.stat()
    account = pwd.getpwnam(user)
    with subprocess.Popen(
        [sys.executable, '-I', '-c', sys.argv[7], arg],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, env={}, cwd='/',
        user=account.pw_uid, group=account.pw_gid, extra_groups=[],
    ) as reader:
        try:
            with (mount / 'partial').open('xb') as target:
                size, sha = copy(reader.stdout, target, limit)
                if reader.wait() != 0:
                    sys.exit(43)
                os.fchown(target.fileno(), owner.st_uid, owner.st_gid)
                target.flush()
                os.fsync(target.fileno())
        finally:
            if reader.poll() is None:
                reader.kill()
    (mount / 'partial').rename(mount / 'archive')
    fd = os.open(mount, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    print(size, sha)
"""


def mounted_root(path):
    path = Path(path).absolute()
    if path.resolve() != path or not path.is_dir():
        raise ValueError("Handoff NFS root must be an existing path without symlinks")
    result = subprocess.run(
        ["findmnt", "-rn", "-M", str(path), "-o", "SOURCE,FSTYPE,OPTIONS"],
        capture_output=True, text=True, timeout=10, check=False,
    )
    fields = result.stdout.strip().split()
    if (result.returncode or len(fields) != 3 or fields[0] != NFS_SOURCE
            or fields[1] not in ("nfs", "nfs4") or "rw" not in fields[2].split(",")):
        raise ValueError("Handoff root must be a read-write mount of the assigned E2B NFS export")
    return path


def _exchange_script(exchange, *, direction, user, arg, limit):
    # In/out mounts are visible only inside the root-owned mktemp directory.
    # The mount daemon can reject direct sub-mounts of 0700 directories; mount
    # the assigned project export and pass only our exchange directory to Python.
    # Uploads expose just a verified local file to the agent after unmounting.
    mount_mode = "ro" if direction == "in" else "rw"
    worker = shlex.join(["/usr/bin/python3", "-I", "-c", _COPY_GUEST, direction])
    args = shlex.join([exchange, user, arg, str(limit), _READ_GUEST])
    keep = (
        'umount "$dir/nfs"; rmdir "$dir/nfs"; chmod 0711 "$dir"; '
        'trap - EXIT; printf "%s\\n" "$dir/archive"'
        if direction == "in" else ":"
    )
    return (
        "set -eu; umask 077; PATH=/usr/sbin:/usr/bin:/sbin:/bin; export PATH; "
        'dir=$(mktemp -d /tmp/x5-handoff.XXXXXXXXXX); '
        'cleanup() { if mountpoint -q "$dir/nfs"; then umount "$dir/nfs" || umount -l "$dir/nfs"; fi; '
        'rm -f -- "$dir/archive"; rmdir -- "$dir/nfs" "$dir" 2>/dev/null || true; }; '
        'trap cleanup EXIT; mkdir "$dir/nfs"; '
        f'timeout -k 5 45 mount -t nfs -o {mount_mode},{MOUNT_OPTIONS} {shlex.quote(NFS_SOURCE)} "$dir/nfs"; '
        f'test "$(findmnt -rn -o SOURCE -M "$dir/nfs")" = {shlex.quote(NFS_SOURCE)}; '
        'options=,$(findmnt -rn -o OPTIONS -M "$dir/nfs"),; '
        f'for option in {mount_mode} nosuid nodev noexec; do '
        'case "$options" in *,"$option",*) ;; *) exit 44;; esac; done; '
        f'{worker} "$dir" {args}; {keep}'
    )


def _failure(env, direction, cause):
    failure = InfrastructureFailure(
        f"handoff_nfs.{direction}", component="nfs", cause_type=cause,
        retryable=True, sandbox=env.sandbox_id,
    )
    report_issue("handoff_transfer_failed", failure)
    return failure


class NFSHandoff:
    def __init__(self, root):
        self.root = mounted_root(root)
        self.directory = self.root / NAMESPACE
        self.directory.mkdir(mode=0o700, exist_ok=True)
        info = self.directory.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077 or self.directory.is_mount()):
            raise ValueError("Handoff exchange directory must be private and owned by the runner")

    async def _copy(self, env, directory, *, direction, user, arg, limit):
        try:
            result = await env.exec(
                _exchange_script(f"{NAMESPACE}/{directory.name}", direction=direction, user=user, arg=arg, limit=limit),
                cwd="/", user="root", timeout_sec=COPY_TIMEOUT,
            )
        except (InfrastructureFailure, OSError) as exc:
            cause = exc.cause_type if isinstance(exc, InfrastructureFailure) else type(exc).__name__
            raise _failure(env, direction, cause) from exc
        if result.return_code == 0:
            return (result.stdout or "").strip()
        if direction == "out":
            if result.return_code == 42:
                raise ArtifactError("Sandbox archive exceeds transfer size")
            if result.return_code == 43:
                raise ArtifactError("Sandbox archive is invalid")
        cause = "MountFailed" if result.return_code in (32, 124) else "ArchiveCopyFailed"
        raise _failure(env, direction, cause)

    @asynccontextmanager
    async def upload(self, env, data, *, user=None):
        if not data:
            raise ArtifactError("Empty handoff archive")
        try:
            with TemporaryDirectory(prefix="transfer-", dir=self.directory) as tmp:
                tmp = Path(tmp)
                digest = hashlib.sha256(data).hexdigest()
                fd = os.open(tmp / "archive", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
                size = len(data)
                del data
                path = await self._copy(
                    env, tmp, direction="in", user=user or env.default_user, arg=digest, limit=size,
                )
        except OSError as exc:
            raise _failure(env, "in", type(exc).__name__) from exc
        if not _GUEST_ARCHIVE.fullmatch(path):
            raise _failure(env, "in", "InvalidCopyDestination")
        try:
            yield path
        finally:
            with suppress(Exception):
                await env.checked(
                    "rm -f -- " + shlex.quote(path) + "; rmdir -- " + shlex.quote(str(Path(path).parent)),
                    cwd="/", user="root", timeout_sec=10,
                )

    async def download(self, env, path, limit, *, destination=None):
        try:
            with TemporaryDirectory(prefix="transfer-", dir=self.directory) as tmp:
                tmp = Path(tmp)
                receipt = await self._copy(
                    env, tmp, direction="out", user=env.default_user, arg=path, limit=limit,
                )
                match = _RECEIPT.fullmatch(receipt)
                if match is None or int(match[1]) > limit:
                    raise _failure(env, "out", "InvalidHandoffReceipt")
                fd = os.open(tmp / "archive", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                expected_size, expected_digest = int(match[1]), match[2]
                with os.fdopen(fd, "rb") as stream:
                    if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                        raise _failure(env, "out", "InvalidExchangeFile")
                    if destination is None:
                        data = stream.read(expected_size + 1)
                        if len(data) != expected_size or hashlib.sha256(data).hexdigest() != expected_digest:
                            raise _failure(env, "out", "HandoffDigestMismatch")
                        return data
                    size = 0
                    digest = hashlib.sha256()
                    while chunk := stream.read(min(1024 * 1024, expected_size - size + 1)):
                        size += len(chunk)
                        if size > expected_size:
                            break
                        digest.update(chunk)
                        destination.write(chunk)
                    if size != expected_size or digest.hexdigest() != expected_digest:
                        raise _failure(env, "out", "HandoffDigestMismatch")
        except OSError as exc:
            raise _failure(env, "out", type(exc).__name__) from exc
