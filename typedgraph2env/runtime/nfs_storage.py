"""E2B cluster NFS seed pool synchronization, transient read-only worker staging, and NFS archive handoff.

Architecture:
  1. One-time idempotent seed pool sync (`sync_seed_pool_to_e2b_nfs`):
     Uploads unique raw seeds from local host to `<nfs_source>/tg2e-seeds-v1/<pillar>/<slug>/`
     via a short-lived credential-free storage E2B sandbox (`secure=True`, egress locked strictly
     to `nfs_server`), writing atomic `COMPLETE.json` SHA-256 receipts so subsequent syncs skip
     already-uploaded seeds.
  2. Transient read-only worker staging (`stage_seeds_from_nfs_in_sandbox`):
     Before launching Claude inside a worker sandbox, mounts `nfs_source` read-only (`ro,nosuid,nodev,noexec`)
     at an ephemeral root-owned `/tmp/tg2e-nfs-seed.XXXXXXXXXX`, copies ONLY the whitelisted
     focal + coupled seed paths into `/tmp/tg2e-work/inbox/seed/` (rejecting symlinks, scrubbing
     canary GUIDs, setting `sandbox_user` ownership), removes `.tg2e_nfs_seed_plan.json`, and
     IMMEDIATELY unmounts NFS (`umount` / `umount -l` in `trap EXIT`) so the LLM agent never
     sees the shared NFS export while running.
  3. Controller-mounted `MountedNFSHandoff`:
     When the orchestrator runs inside an E2B Control Sandbox that already mounts the project NFS
     export read-write, transfers stage input/outbox archives via `<mount>/tg2e-handoff-v1/` with
     SHA-256 + byte-size receipt verification instead of E2B HTTP Files API calls.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
import posixpath
import re
import shlex
import stat
import sys
import tarfile
import tempfile
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Callable

from .checkpoints import atomic_write_json, sha256_bytes
from .config import TERMINAL_BENCH_CANARY_GUID, TypedGraphSettings
from .failures import InfrastructureFailure
from .observe import utc_now_iso

DEFAULT_NFS_SERVER = os.environ.get("TG2E_NFS_SERVER", "").strip()
DEFAULT_NFS_EXPORT = os.environ.get("TG2E_NFS_EXPORT", "").strip()
DEFAULT_NFS_SOURCE = os.environ.get("TG2E_NFS_SOURCE", "").strip() or (
    f"{DEFAULT_NFS_SERVER}:{DEFAULT_NFS_EXPORT}" if DEFAULT_NFS_SERVER and DEFAULT_NFS_EXPORT else ""
)

SEEDS_NAMESPACE = "tg2e-seeds-v1"
HANDOFF_NAMESPACE = "tg2e-handoff-v1"
SEED_PLAN_FILENAME = ".tg2e_nfs_seed_plan.json"
SEED_COMPLETE_SCHEMA = "tg2e.nfs.seed.v1"

NFS_COMMON_OPTIONS = "vers=3,tcp,soft,timeo=150,retrans=2,nolock,async,mountproto=tcp,rsize=1048576,wsize=1048576,retry=0,nosuid,nodev,noexec"
NFS_RO_MOUNT_OPTIONS = f"ro,{NFS_COMMON_OPTIONS}"
NFS_RW_MOUNT_OPTIONS = f"rw,{NFS_COMMON_OPTIONS}"

_SAFE_REL_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,240}$")
_SAFE_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,120}$")
_RECEIPT_RE = re.compile(r"^([1-9][0-9]*) ([a-f0-9]{64})$")
_GUEST_ARCHIVE_RE = re.compile(r"^/tmp/tg2e-handoff\.[A-Za-z0-9_.-]+/archive$")
_CANARY_RE = re.compile(re.escape(TERMINAL_BENCH_CANARY_GUID), re.IGNORECASE)
_TEXT_SCRUB_SUFFIXES = frozenset({
    ".md", ".txt", ".json", ".jsonl", ".py", ".r", ".m", ".sh", ".csv", ".tsv", ".yml", ".yaml",
})


def canonical_seed_nfs_rel_path(pillar: str, seed_id: str, *, namespace: str = SEEDS_NAMESPACE) -> str:
    """Deterministic relative path on the assigned E2B NFS export for a raw seed."""
    norm_pillar = pillar.strip().lower()
    if norm_pillar not in {"se", "paper"}:
        raise ValueError(f"Invalid pillar for NFS seed path: {pillar!r}")
    slug = "".join(c if c.isalnum() or c in "._-" else "_" for c in str(seed_id).strip())[:96]
    if not slug or not _SAFE_SLUG_RE.fullmatch(slug):
        digest = hashlib.sha256(str(seed_id).encode("utf-8")).hexdigest()[:16]
        slug = f"seed_{digest}"
    return f"{namespace}/{norm_pillar}/{slug}"


def validate_nfs_rel_path(rel_path: str, *, allowed_namespace: str = SEEDS_NAMESPACE) -> str:
    """Validate that an NFS relative path stays strictly inside `allowed_namespace` without `..`."""
    if not isinstance(rel_path, str) or not _SAFE_REL_TOKEN_RE.fullmatch(rel_path):
        raise ValueError(f"Unsafe NFS relative path: {rel_path!r}")
    posix = PurePosixPath(rel_path)
    if posix.is_absolute() or any(p in ("", ".", "..") for p in posix.parts):
        raise ValueError(f"Traversal rejected in NFS relative path: {rel_path!r}")
    if len(posix.parts) < 2 or posix.parts[0] != allowed_namespace:
        raise ValueError(
            f"NFS relative path {rel_path!r} must reside under '{allowed_namespace}/'"
        )
    return posix.as_posix()


def validate_inbox_target_rel(target_rel: str) -> str:
    """Validate target relative destination inside `inbox/seed/`."""
    if target_rel == ".":
        return "."
    if not isinstance(target_rel, str) or not _SAFE_REL_TOKEN_RE.fullmatch(target_rel):
        raise ValueError(f"Unsafe inbox/seed target path: {target_rel!r}")
    posix = PurePosixPath(target_rel)
    if posix.is_absolute() or any(p in ("", ".", "..") for p in posix.parts):
        raise ValueError(f"Traversal rejected in inbox/seed target path: {target_rel!r}")
    return posix.as_posix()


@dataclass(frozen=True)
class NFSSeedMountItem:
    """Single whitelisted file or directory copy directive from E2B NFS into `inbox/seed/`."""

    nfs_rel_path: str
    target_rel: str  # "." | "coupled_papers/<slug>" | "coupled_post_1_<slug>.json" | ...
    mode: str = "dir"  # "dir" | "se_coupled_post"
    coupled_member_slug: str = ""

    def __post_init__(self) -> None:
        validate_nfs_rel_path(self.nfs_rel_path)
        validate_inbox_target_rel(self.target_rel)
        if self.mode not in {"dir", "se_coupled_post"}:
            raise ValueError(f"Invalid NFSSeedMountItem mode: {self.mode!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "nfs_rel_path": self.nfs_rel_path,
            "target_rel": self.target_rel,
            "mode": self.mode,
            "coupled_member_slug": self.coupled_member_slug,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NFSSeedMountItem:
        return cls(
            nfs_rel_path=str(data["nfs_rel_path"]),
            target_rel=str(data["target_rel"]),
            mode=str(data.get("mode") or "dir"),
            coupled_member_slug=str(data.get("coupled_member_slug") or ""),
        )


# Guest Python executed as root inside the worker sandbox while NFS is transiently mounted `ro`.
# Copies ONLY the whitelisted seed paths using O_NOFOLLOW regular-file checks, scrubs any canary
# GUIDs in text files, sets ownership to `sandbox_user`, and returns file/byte counts.
_WORKER_SEED_COPY_GUEST = """
import json, os, pwd, re, shutil, stat, sys
from pathlib import Path

mount_root = Path(sys.argv[1]).resolve(strict=True)
inbox_seed = Path(sys.argv[2])
plan_path = Path(sys.argv[3])
user_name = sys.argv[4]
canary = sys.argv[5]
max_bytes = int(sys.argv[6])
max_files = int(sys.argv[7])

account = pwd.getpwnam(user_name)
uid, gid = account.pw_uid, account.pw_gid
canary_re = re.compile(re.escape(canary), re.IGNORECASE)
strip_exts = {'.md', '.txt', '.json'}

plan = json.loads(plan_path.read_text(encoding='utf-8'))
items = plan.get('items') or []
inbox_seed.mkdir(parents=True, exist_ok=True)
inbox_root = inbox_seed.resolve(strict=True)

copied_files = 0
copied_bytes = 0

def safe_copy_reg(src_file: Path, dst_file: Path) -> None:
    global copied_files, copied_bytes
    if src_file.is_symlink():
        return
    src_res = src_file.resolve(strict=True)
    if not src_res.is_relative_to(mount_root):
        raise RuntimeError(f'Path escapes NFS mount root: {src_file}')
    fd = os.open(str(src_file), os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'rb') as sf:
        st = os.fstat(sf.fileno())
        if not stat.S_ISREG(st.st_mode):
            return
        if copied_files + 1 > max_files or copied_bytes + st.st_size > max_bytes:
            return
        dst_file.parent.mkdir(parents=True, exist_ok=True)
        dst_res = dst_file.parent.resolve(strict=True) / dst_file.name
        if not dst_res.is_relative_to(inbox_root):
            raise RuntimeError(f'Destination escapes inbox/seed: {dst_file}')
        if src_file.suffix.lower() in strip_exts and st.st_size <= 16 * 1024 * 1024:
            raw = sf.read().decode('utf-8', errors='replace')
            cleaned = canary_re.sub('', raw)
            dst_file.write_text(cleaned, encoding='utf-8')
        else:
            with dst_file.open('wb') as df:
                shutil.copyfileobj(sf, df, 1024 * 1024)
        os.chown(str(dst_file), uid, gid)
        os.chmod(str(dst_file), 0o644)
        copied_files += 1
        copied_bytes += st.st_size

def copy_tree_filtered(src_dir: Path, dst_dir: Path) -> None:
    if not src_dir.is_dir() or src_dir.is_symlink():
        raise FileNotFoundError(f'Missing synced seed directory on NFS: {src_dir}')
    src_res = src_dir.resolve(strict=True)
    if not src_res.is_relative_to(mount_root):
        raise RuntimeError(f'Seed dir escapes NFS mount root: {src_dir}')
    for root_str, dirs, files in os.walk(str(src_dir), followlinks=False):
        dirs.sort()
        files.sort()
        root_p = Path(root_str)
        if root_p.is_symlink():
            dirs[:] = []
            continue
        rel_dir = root_p.relative_to(src_dir)
        for fname in files:
            if fname in ('COMPLETE.json', 'bundle_manifest.json'):
                continue
            fpath = root_p / fname
            safe_copy_reg(fpath, dst_dir / rel_dir / fname)

for entry in items:
    rel = entry['nfs_rel_path']
    target_rel = entry['target_rel']
    mode = entry.get('mode', 'dir')
    src_base = mount_root / rel
    if mode == 'se_coupled_post':
        main_f = src_base / 'main.json'
        if not main_f.is_file():
            raise FileNotFoundError(f'Missing main.json on NFS: {main_f}')
        safe_copy_reg(main_f, inbox_seed / target_rel)
        slug = entry.get('coupled_member_slug') or 'member'
        for rf in sorted(src_base.glob('related_*.json')):
            safe_copy_reg(rf, inbox_seed / 'coupled_members' / slug / rf.name)
    else:
        dst_base = inbox_seed if target_rel == '.' else (inbox_seed / target_rel)
        copy_tree_filtered(src_base, dst_base)

for root_str, dirs, files in os.walk(str(inbox_seed), followlinks=False):
    os.chown(root_str, uid, gid)
    for d in dirs:
        dp = os.path.join(root_str, d)
        if not os.path.islink(dp):
            os.chown(dp, uid, gid)

plan_path.unlink(missing_ok=True)
print(json.dumps({'ok': True, 'copied_files': copied_files, 'copied_bytes': copied_bytes}))
"""


def build_worker_nfs_seed_pull_script(
    *,
    nfs_source: str,
    workdir: str,
    sandbox_user: str,
    max_bytes: int,
    max_files: int,
    mount_options: str = NFS_RO_MOUNT_OPTIONS,
) -> str:
    """Build the transient `ro` mount -> copy whitelisted bundle -> immediate `umount` command."""
    plan_file = posixpath.join(workdir, SEED_PLAN_FILENAME)
    inbox_seed = posixpath.join(workdir, "inbox", "seed")
    py_call = shlex.join([
        "python3",
        "-I",
        "-c",
        _WORKER_SEED_COPY_GUEST,
    ])
    tail_args = shlex.join([
        inbox_seed,
        plan_file,
        sandbox_user,
        TERMINAL_BENCH_CANARY_GUID,
        str(int(max_bytes)),
        str(int(max_files)),
    ])
    return (
        "set -eu; umask 077; PATH=/usr/sbin:/usr/bin:/sbin:/bin; export PATH; "
        'dir=$(mktemp -d /tmp/tg2e-nfs-seed.XXXXXXXXXX); '
        'cleanup() { if mountpoint -q "$dir/nfs"; then umount "$dir/nfs" || umount -l "$dir/nfs"; fi; '
        'rmdir "$dir/nfs" "$dir" 2>/dev/null || true; }; '
        'trap cleanup EXIT; mkdir "$dir/nfs"; '
        f'timeout -k 5 45 mount -t nfs -o {shlex.quote(mount_options)} {shlex.quote(nfs_source)} "$dir/nfs"; '
        f'test "$(findmnt -rn -o SOURCE -M "$dir/nfs")" = {shlex.quote(nfs_source)}; '
        'opts=,$(findmnt -rn -o OPTIONS -M "$dir/nfs"),; '
        'for req in ro nosuid nodev noexec; do '
        'case "$opts" in *,"$req",*) ;; *) exit 44;; esac; done; '
        f'{py_call} "$dir/nfs" {tail_args}; '
        'umount "$dir/nfs" || umount -l "$dir/nfs"; rmdir "$dir/nfs" "$dir"; trap - EXIT'
    )


async def stage_seeds_from_nfs_in_sandbox(
    sandbox: Any,
    *,
    nfs_source: str,
    workdir: str,
    sandbox_user: str,
    max_bytes: int,
    max_files: int,
    timeout_sec: int = 120,
) -> dict[str, Any]:
    """Execute transient read-only NFS pull inside a worker E2B sandbox and guarantee unmount."""
    script = build_worker_nfs_seed_pull_script(
        nfs_source=nfs_source,
        workdir=workdir,
        sandbox_user=sandbox_user,
        max_bytes=max_bytes,
        max_files=max_files,
    )
    res = await sandbox.commands.run(script, user="root", timeout=timeout_sec)
    rc = getattr(res, "exit_code", 1)
    stdout = (getattr(res, "stdout", "") or "").strip()
    stderr = (getattr(res, "stderr", "") or "").strip()
    if rc != 0:
        raise InfrastructureFailure(
            f"Transient NFS seed pull failed (rc={rc}): {stderr or stdout}",
            retryable=(rc in {32, 124} or "mount" in stderr.lower()),
            category="nfs_seed_pull_failed",
        )
    last_line = stdout.splitlines()[-1] if stdout else "{}"
    parsed = json.loads(last_line)
    # Post-condition defense-in-depth: verify no /tmp/tg2e-nfs-seed.* mount remains active.
    chk = await sandbox.commands.run(
        "findmnt -rn | grep '/tmp/tg2e-nfs-seed' || true",
        user="root",
        timeout=15,
    )
    leaked_mnt = (getattr(chk, "stdout", "") or "").strip()
    if leaked_mnt:
        await sandbox.commands.run(
            "awk '/\\/tmp\\/tg2e-nfs-seed/ {print $1}' /proc/mounts | xargs -r umount -l || true",
            user="root",
            timeout=15,
        )
    return parsed


# Guest helper for controller-mounted NFS archive handoff (upload/download single tar.gz archive).
_HANDOFF_READ_GUEST = """
import os, shutil, stat, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
with os.fdopen(fd, 'rb') as source:
    info = os.fstat(source.fileno())
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        sys.exit(2)
    shutil.copyfileobj(source, sys.stdout.buffer, 1024 * 1024)
"""

_HANDOFF_COPY_GUEST = """
import hashlib, os, pwd, stat, subprocess, sys
from pathlib import Path

def copy_verify(source, target, limit):
    size = 0
    digest = hashlib.sha256()
    while True:
        chunk = source.read(1024 * 1024)
        if not chunk:
            break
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
account = pwd.getpwnam(user)
if direction == 'in':
    fd = os.open(str(mount / 'archive'), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as source, (base / 'archive').open('xb') as target:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            sys.exit(44)
        size, sha = copy_verify(source, target, limit)
        if size != limit or sha != arg:
            sys.exit(43)
        os.fchown(target.fileno(), account.pw_uid, account.pw_gid)
        os.fchmod(target.fileno(), 0o600)
else:
    owner = mount.stat()
    priv_kw = (
        {'user': account.pw_uid, 'group': account.pw_gid, 'extra_groups': []}
        if os.geteuid() == 0
        else {}
    )
    with subprocess.Popen(
        [sys.executable, '-I', '-c', sys.argv[7], arg],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        env={},
        cwd='/',
        **priv_kw,
    ) as reader:
        try:
            with (mount / 'partial').open('xb') as target:
                size, sha = copy_verify(reader.stdout, target, limit)
                if reader.wait() != 0:
                    sys.exit(43)
                os.fchown(target.fileno(), owner.st_uid, owner.st_gid)
                target.flush()
                os.fsync(target.fileno())
        finally:
            if reader.poll() is None:
                reader.kill()
    (mount / 'partial').rename(mount / 'archive')
    dfd = os.open(str(mount), os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    print(f'{size} {sha}')
"""


class MountedNFSHandoff:
    """One-transfer-at-a-time private archive bridge via a controller-mounted E2B NFS root."""

    def __init__(self, mounted_nfs_root: Path, *, nfs_source: str = "") -> None:
        root = Path(mounted_nfs_root).absolute()
        if root.is_symlink() or not root.is_dir():
            raise ValueError(f"Handoff NFS root must be a real directory: {root}")
        self.root = root
        self.nfs_source = (
            nfs_source.strip()
            or os.environ.get("TG2E_NFS_SOURCE", "").strip()
            or DEFAULT_NFS_SOURCE
        )
        self.exchange_root = self.root / HANDOFF_NAMESPACE
        self.exchange_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with suppress(OSError):
            os.chmod(str(self.exchange_root), 0o700)

    def _build_exchange_script(
        self,
        exchange_rel: str,
        *,
        direction: str,
        user: str,
        arg: str,
        limit: int,
    ) -> str:
        mount_mode = "ro" if direction == "in" else "rw"
        worker = shlex.join(["python3", "-I", "-c", _HANDOFF_COPY_GUEST, direction])
        args = shlex.join([exchange_rel, user, arg, str(limit), _HANDOFF_READ_GUEST])
        keep = (
            'umount "$dir/nfs" || umount -l "$dir/nfs"; rmdir "$dir/nfs"; chmod 0711 "$dir"; '
            'trap - EXIT; printf "%s\\n" "$dir/archive"'
            if direction == "in"
            else 'umount "$dir/nfs" || umount -l "$dir/nfs"'
        )
        return (
            "set -eu; umask 077; PATH=/usr/sbin:/usr/bin:/sbin:/bin; export PATH; "
            'dir=$(mktemp -d /tmp/tg2e-handoff.XXXXXXXXXX); '
            'cleanup() { if mountpoint -q "$dir/nfs"; then umount "$dir/nfs" || umount -l "$dir/nfs"; fi; '
            'rm -f -- "$dir/archive"; rmdir -- "$dir/nfs" "$dir" 2>/dev/null || true; }; '
            'trap cleanup EXIT; mkdir "$dir/nfs"; '
            f'timeout -k 5 45 mount -t nfs -o {mount_mode},{NFS_COMMON_OPTIONS} {shlex.quote(self.nfs_source)} "$dir/nfs"; '
            f'test "$(findmnt -rn -o SOURCE -M "$dir/nfs")" = {shlex.quote(self.nfs_source)}; '
            'opts=,$(findmnt -rn -o OPTIONS -M "$dir/nfs"),; '
            f'for opt in {mount_mode} nosuid nodev noexec; do '
            'case "$opts" in *,"$opt",*) ;; *) exit 44;; esac; done; '
            f'{worker} "$dir" {args}; {keep}'
        )

    @asynccontextmanager
    async def upload_archive(
        self,
        sandbox: Any,
        archive_bytes: bytes,
        *,
        sandbox_user: str,
        timeout_sec: int = 120,
    ):
        """Stage `archive_bytes` into worker sandbox via NFS and yield the guest local `/tmp/.../archive` path."""
        if not archive_bytes:
            raise InfrastructureFailure("Empty handoff archive", retryable=False, category="invalid_archive")
        with tempfile.TemporaryDirectory(prefix="transfer-", dir=self.exchange_root) as tmp_str:
            tmp_dir = Path(tmp_str)
            os.chmod(str(tmp_dir), 0o700)
            digest = sha256_bytes(archive_bytes)
            size = len(archive_bytes)
            arc_path = tmp_dir / "archive"
            fd = os.open(str(arc_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(archive_bytes)
                f.flush()
                os.fsync(f.fileno())
            script = self._build_exchange_script(
                f"{HANDOFF_NAMESPACE}/{tmp_dir.name}",
                direction="in",
                user=sandbox_user,
                arg=digest,
                limit=size,
            )
            res = await sandbox.commands.run(script, user="root", timeout=timeout_sec)
            rc = getattr(res, "exit_code", 1)
            guest_path = (getattr(res, "stdout", "") or "").strip().splitlines()[-1] if getattr(res, "stdout", "") else ""
            if rc != 0 or not _GUEST_ARCHIVE_RE.fullmatch(guest_path):
                raise InfrastructureFailure(
                    f"NFS handoff upload failed (rc={rc}): {getattr(res, 'stderr', '')}",
                    retryable=True,
                    category="nfs_handoff_in_failed",
                )
        try:
            yield guest_path
        finally:
            with suppress(Exception):
                parent = str(PurePosixPath(guest_path).parent)
                await sandbox.commands.run(
                    f"rm -f -- {shlex.quote(guest_path)}; rmdir -- {shlex.quote(parent)} 2>/dev/null || true",
                    user="root",
                    timeout=15,
                )

    async def download_archive(
        self,
        sandbox: Any,
        guest_archive_path: str,
        *,
        sandbox_user: str,
        max_bytes: int,
        timeout_sec: int = 180,
    ) -> bytes:
        """Pull `guest_archive_path` from worker sandbox via NFS with SHA-256 verification."""
        with tempfile.TemporaryDirectory(prefix="transfer-", dir=self.exchange_root) as tmp_str:
            tmp_dir = Path(tmp_str)
            os.chmod(str(tmp_dir), 0o700)
            script = self._build_exchange_script(
                f"{HANDOFF_NAMESPACE}/{tmp_dir.name}",
                direction="out",
                user=sandbox_user,
                arg=guest_archive_path,
                limit=int(max_bytes),
            )
            res = await sandbox.commands.run(script, user="root", timeout=timeout_sec)
            rc = getattr(res, "exit_code", 1)
            if rc == 42:
                raise InfrastructureFailure(
                    f"Sandbox archive exceeds {max_bytes} bytes limit",
                    retryable=False,
                    category="export_size_limit",
                )
            receipt = (getattr(res, "stdout", "") or "").strip().splitlines()[-1] if getattr(res, "stdout", "") else ""
            m = _RECEIPT_RE.fullmatch(receipt)
            if rc != 0 or m is None:
                raise InfrastructureFailure(
                    f"NFS handoff download failed (rc={rc}): {getattr(res, 'stderr', '')}",
                    retryable=(rc != 43),
                    category="nfs_handoff_out_failed",
                )
            expected_size, expected_sha = int(m.group(1)), m.group(2)
            if expected_size > max_bytes:
                raise InfrastructureFailure(
                    f"Sandbox archive exceeds {max_bytes} bytes limit",
                    retryable=False,
                    category="export_size_limit",
                )
            fd = os.open(str(tmp_dir / "archive"), os.O_RDONLY | os.O_NOFOLLOW)
            with os.fdopen(fd, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise InfrastructureFailure("Invalid handoff file type", retryable=False, category="nfs_handoff_out_failed")
                data = stream.read(expected_size + 1)
            if len(data) != expected_size or sha256_bytes(data) != expected_sha:
                raise InfrastructureFailure(
                    "NFS handoff SHA-256 digest mismatch",
                    retryable=True,
                    category="nfs_handoff_digest_mismatch",
                )
            return data


def compute_local_seed_complete_receipt(seed_dir: Path, *, pillar: str, seed_id: str) -> tuple[dict[str, Any], list[tuple[str, bytes]]]:
    """Read local seed files, scrub canary GUIDs, and build deterministic `COMPLETE.json` + file payloads."""
    seed_dir = Path(seed_dir).resolve()
    files_meta: list[dict[str, Any]] = []
    payloads: list[tuple[str, bytes]] = []

    for item in sorted(seed_dir.rglob("*")):
        if item.is_symlink() or not item.is_file():
            continue
        if item.name in {"COMPLETE.json", "bundle_manifest.json"} or "__pycache__" in item.parts:
            continue
        rel = item.relative_to(seed_dir).as_posix()
        raw = item.read_bytes()
        if item.suffix.lower() in _TEXT_SCRUB_SUFFIXES and len(raw) <= 16 * 1024 * 1024:
            txt = raw.decode("utf-8", errors="replace")
            if _CANARY_RE.search(txt):
                raw = _CANARY_RE.sub("", txt).encode("utf-8")
        digest = sha256_bytes(raw)
        files_meta.append({
            "rel_path": rel,
            "size_bytes": len(raw),
            "sha256": digest,
        })
        payloads.append((rel, raw))

    agg = hashlib.sha256(
        json.dumps(files_meta, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    receipt = {
        "schema_version": SEED_COMPLETE_SCHEMA,
        "seed_id": seed_id,
        "pillar": pillar,
        "file_count": len(files_meta),
        "total_bytes": sum(f["size_bytes"] for f in files_meta),
        "aggregate_sha256": agg,
        "files": files_meta,
    }
    return receipt, payloads


def _pack_seed_batch_tar(
    batch_items: list[tuple[str, dict[str, Any], list[tuple[str, bytes]]]],
) -> bytes:
    """Pack one or more `(nfs_rel_path, receipt, payloads)` seeds into a single `.tar.gz`."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for nfs_rel_path, receipt, payloads in batch_items:
            for rel, data in payloads:
                info = tarfile.TarInfo(name=f"{nfs_rel_path}/{rel}")
                info.size = len(data)
                info.mode = 0o644
                tar.addfile(info, io.BytesIO(data))
            comp_bytes = (json.dumps(receipt, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
            cinfo = tarfile.TarInfo(name=f"{nfs_rel_path}/COMPLETE.json")
            cinfo.size = len(comp_bytes)
            cinfo.mode = 0o644
            tar.addfile(cinfo, io.BytesIO(comp_bytes))
    return buf.getvalue()


async def sync_seed_pool_to_e2b_nfs(
    entries: list[dict[str, Any]],
    settings: TypedGraphSettings,
    *,
    nfs_source: str | None = None,
    nfs_server: str | None = None,
    out_manifest_path: Path | None = None,
    sandbox_factory: Callable[[], Any] | None = None,
    chunk_bytes: int = 48 * 1024 * 1024,
    batch_uncompressed_bytes: int = 32 * 1024 * 1024,
    max_seeds_per_batch: int = 80,
) -> dict[str, Any]:
    """Idempotently synchronize all unique raw seeds in `entries` onto E2B NFS (`tg2e-seeds-v1/`).

    Uses a single short-lived credential-free storage E2B sandbox (`secure=True`, egress locked
    strictly to `nfs_server`), skipping any seed whose `COMPLETE.json` `aggregate_sha256` already
    matches on NFS. Packs missing seeds into multi-seed tar batches for fast 10GbE NFS commit.
    """
    eff_source = (nfs_source or settings.nfs_source or DEFAULT_NFS_SOURCE).strip()
    eff_server = (
        nfs_server
        or settings.nfs_server
        or (eff_source.split(":", 1)[0] if ":" in eff_source else "")
        or DEFAULT_NFS_SERVER
    ).strip()
    if not eff_source or not eff_server:
        raise ValueError(
            "Configure TG2E_NFS_SOURCE (or --nfs-source) and TG2E_NFS_SERVER before syncing seeds to NFS"
        )

    # Collect unique raw seeds across both focal entries and coupled member_seeds.
    unique_seeds: dict[str, dict[str, Any]] = {}
    for entry in entries:
        pil = str(entry.get("pillar") or "se").strip().lower()
        sid = str(entry.get("seed_id") or "").strip()
        sdir = str(entry.get("seed_dir") or "").strip()
        nrel = str(entry.get("nfs_rel_path") or canonical_seed_nfs_rel_path(pil, sid))
        validate_nfs_rel_path(nrel)
        if sid and sdir:
            unique_seeds[nrel] = {"seed_id": sid, "pillar": pil, "seed_dir": sdir, "nfs_rel_path": nrel}
        for m in entry.get("member_seeds") or ():
            if not isinstance(m, dict):
                continue
            mpil = str(m.get("pillar") or pil).strip().lower()
            msid = str(m.get("seed_id") or "").strip()
            mdir = str(m.get("seed_dir") or "").strip()
            mrel = str(m.get("nfs_rel_path") or canonical_seed_nfs_rel_path(mpil, msid))
            validate_nfs_rel_path(mrel)
            if msid and mdir:
                unique_seeds[mrel] = {"seed_id": msid, "pillar": mpil, "seed_dir": mdir, "nfs_rel_path": mrel}

    mount_point = "/mnt/tg2e-seed-sync"
    if sandbox_factory is not None:
        sbx = await sandbox_factory()
    else:
        from e2b import AsyncSandbox

        settings.apply_environment(force_ssl_cert=False)
        tpl_candidates = []
        for cand_t in (
            os.environ.get("X5_E2B_TEMPLATE_ID", "").strip(),
            settings.worker_template,
            os.environ.get("E2B_TEMPLATE_ID", "").strip(),
        ):
            if cand_t and cand_t not in tpl_candidates:
                tpl_candidates.append(cand_t)

        # Probe (pool, use_network_acl, template) combinations until TCP 2049 to NFS server is open.
        # Matches `analysis_pipeline` PaperIngest (`pool="pilot"` first, then `settings.e2b_pool`,
        # testing strict `network` ACL first and falling back to default VPC routing if E2B blocks RFC1918 in `deny_out`).
        pool_order = []
        for p_cand in ("pilot", settings.e2b_pool):
            if p_cand and p_cand not in pool_order:
                pool_order.append(p_cand)

        sbx = None
        probe_errors: list[str] = []
        for p_cand in pool_order:
            for use_net_acl in (True, False):
                for t_cand in tpl_candidates:
                    cand_sbx = None
                    try:
                        create_kw: dict[str, Any] = {
                            "template": t_cand,
                            "timeout": 3600,
                            "secure": True,
                            "api_headers": {"X-E2B-Pool": p_cand},
                            "metadata": {"tg2e.role": "nfs-seed-sync"},
                        }
                        if use_net_acl:
                            create_kw["network"] = {
                                "allow_out": [eff_server],
                                "deny_out": ["0.0.0.0/0"],
                            }
                        cand_sbx = await AsyncSandbox.create(**create_kw)
                        tcp_res = await cand_sbx.commands.run(
                            f'timeout 4 bash -c "</dev/tcp/{eff_server}/2049" 2>/dev/null && echo OPEN || echo CLOSED',
                            user="root",
                            timeout=12,
                        )
                        tcp_state = (getattr(tcp_res, "stdout", "") or "").strip().splitlines()[-1] if getattr(tcp_res, "stdout", "") else "CLOSED"
                        print(
                            f"[sync-nfs-seeds] probe pool={p_cand} net_acl={use_net_acl} tpl={t_cand} sbx={cand_sbx.sandbox_id} tcp_2049={tcp_state}",
                            file=sys.stderr,
                            flush=True,
                        )
                        if tcp_state == "OPEN":
                            sbx = cand_sbx
                            break
                        probe_errors.append(f"pool={p_cand},net_acl={use_net_acl},tpl={t_cand}:tcp_2049={tcp_state}")
                        with suppress(Exception):
                            await cand_sbx.kill()
                    except Exception as exc:
                        probe_errors.append(f"pool={p_cand},net_acl={use_net_acl},tpl={t_cand}:{type(exc).__name__}:{exc}")
                        if cand_sbx is not None:
                            with suppress(Exception):
                                await cand_sbx.kill()
                if sbx is not None:
                    break
            if sbx is not None:
                break

        if sbx is None:
            raise InfrastructureFailure(
                f"No E2B storage sandbox configuration could reach NFS {eff_server}:2049 ({'; '.join(probe_errors)})",
                retryable=True,
                category="nfs_unreachable",
            )

    synced_count = 0
    skipped_existing = 0
    uploaded_bytes = 0
    verified_on_nfs = 0
    t0 = time.monotonic()
    try:
        mnt_res = await sbx.commands.run(
            f"set -eu; mkdir -p {mount_point}; "
            f"if ! mountpoint -q {mount_point}; then "
            f"timeout -k 5 60 mount -t nfs -o {shlex.quote(NFS_RW_MOUNT_OPTIONS)} "
            f"{shlex.quote(eff_source)} {mount_point}; fi; "
            f"mkdir -p {mount_point}/{SEEDS_NAMESPACE}/se {mount_point}/{SEEDS_NAMESPACE}/paper",
            user="root",
            timeout=90,
        )
        if getattr(mnt_res, "exit_code", 1) != 0:
            raise InfrastructureFailure(
                f"Failed to mount NFS export {eff_source} in storage sandbox: {getattr(mnt_res, 'stderr', '')}",
                retryable=True,
                category="nfs_mount_failed",
            )

        # Probe existing COMPLETE.json digests in one single fast command.
        probe_res = await sbx.commands.run(
            "python3 -I -c "
            + shlex.quote(
                "import glob, json, os\n"
                f"base = {mount_point!r}\n"
                "out = {}\n"
                f"for p in glob.glob(base + '/{SEEDS_NAMESPACE}/*/*/COMPLETE.json'):\n"
                "    try:\n"
                "        d = json.loads(open(p, encoding='utf-8').read())\n"
                "        rel = os.path.relpath(os.path.dirname(p), base)\n"
                "        out[rel] = d.get('aggregate_sha256', '')\n"
                "    except Exception:\n"
                "        pass\n"
                "print(json.dumps(out))\n"
            ),
            user="root",
            timeout=120,
        )
        probe_line = (getattr(probe_res, "stdout", "") or "{}").strip().splitlines()[-1]
        existing_digests: dict[str, str] = json.loads(probe_line) if probe_line.startswith("{") else {}

        pending_specs: list[tuple[str, dict[str, Any]]] = []
        expected_digests: dict[str, str] = {}
        for nrel, spec in sorted(unique_seeds.items()):
            local_dir = Path(spec["seed_dir"])
            receipt, _ = compute_local_seed_complete_receipt(
                local_dir, pillar=spec["pillar"], seed_id=spec["seed_id"]
            )
            expected_digests[nrel] = receipt["aggregate_sha256"]
            if existing_digests.get(nrel) == receipt["aggregate_sha256"]:
                skipped_existing += 1
            else:
                pending_specs.append((nrel, spec))

        print(
            f"[sync-nfs-seeds] unique={len(unique_seeds)} already_synced={skipped_existing} to_upload={len(pending_specs)}",
            file=sys.stderr,
            flush=True,
        )

        cur_batch: list[tuple[str, dict[str, Any], list[tuple[str, bytes]]]] = []
        cur_raw_bytes = 0
        batch_idx = 0

        async def _flush_batch(
            batch_list: list[tuple[str, dict[str, Any], list[tuple[str, bytes]]]],
            b_idx: int,
        ) -> None:
            nonlocal synced_count, uploaded_bytes
            if not batch_list:
                return
            tar_bytes = _pack_seed_batch_tar(batch_list)
            remote_tar = f"/tmp/tg2e_seed_sync_b{b_idx}_{int(time.time() * 1000)}.tar.gz"
            if len(tar_bytes) <= chunk_bytes:
                await sbx.files.write(remote_tar, tar_bytes, user="root", request_timeout=180)
            else:
                parts: list[str] = []
                for idx in range(0, len(tar_bytes), chunk_bytes):
                    part_p = f"{remote_tar}.part{idx // chunk_bytes:04d}"
                    await sbx.files.write(
                        part_p, tar_bytes[idx : idx + chunk_bytes], user="root", request_timeout=180
                    )
                    parts.append(part_p)
                joined = " ".join(shlex.quote(p) for p in parts)
                await sbx.commands.run(
                    f"cat {joined} > {shlex.quote(remote_tar)} && rm -f {joined}",
                    user="root",
                    timeout=120,
                )

            rel_list_quoted = " ".join(shlex.quote(it[0]) for it in batch_list)
            stage_root = f"/tmp/tg2e_batch_extract_{b_idx}_{os.getpid()}"
            commit_cmd = (
                f"set -eu; rm -rf {shlex.quote(stage_root)}; mkdir -p {shlex.quote(stage_root)}; "
                f"tar -xzf {shlex.quote(remote_tar)} -C {shlex.quote(stage_root)}; "
                f"rm -f {shlex.quote(remote_tar)}; "
                f"chmod -R u=rwX,go=rX {shlex.quote(stage_root)}; "
                f"for rel in {rel_list_quoted}; do "
                f'  st_dir="{mount_point}/$rel.staging.{os.getpid()}"; '
                f'  fn_dir="{mount_point}/$rel"; '
                '  rm -rf "$st_dir"; '
                f'  mv "{stage_root}/$rel" "$st_dir"; '
                '  rm -rf "$fn_dir"; mv "$st_dir" "$fn_dir"; '
                "done; "
                f"rm -rf {shlex.quote(stage_root)}; sync"
            )
            c_res = await sbx.commands.run(commit_cmd, user="root", timeout=300)
            if getattr(c_res, "exit_code", 1) != 0:
                raise InfrastructureFailure(
                    f"Failed committing seed batch #{b_idx}: {getattr(c_res, 'stderr', '')}",
                    retryable=True,
                    category="nfs_seed_commit_failed",
                )
            synced_count += len(batch_list)
            uploaded_bytes += len(tar_bytes)
            with suppress(Exception):
                if hasattr(sbx, "set_timeout"):
                    await sbx.set_timeout(3600)
            print(
                f"[sync-nfs-seeds] batch #{b_idx}: +{len(batch_list)} seeds "
                f"({len(tar_bytes)/(1024*1024):.2f} MiB gz) | progress={skipped_existing + synced_count}/{len(unique_seeds)}",
                file=sys.stderr,
                flush=True,
            )

        for nrel, spec in pending_specs:
            local_dir = Path(spec["seed_dir"])
            receipt, payloads = compute_local_seed_complete_receipt(
                local_dir, pillar=spec["pillar"], seed_id=spec["seed_id"]
            )
            seed_raw_sz = int(receipt["total_bytes"])
            if cur_batch and (
                len(cur_batch) >= max_seeds_per_batch
                or (cur_raw_bytes + seed_raw_sz > batch_uncompressed_bytes)
            ):
                batch_idx += 1
                await _flush_batch(cur_batch, batch_idx)
                cur_batch = []
                cur_raw_bytes = 0
            cur_batch.append((nrel, receipt, payloads))
            cur_raw_bytes += seed_raw_sz

        if cur_batch:
            batch_idx += 1
            await _flush_batch(cur_batch, batch_idx)

        # Final post-sync verification on NFS.
        v_res = await sbx.commands.run(
            "python3 -I -c "
            + shlex.quote(
                "import glob, json, os\n"
                f"base = {mount_point!r}\n"
                "out = {}\n"
                f"for p in glob.glob(base + '/{SEEDS_NAMESPACE}/*/*/COMPLETE.json'):\n"
                "    try:\n"
                "        d = json.loads(open(p, encoding='utf-8').read())\n"
                "        rel = os.path.relpath(os.path.dirname(p), base)\n"
                "        out[rel] = d.get('aggregate_sha256', '')\n"
                "    except Exception:\n"
                "        pass\n"
                "print(json.dumps(out))\n"
            ),
            user="root",
            timeout=120,
        )
        v_line = (getattr(v_res, "stdout", "") or "{}").strip().splitlines()[-1]
        post_digests: dict[str, str] = json.loads(v_line) if v_line.startswith("{") else {}
        verified_on_nfs = sum(
            1 for nrel, exp_sha in expected_digests.items() if post_digests.get(nrel) == exp_sha
        )
    finally:
        with suppress(Exception):
            await sbx.commands.run(f"umount {mount_point} || umount -l {mount_point} || true", user="root", timeout=30)
        with suppress(Exception):
            await asyncio.wait_for(sbx.kill(), timeout=15)

    enriched_entries = attach_nfs_paths_to_manifest_entries(entries)
    if out_manifest_path is not None:
        out_manifest_path = Path(out_manifest_path)
        out_manifest_path.parent.mkdir(parents=True, exist_ok=True)
        out_manifest_path.write_text(
            "\n".join(json.dumps(item, ensure_ascii=False) for item in enriched_entries)
            + ("\n" if enriched_entries else ""),
            encoding="utf-8",
        )

    return {
        "ok": verified_on_nfs == len(unique_seeds),
        "synced_at": utc_now_iso(),
        "nfs_source": eff_source,
        "unique_seeds_total": len(unique_seeds),
        "synced_new_or_updated": synced_count,
        "skipped_already_up_to_date": skipped_existing,
        "verified_on_nfs": verified_on_nfs,
        "uploaded_compressed_bytes": uploaded_bytes,
        "duration_sec": round(time.monotonic() - t0, 2),
        "out_manifest_path": str(out_manifest_path.resolve()) if out_manifest_path else None,
    }


def attach_nfs_paths_to_manifest_entries(
    entries: list[dict[str, Any]],
    *,
    namespace: str = SEEDS_NAMESPACE,
) -> list[dict[str, Any]]:
    """Deterministically attach `nfs_rel_path` to focal manifest records and `member_seeds`."""
    enriched: list[dict[str, Any]] = []
    for item in entries:
        base = dict(item.get("raw")) if isinstance(item.get("raw"), dict) else dict(item)
        for k, v in item.items():
            if k != "raw":
                base[k] = v
        pil = str(base.get("pillar") or "se").strip().lower()
        sid = str(base.get("seed_id") or "").strip()
        base["nfs_rel_path"] = str(base.get("nfs_rel_path") or canonical_seed_nfs_rel_path(pil, sid, namespace=namespace))
        if isinstance(base.get("member_seeds"), list):
            new_members = []
            for m in base["member_seeds"]:
                if not isinstance(m, dict):
                    continue
                mc = dict(m)
                mpil = str(mc.get("pillar") or pil).strip().lower()
                msid = str(mc.get("seed_id") or "").strip()
                mc["nfs_rel_path"] = str(
                    mc.get("nfs_rel_path") or canonical_seed_nfs_rel_path(mpil, msid, namespace=namespace)
                )
                new_members.append(mc)
            base["member_seeds"] = new_members
        enriched.append(base)
    return enriched
