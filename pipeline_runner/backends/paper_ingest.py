"""One-time, file-at-a-time ingest of an approved paper into the E2B NFS.

The upload runs in a dedicated short-lived storage sandbox, exactly like the
checkpoint store: no agent, no model credentials, outbound traffic limited to
the NFS server, and the mount is restricted to the project's assigned export
subdirectory.  Each regular file is written directly with the E2B files API
(never as a controller-side tar archive) into a scoped staging directory.  A
Python verifier recomputes the release-compatible tree digest before the
staging directory is renamed to its content-addressed final name.

The resulting ``PaperNFS`` reference is what authoring uses.  ``verify`` is
true, so an authoring mount rechecks the remote tree digest before any agent
starts.
"""

import asyncio
import hashlib
import json
import re
import shlex
from contextlib import asynccontextmanager, suppress
from pathlib import PurePosixPath
from uuid import uuid4

from ..packaging.artifacts import (
    PAPER_MAX_BYTES, PAPER_MAX_FILES, ArtifactError, tree_files,
)
from ..runtime.failures import InfrastructureFailure, rpc
from .paper_nfs import (
    NFS_SERVER, PAPER_NAMESPACE, PaperNFS, digest_command,
)
from .scratch_nfs import MOUNT_OPTIONS, NFS_SOURCE

MOUNT_DIR = "/mnt/x5-paper"
SANDBOX_TIMEOUT = 1800
CREATE_TIMEOUT = 90
MOUNT_TIMEOUT = 75
MOUNT_CHECK_TIMEOUT = 30
COMMAND_TIMEOUT = 180
UPLOAD_TIMEOUT = 300
UPLOAD_CHUNK = 48 * 1024 * 1024
CLEANUP_TIMEOUT = 60
SANDBOX_CLEANUP_TIMEOUT = 30
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
# Paths are relative to the assigned project subdirectory that the storage VM
# mounts.  The mount source and PaperNFS.source both use that same subdir, so a
# reference can never reach another team's data on the shared export.
PROJECT = ""
_CREDENTIALS = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "E2B_API_KEY",
)


def _failure(operation, cause_type, *, retryable, sandbox=None):
    return InfrastructureFailure(
        operation, component="e2b", cause_type=cause_type,
        retryable=retryable, sandbox=sandbox,
    )


async def _bounded_rpc(operation, invoke, *, sandbox, timeout):
    async def call():
        async with asyncio.timeout(timeout):
            return await invoke()

    return await rpc(operation, call, sandbox=sandbox)


def _python(script, *args):
    arguments = " ".join(shlex.quote(str(arg)) for arg in args)
    return f"python3 - {arguments} <<'PY'\n{script}\nPY"


def nfs_mode(mode):
    """Make an approved file readable by the unprivileged stage user on NFS."""
    mode &= 0o777
    return mode | 0o444


def nfs_tree_digest(root, files):
    """Digest the exact modes and bytes the uploader will publish on NFS."""
    records = []
    for path in files:
        relative = path.relative_to(root).as_posix()
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
        records.append([relative, nfs_mode(path.stat().st_mode), digest.hexdigest()])
    records.sort(key=lambda record: record[0])
    tree = hashlib.sha256()
    for record in records:
        tree.update(json.dumps(record, ensure_ascii=True).encode() + b"\n")
    return tree.hexdigest()


_COMMIT_SCRIPT = r'''# x5-paper-commit
import errno
import os
import re
import stat
import sys

PAPER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}")
RUN = re.compile(r"[0-9a-f]{64}")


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
            os.mkdir(name, 0o755, dir_fd=parent)
        except FileExistsError:
            pass
    try:
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        fail(4, "missing-directory")
    if not stat.S_ISDIR(info.st_mode):
        fail(4, "unsafe-directory")
    try:
        return os.open(
            name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent,
        )
    except OSError:
        fail(4, "unsafe-directory")


def main():
    if len(sys.argv) != 5:
        fail(2, "arguments")
    root, paper, digest, staging = sys.argv[1:5]
    if not PAPER.fullmatch(paper) or not RUN.fullmatch(digest):
        fail(2, "names")
    if not re.fullmatch(r"\.upload-[0-9a-f]{32}", staging):
        fail(2, "staging")

    root_fd = base_fd = paper_fd = None
    try:
        try:
            root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError:
            fail(4, "unsafe-mount")
        base_fd = open_dir(root_fd, "__PAPER_NAMESPACE__", True)
        paper_fd = open_dir(base_fd, paper, True)
        try:
            info = os.stat(digest, dir_fd=paper_fd, follow_symlinks=False)
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                fail(4, "unsafe-target")
            fail(3, "target-exists")
        except FileNotFoundError:
            pass
        try:
            os.rename(staging, digest, src_dir_fd=paper_fd, dst_dir_fd=paper_fd)
        except OSError as exc:
            if exc.errno in (errno.EEXIST, errno.ENOTEMPTY):
                fail(3, "concurrent-commit")
            fail(3, "rename")
        fsync_dir(paper_fd)
        fsync_dir(base_fd)
        print("OK", digest)
    finally:
        for fd in (paper_fd, base_fd, root_fd):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass


main()
'''


async def _upload_file(sandbox, path, target):
    """Upload one paper file, splitting large files below the Files API cap."""
    if path.stat().st_size <= UPLOAD_CHUNK:
        with path.open("rb") as stream:
            await _bounded_rpc(
                "paper_ingest.files_write",
                lambda stream=stream, target=target: sandbox.files.write(
                    target, stream, user="root",
                ),
                sandbox=sandbox.sandbox_id, timeout=UPLOAD_TIMEOUT,
            )
        return
    parts = []
    try:
        with path.open("rb") as stream:
            for index in range(0, (path.stat().st_size + UPLOAD_CHUNK - 1) // UPLOAD_CHUNK):
                chunk = stream.read(UPLOAD_CHUNK)
                if not chunk:
                    break
                part = f"{target}.x5-part-{index:04d}"
                await _bounded_rpc(
                    "paper_ingest.files_write",
                    lambda chunk=chunk, part=part: sandbox.files.write(
                        part, chunk, user="root",
                    ),
                    sandbox=sandbox.sandbox_id, timeout=UPLOAD_TIMEOUT,
                )
                parts.append(part)
        quoted = " ".join(shlex.quote(part) for part in parts)
        result = await _bounded_rpc(
            "paper_ingest.files_concat",
            lambda: sandbox.commands.run(
                f"set -eu; cat {quoted} > {shlex.quote(target)}",
                user="root", timeout=UPLOAD_TIMEOUT,
            ),
            sandbox=sandbox.sandbox_id, timeout=UPLOAD_TIMEOUT + 15,
        )
        if getattr(result, "exit_code", 1):
            raise RuntimeError("Paper part concatenation failed")
    finally:
        if parts:
            with suppress(Exception):
                await sandbox.commands.run(
                    "rm -f -- " + " ".join(shlex.quote(part) for part in parts),
                    user="root", timeout=CLEANUP_TIMEOUT,
                )


class PaperIngest:
    """Upload an approved local paper tree once and return its NFS reference."""

    def __init__(self, template, pool):
        if not isinstance(template, str) or not TOKEN.fullmatch(template):
            raise ValueError("Invalid E2B template")
        if not isinstance(pool, str) or not TOKEN.fullmatch(pool):
            raise ValueError("Invalid E2B pool")
        self.template = template
        self.pool = pool

    async def store(self, paper_dir, paper_id):
        paper_dir = paper_dir.absolute()
        if paper_dir.is_symlink() or not paper_dir.is_dir():
            raise ArtifactError("Paper directory is not a regular directory")
        if paper_dir.resolve() != paper_dir:
            raise ArtifactError("Paper path must not contain symbolic links")
        if not isinstance(paper_id, str) or not NAME.fullmatch(paper_id):
            raise ArtifactError("Paper ID must be a safe directory name")
        files = list(tree_files(paper_dir, max_bytes=PAPER_MAX_BYTES, max_files=PAPER_MAX_FILES))
        if not files:
            raise ArtifactError("Paper directory is empty")
        if len(files) > PAPER_MAX_FILES:
            raise ArtifactError("Paper tree has too many files")
        total = sum(path.stat().st_size for path in files)
        if total > PAPER_MAX_BYTES:
            raise ArtifactError("Paper tree exceeds the transfer size limit")
        digest = nfs_tree_digest(paper_dir, files)
        relative = PurePosixPath(PROJECT) / PAPER_NAMESPACE / paper_id / digest
        reference = PaperNFS(
            paper_id=paper_id, path=relative.as_posix(), digest=digest, verify=True,
        )
        staging = f".upload-{uuid4().hex}"
        modes = [
            [path.relative_to(paper_dir).as_posix(), nfs_mode(path.stat().st_mode)]
            for path in files
        ]

        async with self._storage() as sandbox:
            parent = f"{MOUNT_DIR}/{PAPER_NAMESPACE}/{paper_id}"
            final = f"{parent}/{digest}"
            exists = await self._command(
                sandbox,
                f"if [ -L {shlex.quote(final)} ]; then echo UNSAFE; "
                f"elif [ -d {shlex.quote(final)} ]; then echo EXISTS; else echo MISSING; fi",
                timeout=MOUNT_CHECK_TIMEOUT,
            )
            state = (exists.stdout or "").strip().rsplit("\n", 1)[-1]
            if state == "UNSAFE":
                raise ArtifactError("NFS paper directory is a symbolic link")
            if state == "EXISTS":
                checked = await self._command(
                    sandbox, digest_command(final), timeout=COMMAND_TIMEOUT,
                )
                current = (checked.stdout or "").strip().rsplit("\n", 1)[-1]
                if checked.exit_code or current != digest:
                    raise ArtifactError(
                        "NFS paper directory already exists with different contents"
                    )
                await self._command(
                    sandbox,
                    "set -eu; "
                    f"chmod 755 -- {MOUNT_DIR}/{PAPER_NAMESPACE} "
                    f"{shlex.quote(parent)} {shlex.quote(final)}",
                    timeout=MOUNT_CHECK_TIMEOUT,
                )
                return reference
            result = await self._command(
                sandbox,
                "set -eu; umask 022; "
                f"test ! -L {MOUNT_DIR}/{PAPER_NAMESPACE}; "
                f"test ! -L {shlex.quote(parent)}; mkdir -p -- {shlex.quote(parent)}; "
                f"test ! -L {shlex.quote(parent)}; "
                f"chmod 755 -- {MOUNT_DIR}/{PAPER_NAMESPACE} {shlex.quote(parent)}; "
                f"rm -rf -- {shlex.quote(parent + '/' + staging)}; "
                f"mkdir -m 755 -- {shlex.quote(parent + '/' + staging)}",
                timeout=MOUNT_CHECK_TIMEOUT,
            )
            if result.exit_code:
                raise _failure(
                    "paper_ingest.prepare", "PrepareFailed", retryable=True,
                    sandbox=sandbox.sandbox_id,
                )
            manifest = None
            try:
                for path, entry in zip(files, modes):
                    target = f"{parent}/{staging}/{entry[0]}"
                    try:
                        await _upload_file(sandbox, path, target)
                    except Exception as exc:
                        raise _failure(
                            "paper_ingest.files_write", "UploadFailed", retryable=True,
                            sandbox=sandbox.sandbox_id,
                        ) from exc
                manifest = f"/tmp/x5-paper-modes-{uuid4().hex}.json"
                await _bounded_rpc(
                    "paper_ingest.files_write",
                    lambda: sandbox.files.write(
                        manifest, json.dumps(modes).encode(), user="root",
                    ),
                    sandbox=sandbox.sandbox_id, timeout=UPLOAD_TIMEOUT,
                )
                chmod = _python(
                    "import json, os, sys\n"
                    "root, manifest = sys.argv[1:3]\n"
                    "for rel, mode in json.load(open(manifest, encoding='utf-8')):\n"
                    "    os.chmod(os.path.join(root, rel), mode)\n"
                    "for base, dirs, files in os.walk(root):\n"
                    "    os.chmod(base, 0o755)\n",
                    f"{parent}/{staging}", manifest,
                )
                result = await self._command(sandbox, chmod, timeout=COMMAND_TIMEOUT)
                if result.exit_code:
                    raise _failure(
                        "paper_ingest.chmod", "ModeFailed", retryable=False,
                        sandbox=sandbox.sandbox_id,
                    )
                result = await self._command(
                    sandbox, digest_command(f"{parent}/{staging}"),
                    timeout=COMMAND_TIMEOUT,
                )
                checked = (result.stdout or "").strip().rsplit("\n", 1)[-1]
                if result.exit_code or checked != digest:
                    raise ArtifactError("Uploaded NFS paper does not match the approved digest")
                exists = await self._command(
                    sandbox,
                    f"if [ -L {shlex.quote(final)} ]; then echo UNSAFE; "
                    f"elif [ -d {shlex.quote(final)} ]; then echo EXISTS; else echo MISSING; fi",
                    timeout=MOUNT_CHECK_TIMEOUT,
                )
                state = (exists.stdout or "").strip().rsplit("\n", 1)[-1]
                if state == "UNSAFE":
                    raise ArtifactError("NFS paper directory is a symbolic link")
                if state == "EXISTS":
                    # A content-addressed directory already on NFS is reused
                    # only after its bytes match the approved local tree.
                    checked = await self._command(
                        sandbox, digest_command(final), timeout=COMMAND_TIMEOUT,
                    )
                    current = (checked.stdout or "").strip().rsplit("\n", 1)[-1]
                    if checked.exit_code or current != digest:
                        raise ArtifactError(
                            "NFS paper directory already exists with different contents"
                        )
                    await self._command(
                        sandbox, f"set +e; rm -rf -- {shlex.quote(parent + '/' + staging)}",
                        timeout=CLEANUP_TIMEOUT,
                    )
                else:
                    result = await self._command(
                        sandbox, _python(
                            _COMMIT_SCRIPT.replace("__PAPER_NAMESPACE__", PAPER_NAMESPACE),
                            MOUNT_DIR, paper_id, digest, staging,
                        ), timeout=COMMAND_TIMEOUT,
                    )
                    if result.exit_code:
                        raise _failure(
                            "paper_ingest.commit", "CommitFailed", retryable=False,
                            sandbox=sandbox.sandbox_id,
                        )
                    fields = (result.stdout or "").split()
                    if fields != ["OK", digest]:
                        raise _failure(
                            "paper_ingest.commit", "CommitProtocol", retryable=False,
                            sandbox=sandbox.sandbox_id,
                        )
            except BaseException:
                with suppress(Exception):
                    await self._command(
                        sandbox,
                        f"set +e; rm -rf -- {shlex.quote(parent + '/' + staging)}",
                        timeout=CLEANUP_TIMEOUT,
                    )
                raise
            finally:
                if manifest is not None:
                    with suppress(Exception):
                        await self._command(
                            sandbox, f"set +e; rm -f -- {shlex.quote(manifest)}",
                            timeout=CLEANUP_TIMEOUT,
                        )
        return reference

    @asynccontextmanager
    async def _storage(self):
        from e2b import AsyncSandbox

        sandbox = await _bounded_rpc(
            "paper_ingest.create",
            lambda: AsyncSandbox.create(
                template=self.template,
                timeout=SANDBOX_TIMEOUT,
                api_headers={"X-E2B-Pool": self.pool},
                secure=True,
                network={
                    "allow_out": [NFS_SERVER],
                    "deny_out": ["0.0.0.0/0"],
                },
                metadata={"x5.role": "paper-storage"},
            ),
            sandbox=None, timeout=CREATE_TIMEOUT,
        )
        try:
            await self._assert_isolated(sandbox)
            await self._mount(sandbox)
            yield sandbox
        finally:
            with suppress(Exception):
                await self._unmount(sandbox)
            with suppress(Exception):
                await _bounded_rpc(
                    "paper_ingest.kill", sandbox.kill,
                    sandbox=sandbox.sandbox_id, timeout=SANDBOX_CLEANUP_TIMEOUT,
                )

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
                "paper_ingest.isolation", "CredentialsPresent", retryable=False,
                sandbox=sandbox.sandbox_id,
            )
        if result.exit_code:
            raise _failure(
                "paper_ingest.isolation", "IsolationCheckFailed", retryable=True,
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
                "paper_ingest.mount", "MountCheckFailed", retryable=True,
                sandbox=sandbox.sandbox_id,
            )
        state = (prepare.stdout or "").strip()
        if state == NFS_SOURCE:
            return
        if state != "UNMOUNTED":
            raise _failure(
                "paper_ingest.mount", "WrongMount", retryable=False,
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
                "paper_ingest.mount", "MountFailed", retryable=True,
                sandbox=sandbox.sandbox_id,
            )

    async def _unmount(self, sandbox):
        with suppress(Exception):
            await self._command(
                sandbox,
                "set +e; "
                f"if mountpoint -q {MOUNT_DIR}; then "
                f"umount {MOUNT_DIR} 2>/dev/null || umount -l {MOUNT_DIR} 2>/dev/null; "
                "fi; rmdir " + MOUNT_DIR + " 2>/dev/null; exit 0",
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
                return exc

        return await _bounded_rpc(
            "paper_ingest.commands_run", invoke,
            sandbox=sandbox.sandbox_id, timeout=timeout + 10,
        )


__all__ = ["PaperIngest"]
