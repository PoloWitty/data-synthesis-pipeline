"""Controller-side layout for managed batches and their approved paper inputs."""

import errno
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from ..backends.paper_nfs import (
    PaperNFS, read_paper_reference, write_paper_reference,
)
from ..packaging.artifacts import (
    PAPER_MAX_BYTES, PAPER_MAX_FILES, ArtifactError, release_digest, tree_files,
)
from .checkpoints import directory, present

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")


def safe_name(value):
    return isinstance(value, str) and bool(NAME.fullmatch(value))


def _mkdir(path):
    path.mkdir(mode=0o700, exist_ok=True)
    directory(path)
    return path


@dataclass(frozen=True)
class Workspace:
    root: Path
    batch: str
    run_id: str

    def __post_init__(self):
        for label, value in (("batch", self.batch), ("run ID", self.run_id)):
            if not safe_name(value):
                raise ArtifactError(f"Invalid workspace {label}")
        if self.run_id == "observability":
            raise ArtifactError("Run ID is reserved for batch observability")
        root = self.root.absolute()
        if root.resolve() != root:
            raise ArtifactError("Workspace path must not contain symbolic links")
        object.__setattr__(self, "root", root)

    @property
    def intermediates(self):
        return self.root / "intermediates" / self.batch

    @property
    def run_dir(self):
        return self.intermediates / self.run_id

    @property
    def delivery(self):
        return self.root / "deliverables" / self.batch / self.run_id

    @property
    def observability(self):
        return self.intermediates / "observability"

    def prepare(self):
        _mkdir(self.root)
        _mkdir(self.root / "papers")
        _mkdir(self.root / "intermediates")
        _mkdir(self.intermediates)
        _mkdir(self.root / "deliverables")
        _mkdir(self.delivery.parent)
        if present(self.delivery):
            directory(self.delivery)
        if present(self.observability):
            directory(self.observability)

    def _store_paper_reference(self, reference, paper_id):
        if reference.paper_id != paper_id:
            raise ArtifactError("NFS paper reference does not match the approved paper ID")
        papers = self.root / "papers"
        _mkdir(papers)
        target = papers / paper_id
        if present(target):
            if target.is_symlink() or not target.is_dir():
                raise ArtifactError("Stored paper is not a directory")
            existing = read_paper_reference(target)
            if existing is None:
                raise ArtifactError(
                    "Stored paper is a local tree, not an NFS reference; "
                    "use a fresh workspace or remove the raw paper tree"
                )
            if existing != reference:
                raise ArtifactError("Paper content changed for an existing paper ID")
            marker = target / ".x5-paper.json"
            if marker.read_bytes() != reference.manifest_bytes():
                raise ArtifactError("Paper content changed for an existing paper ID")
            if marker.stat().st_mode & 0o777 != 0o600:
                marker.chmod(0o600)
            return target
        with TemporaryDirectory(prefix=".import-", dir=papers) as tmp:
            staging = Path(tmp) / "paper"
            staging.mkdir(mode=0o700)
            write_paper_reference(staging, reference)
            try:
                staging.rename(target)
            except OSError as exc:
                if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                    raise
        if read_paper_reference(target) != reference:
            raise ArtifactError("Stored paper does not match its NFS reference")
        return target

    def store_paper(self, source, paper_id):
        """Store one private snapshot or NFS reference under papers/<paper_id>.

        A local paper is copied and hashed so a later run can reuse it
        byte-for-byte.  A paper already stored on NFS keeps only its reference
        manifest; the sandbox mounts the referenced version read-only.  In both
        cases a different payload for an existing paper ID is rejected instead
        of overwritten.
        """
        if not safe_name(paper_id):
            raise ArtifactError("Invalid paper ID")
        if isinstance(source, PaperNFS):
            return self._store_paper_reference(source, paper_id)
        source = source.absolute()
        if source.resolve() != source:
            raise ArtifactError("Paper path must not contain symbolic links")
        papers = self.root / "papers"
        if source.is_relative_to(self.root) and not source.is_relative_to(papers):
            raise ArtifactError("Workspace inputs must come from the papers directory")
        if papers.is_relative_to(source):
            raise ArtifactError("Paper input cannot contain the workspace paper store")
        files = list(tree_files(source, max_bytes=PAPER_MAX_BYTES, max_files=PAPER_MAX_FILES))
        if not files:
            raise ArtifactError("Paper directory is empty")
        digest = release_digest(source, max_bytes=PAPER_MAX_BYTES, max_files=PAPER_MAX_FILES)
        target = papers / paper_id
        if present(target):
            if target.is_symlink() or not target.is_dir():
                raise ArtifactError("Stored paper is not a directory")
            if release_digest(target, max_bytes=PAPER_MAX_BYTES, max_files=PAPER_MAX_FILES) != digest:
                raise ArtifactError("Paper content changed for an existing paper ID")
            return target
        with TemporaryDirectory(prefix=".import-", dir=papers) as tmp:
            staging = Path(tmp) / "paper"
            staging.mkdir(mode=0o700)
            for file in files:
                dst = staging / file.relative_to(source)
                dst.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                shutil.copyfile(file, dst)
                dst.chmod(file.stat().st_mode & 0o777)
            if release_digest(staging, max_bytes=PAPER_MAX_BYTES, max_files=PAPER_MAX_FILES) != digest:
                raise ArtifactError("Paper changed during snapshot")
            try:
                staging.rename(target)
            except OSError as exc:
                if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                    raise
        if release_digest(target, max_bytes=PAPER_MAX_BYTES, max_files=PAPER_MAX_FILES) != digest:
            raise ArtifactError("Stored paper does not match its snapshot digest")
        return target


def publish_task(candidate, delivery, digest):
    """Make the audited tree visible atomically, including across filesystems."""
    if release_digest(candidate) != digest:
        raise ArtifactError("Candidate changed after audit")
    _mkdir(delivery)
    task = delivery / "task"
    if present(task):
        raise ArtifactError("Delivery task already exists")
    try:
        candidate.rename(task)
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            raise
        with TemporaryDirectory(prefix=".publication-", dir=delivery) as tmp:
            staging = Path(tmp) / "task"
            shutil.copytree(candidate, staging, symlinks=True)
            if release_digest(staging) != digest:
                raise ArtifactError("Delivery copy does not match its audited digest")
            staging.rename(task)
    fd = os.open(delivery, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
