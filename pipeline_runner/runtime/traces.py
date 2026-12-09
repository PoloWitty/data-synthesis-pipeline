"""Append-only controller-local archive of raw authoring execution transcripts.

Each authoring execution gets its own immutable archive, so a replacement VM can
read every trace that was available before a resume instead of only the last
one. Audit never receives this store.
"""

import os
import re
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from ..packaging.artifacts import ArtifactError

TRACE_DIRECTORY = "authoring-traces"
BLIND_SOLVE_TRACE_DIRECTORY = "blind-solve-traces"
VERIFIER_TRACE_DIRECTORY = "verifier-traces"
AUDIT_TRACE_DIRECTORY = "audit-traces"
LEGACY_TRACE = "latest-authoring-trace.tar.gz"
TRACE_NAME = re.compile(
    r"(?P<sequence>[0-9]{4,})-(?P<stage>[a-z0-9][a-z0-9-]{0,63})-(?P<id>[0-9a-f]{32})\.tar\.gz",
)
STAGE_LABEL = re.compile(r"[^a-z0-9-]+")


def present(path):
    return path.exists() or path.is_symlink()


def stage_label(value):
    label = STAGE_LABEL.sub("-", str(value or "").lower()).strip("-")[:64]
    return label or "authoring"


@dataclass(frozen=True)
class TraceEntry:
    path: Path
    stage: str
    sequence: int
    identifier: str
    legacy: bool = False


class AuthoringTraces:
    """Save one raw archive per execution and enumerate all saved archives.

    New archives live under ``<private>/<directory>`` with a zero-padded
    sequence prefix, so directory order matches save order across VMs and
    resumes. The older single ``latest-authoring-trace.tar.gz`` file is still
    restored for the shared authoring store when runs were interrupted before
    this layout existed, but it is never rewritten. Verifier and audit stores
    use their own directories so a resumed stage sees only its own history.
    """

    def __init__(self, private, directory=TRACE_DIRECTORY, *, legacy=True):
        self.private = private
        self.directory = private / directory
        self.legacy = private / LEGACY_TRACE if legacy else None

    def entries(self):
        records = []
        if self.legacy is not None and present(self.legacy):
            records.append(TraceEntry(self.legacy, "authoring", 0, "legacy", legacy=True))
        if present(self.directory):
            if self.directory.is_symlink() or not self.directory.is_dir():
                raise ArtifactError("Invalid authoring trace archive")
            for path in self.directory.iterdir():
                match = TRACE_NAME.fullmatch(path.name)
                if match is None or not present(path):
                    continue
                records.append(TraceEntry(
                    path, match["stage"], int(match["sequence"]), match["id"],
                ))
        return sorted(records, key=lambda record: (record.sequence, record.path.name))

    def save(self, stage, data):
        if self.directory.is_symlink() or (
            self.directory.exists() and not self.directory.is_dir()
        ):
            raise ArtifactError("Invalid authoring trace archive")
        self.directory.mkdir(mode=0o700, exist_ok=True)
        label = stage_label(stage)
        sequence = 1 + max(
            (record.sequence for record in self.entries() if not record.legacy), default=0,
        )
        identifier = uuid4().hex
        path = self.directory / f"{sequence:04d}-{label}-{identifier}.tar.gz"
        temp = self.directory / f".trace-{uuid4().hex}.tmp"
        try:
            fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            temp.replace(path)
            fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            temp.unlink(missing_ok=True)
        return TraceEntry(path, label, sequence, identifier)
