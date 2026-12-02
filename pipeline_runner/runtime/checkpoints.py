"""Controller-local ledger for replaying complete stage handoffs, not sessions."""

import hashlib
import json
import os
import re
import stat
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from uuid import uuid4

from ..packaging.artifacts import ArtifactError, read_json, release_digest, required_file

UUID = re.compile(r"[0-9a-f]{32}")
VERSION = 1
ORIGIN_FIELDS = (
    "origin_run_id", "origin_execution", "started_at", "finished_at", "trial", "trace_status",
)


def present(path):
    return path.exists() or path.is_symlink()


def directory(path):
    if path.is_symlink() or not path.is_dir():
        raise ArtifactError(f"Expected a regular run directory: {path.name}")


def unused(path):
    if present(path) or present(path.with_name(f"{path.name}-infra-retry")):
        return path.with_name(f"{path.name}-resume-{uuid4().hex}")
    return path


def atomic_json(path, data):
    temp = path.with_name(f".checkpoint-{uuid4().hex}.tmp")
    try:
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temp.replace(path)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temp.unlink(missing_ok=True)


@contextmanager
def run_lock(run_dir):
    directory(run_dir)
    fd = os.open(run_dir / ".run.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ArtifactError("Invalid run lock")
        try:
            flock(fd, LOCK_EX | LOCK_NB)
        except BlockingIOError as exc:
            raise ArtifactError("Run directory is already in use") from exc
        yield
    finally:
        os.close(fd)


class Checkpoints:
    def __init__(self, run_dir, *, resume, capability, paper_id, paper, scratch_batch, contract):
        self.paper = paper
        self.paper_digest = release_digest(paper)
        identity = {
            "version": VERSION, "capability": capability, "paper_id": paper_id,
            "paper_sha256": self.paper_digest, "scratch_batch": scratch_batch, "contract": contract,
        }
        manifest = run_dir / "run.json"
        if resume:
            if not present(manifest):
                raise ArtifactError("No resumable run manifest; older runs cannot be resumed")
            saved = read_json(manifest)
            self.id = saved.get("checkpoint_id")
            if not isinstance(self.id, str) or not UUID.fullmatch(self.id):
                raise ArtifactError("Invalid checkpoint ID")
            if saved.get("contract") != contract:
                raise ArtifactError("Runner or skill contract changed; resume with the original implementation")
            if saved != {
                **identity, "checkpoint_id": self.id,
            }:
                raise ArtifactError("Resume requires the original capability, paper ID, paper contents and scratch batch")
        else:
            self.id = uuid4().hex
            atomic_json(manifest, {**identity, "checkpoint_id": self.id})

    def fingerprint(self, inputs):
        # Include actual upstream/feedback bytes and the exact cleaned candidate
        # for audit. The approved paper was checked once at invocation start.
        hashes = {}
        for name, source in inputs.items():
            if source == self.paper:
                hashes[name] = self.paper_digest
            elif source.is_dir():
                hashes[name] = release_digest(source)
            else:
                with required_file(source).open("rb") as stream:
                    hashes[name] = hashlib.file_digest(stream, "sha256").hexdigest()
        return hashes

    @staticmethod
    def _marker(target):
        return target.with_name(f".{target.name}.complete.json")

    @staticmethod
    def _valid_attempt(target, name):
        return isinstance(name, str) and re.fullmatch(
            re.escape(target.name) + r"(?:-resume-[0-9a-f]{32})?(?:-infra-retry)?", name,
        )

    def load(self, target, inputs):
        marker = self._marker(target)
        if not present(marker):
            return None
        record = read_json(marker)
        name = record.get("attempt")
        sandbox = record.get("sandbox")
        if not self._valid_attempt(target, name) or not isinstance(sandbox, str) or not sandbox:
            raise ArtifactError(f"Invalid checkpoint: {target.name}")
        attempt = target.with_name(name)
        directory(attempt)
        response = attempt / "response"
        if record.get("inputs") != inputs or record.get("sha256") != release_digest(response):
            raise ArtifactError(f"Checkpoint inputs or response changed: {target.name}")
        return response, sandbox, self._origin(record, target)

    @staticmethod
    def _origin(record, target):
        """Return the completed execution that produced this checkpoint, if recorded."""
        if not any(field in record for field in ORIGIN_FIELDS):
            return None
        run_id = record.get("origin_run_id")
        execution = record.get("origin_execution")
        if not isinstance(run_id, str) or not UUID.fullmatch(run_id) or not isinstance(execution, str) or not execution:
            raise ArtifactError(f"Invalid checkpoint: {target.name}")
        origin = {"origin_run_id": run_id, "origin_execution": execution}
        for key in ("started_at", "finished_at", "trial", "trace_status"):
            value = record.get(key)
            if value is None:
                continue
            if not isinstance(value, str) or not value:
                raise ArtifactError(f"Invalid checkpoint: {target.name}")
            origin[key] = value
        return origin

    def save(self, target, inputs, response, sandbox, origin=None):
        record = {
            "attempt": response.parent.name, "inputs": inputs,
            "sha256": release_digest(response), "sandbox": sandbox,
        }
        if origin:
            record.update({
                key: origin[key] for key in ORIGIN_FIELDS
                if isinstance(origin.get(key), str) and origin[key]
            })
        atomic_json(self._marker(target), record)
