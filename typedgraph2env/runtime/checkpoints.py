"""Crash-safe atomic persistence, flock mutual exclusion, contract-fingerprinted checkpoints, and two-phase publish."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import shutil
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any


def _fsync_dir(dir_path: Path) -> None:
    try:
        fd = os.open(str(dir_path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write_bytes(path: Path, data: bytes, *, mode: int = 0o644) -> str:
    """Write bytes atomically with O_CREAT|O_EXCL temp file, fsync, read-back SHA-256 check, os.replace, and dir fsync."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    expected_digest = sha256_bytes(data)
    tmp_path = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        # Read-back integrity verification to catch soft-NFS/partial-write corruption.
        readback = tmp_path.read_bytes()
        if sha256_bytes(readback) != expected_digest:
            raise OSError(f"Read-back SHA-256 mismatch writing {tmp_path}")
        os.replace(str(tmp_path), str(path))
        _fsync_dir(path.parent)
        return expected_digest
    except BaseException:
        with suppress(OSError):
            tmp_path.unlink()
        raise


def atomic_write_json(path: Path, obj: Any, *, mode: int = 0o644) -> str:
    payload = (json.dumps(obj, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    return atomic_write_bytes(path, payload, mode=mode)


def _is_nfs_backed_path(path: Path) -> bool:
    """Return True if `path` resides on an `nfs` or `nfs4` mount (where `nolock` disables POSIX flock)."""
    mounts_file = Path("/proc/mounts")
    if not mounts_file.is_file():
        return False
    try:
        resolved = path.expanduser().resolve(strict=False).as_posix()
        best_mp = ""
        best_fs = ""
        for raw_line in mounts_file.read_text(encoding="utf-8", errors="ignore").splitlines():
            parts = raw_line.split()
            if len(parts) < 3:
                continue
            mp, fstype = parts[1], parts[2]
            if resolved == mp or resolved.startswith(mp.rstrip("/") + "/") or mp == "/":
                if len(mp) >= len(best_mp):
                    best_mp = mp
                    best_fs = fstype
        return best_fs in {"nfs", "nfs4"}
    except OSError:
        return False


def resolve_local_flock_path(lock_path: Path) -> Path:
    """Keep `lock_path` as-is on local filesystems; reroute to `/tmp/tg2e-locks/` if `lock_path` is on NFS."""
    lock_path = Path(lock_path)
    if not _is_nfs_backed_path(lock_path):
        return lock_path
    key = hashlib.sha256(lock_path.expanduser().resolve(strict=False).as_posix().encode("utf-8")).hexdigest()[:24]
    return Path("/tmp/tg2e-locks") / f"{lock_path.name}.{key}.lock"


class FileLock:
    """Single-instance flock mutex for per-run and batch-level isolation (nolock-NFS safe)."""

    def __init__(self, lock_path: Path, *, non_blocking: bool = True, shared: bool = False) -> None:
        self.requested_lock_path = Path(lock_path)
        self.lock_path = resolve_local_flock_path(self.requested_lock_path)
        self.non_blocking = non_blocking
        self.shared = shared
        self._fd: int | None = None

    def __enter__(self) -> FileLock:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o644)
        flags = fcntl.LOCK_SH if self.shared else fcntl.LOCK_EX
        if self.non_blocking:
            flags |= fcntl.LOCK_NB
        try:
            fcntl.flock(self._fd, flags)
        except BlockingIOError:
            os.close(self._fd)
            self._fd = None
            raise BlockingIOError(f"Lock already held: {self.lock_path}")
        except OSError:
            os.close(self._fd)
            self._fd = None
            raise
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._fd is not None:
            with suppress(OSError):
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            with suppress(OSError):
                os.close(self._fd)
            self._fd = None


def tree_sha256(root: Path) -> str:
    """Deterministic SHA-256 digest of a file or directory tree (skips symlinks and pycache)."""
    root = Path(root)
    if root.is_file() and not root.is_symlink():
        return sha256_bytes(root.read_bytes())
    h = hashlib.sha256()
    if not root.is_dir():
        return h.hexdigest()
    for item in sorted(root.rglob("*")):
        if item.is_symlink() or not item.is_file():
            continue
        if "__pycache__" in item.parts or item.suffix == ".pyc":
            continue
        rel = item.relative_to(root).as_posix()
        digest = sha256_bytes(item.read_bytes())
        mode = item.stat().st_mode & 0o777
        h.update(json.dumps([rel, mode, digest], ensure_ascii=True).encode("utf-8") + b"\n")
    return h.hexdigest()


STAGE_ORDER: tuple[str, ...] = (
    "GRAPH_BUILD",
    "COMPILE_SAMPLE",
    "ENV_INSTANTIATE",
    "HACKCHECK",
    "CALIBRATE",
)


def _file_digest_or_empty(path: Path) -> str:
    if not path.is_file():
        return ""
    try:
        return sha256_bytes(path.read_bytes())
    except OSError:
        return ""


def compute_stage_contracts(
    skills_root: Path,
    compiler_fp: dict[str, Any],
    *,
    ablation_mode: str = "full",
) -> dict[str, str]:
    """Compute independent SHA-256 contract fingerprints per pipeline stage.

    Modifying a downstream skill only invalidates that stage and its downstream dependents,
    preserving valid upstream checkpoints.
    """
    skills_root = Path(skills_root)
    comp_agg = str(compiler_fp.get("aggregate_sha256", ""))

    def _digest(*parts: str) -> str:
        return sha256_bytes("\n".join(parts).encode("utf-8"))

    graph_skill = _file_digest_or_empty(skills_root / "graph_construction" / "SKILL.md")
    env_skill = _file_digest_or_empty(skills_root / "env_instantiation" / "SKILL.md")
    direct_skill = _file_digest_or_empty(skills_root / "direct_construction" / "SKILL.md")
    hackcheck_skill = _file_digest_or_empty(skills_root / "hackcheck" / "SKILL.md")

    return {
        "GRAPH_BUILD": _digest("GRAPH_BUILD", ablation_mode, comp_agg, graph_skill),
        "COMPILE_SAMPLE": _digest("COMPILE_SAMPLE", ablation_mode, comp_agg),
        "ENV_INSTANTIATE": _digest("ENV_INSTANTIATE", ablation_mode, env_skill, direct_skill),
        "HACKCHECK": _digest("HACKCHECK", ablation_mode, hackcheck_skill),
        "CALIBRATE": _digest("CALIBRATE", ablation_mode),
    }


class CheckpointStore:
    """Per-seed checkpoint store with SHA-256 verification and partial contract invalidation."""

    def __init__(self, state_dir: Path, stage_contracts: dict[str, str]) -> None:
        self.state_dir = Path(state_dir)
        self.stage_contracts = dict(stage_contracts)
        self.can_save: bool = True

    def _path(self, seed_id: str) -> Path:
        safe = "".join(c if c.isalnum() or c in "._-" else "_" for c in seed_id)
        return self.state_dir / f"{safe}.json"

    def load(self, seed_id: str) -> dict[str, Any]:
        path = self._path(seed_id)
        if not path.is_file():
            return {"seed_id": seed_id, "stages": {}}
        try:
            raw = path.read_bytes()
            envelope = json.loads(raw.decode("utf-8"))
            if not isinstance(envelope, dict):
                raise ValueError("Checkpoint envelope must be a JSON object")
            payload = envelope.get("payload")
            expected_sha = str(envelope.get("payload_sha256", ""))
            if not isinstance(payload, dict) or not expected_sha:
                raise ValueError("Checkpoint envelope missing payload or payload_sha256")
            canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
            if sha256_bytes(canonical) != expected_sha:
                raise ValueError("Checkpoint payload SHA-256 mismatch (corrupted checkpoint)")
        except Exception:
            # Stability guard: if restore fails, disable overwrite so empty state cannot clobber healthy remote backup.
            self.can_save = False
            return {"seed_id": seed_id, "stages": {}, "_restore_failed": True}

        stages = payload.get("stages")
        if not isinstance(stages, dict):
            return {"seed_id": seed_id, "stages": {}}

        # Invalidate from the first stage whose contract fingerprint drifted.
        kept_stages: dict[str, Any] = {}
        drifted = False
        for stage_name in STAGE_ORDER:
            entry = stages.get(stage_name)
            if not isinstance(entry, dict):
                continue
            if drifted:
                continue
            cur_fp = self.stage_contracts.get(stage_name, "")
            saved_fp = str(entry.get("contract_sha256", ""))
            if saved_fp and cur_fp and saved_fp != cur_fp:
                drifted = True
                continue
            kept_stages[stage_name] = entry

        return {
            "seed_id": str(payload.get("seed_id", seed_id)),
            "stages": kept_stages,
            "metadata": dict(payload.get("metadata") or {}),
            "_invalidated_on_drift": drifted,
        }

    def save_stage(
        self,
        seed_id: str,
        stage_name: str,
        data: dict[str, Any],
        *,
        state: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        if not self.can_save:
            return False
        current = state if state is not None else self.load(seed_id)
        if not self.can_save:
            return False
        stages = current.setdefault("stages", {})
        stages[stage_name] = {
            "contract_sha256": self.stage_contracts.get(stage_name, ""),
            "data": data,
        }
        payload = {
            "seed_id": seed_id,
            "stages": stages,
            "metadata": metadata if metadata is not None else dict(current.get("metadata") or {}),
        }
        canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        envelope = {
            "payload_sha256": sha256_bytes(canonical),
            "payload": payload,
        }
        atomic_write_json(self._path(seed_id), envelope)
        return True


def _copy_dir_verified(src: Path, dst: Path, expected_digest: str) -> None:
    tmp_dst = dst.with_name(f".{dst.name}.{uuid.uuid4().hex}.tmp")
    if tmp_dst.exists():
        shutil.rmtree(tmp_dst)
    try:
        shutil.copytree(src, tmp_dst, symlinks=False)
        copied_digest = tree_sha256(tmp_dst)
        if copied_digest != expected_digest:
            raise OSError(
                f"Verified copy digest mismatch: expected {expected_digest}, got {copied_digest}"
            )
        if dst.exists():
            backup = dst.with_name(f".{dst.name}.{uuid.uuid4().hex}.old")
            os.replace(str(dst), str(backup))
            try:
                os.replace(str(tmp_dst), str(dst))
            finally:
                with suppress(OSError):
                    shutil.rmtree(backup)
        else:
            os.replace(str(tmp_dst), str(dst))
        _fsync_dir(dst.parent)
    except BaseException:
        with suppress(OSError):
            if tmp_dst.exists():
                shutil.rmtree(tmp_dst)
        raise


def two_phase_publish(
    src_dir: Path,
    deliverable_dir: Path,
    intent_path: Path,
    result_path: Path,
    result_payload: dict[str, Any],
    *,
    move_source: bool = False,
) -> str:
    """Two-phase crash-safe publication: digest -> .publication.json intent -> EXDEV-safe replace -> result.json."""
    src_dir = Path(src_dir)
    deliverable_dir = Path(deliverable_dir)
    intent_path = Path(intent_path)
    result_path = Path(result_path)

    # Resume path: if intent already exists and deliverable matches digest, finish result.json idempotently.
    if intent_path.is_file() and deliverable_dir.is_dir():
        try:
            intent = json.loads(intent_path.read_text(encoding="utf-8"))
            target_digest = str(intent.get("release_digest", ""))
            if target_digest and tree_sha256(deliverable_dir) == target_digest:
                final_payload = dict(result_payload)
                final_payload["release_digest"] = target_digest
                atomic_write_json(result_path, final_payload)
                return target_digest
        except Exception:
            pass

    if not src_dir.is_dir():
        raise FileNotFoundError(f"Publication source directory missing: {src_dir}")

    digest = tree_sha256(src_dir)
    deliverable_dir.parent.mkdir(parents=True, exist_ok=True)
    intent = {
        "src_dir": str(src_dir),
        "deliverable_dir": str(deliverable_dir),
        "release_digest": digest,
        "result_path": str(result_path),
        "status": "pending",
    }
    atomic_write_json(intent_path, intent)

    if move_source:
        try:
            if deliverable_dir.exists():
                backup = deliverable_dir.with_name(f".{deliverable_dir.name}.{uuid.uuid4().hex}.old")
                os.replace(str(deliverable_dir), str(backup))
                try:
                    os.replace(str(src_dir), str(deliverable_dir))
                finally:
                    with suppress(OSError):
                        shutil.rmtree(backup)
            else:
                os.replace(str(src_dir), str(deliverable_dir))
            _fsync_dir(deliverable_dir.parent)
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            _copy_dir_verified(src_dir, deliverable_dir, digest)
            with suppress(OSError):
                shutil.rmtree(src_dir)
    else:
        _copy_dir_verified(src_dir, deliverable_dir, digest)

    # Confirm post-publish digest before committing result.json.
    actual_digest = tree_sha256(deliverable_dir)
    if actual_digest != digest:
        raise OSError(f"Post-publish digest mismatch: expected {digest}, got {actual_digest}")

    intent["status"] = "committed"
    atomic_write_json(intent_path, intent)

    final_payload = dict(result_payload)
    final_payload["release_digest"] = digest
    atomic_write_json(result_path, final_payload)
    return digest
