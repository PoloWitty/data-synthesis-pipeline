"""Compiler immutability fingerprinting and tamper detection."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


class CompilerTamperError(RuntimeError):
    """Raised when typedgraph2env compiler source files do not match the expected fingerprint."""


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def compute_compiler_fingerprint() -> dict[str, Any]:
    """Compute SHA-256 hashes over sorted `typedgraph2env/compiler/*.py` files."""
    compiler_dir = Path(__file__).resolve().parent
    py_files = sorted(p for p in compiler_dir.glob("*.py") if p.is_file())
    files: dict[str, str] = {}
    agg = hashlib.sha256()

    for py_path in py_files:
        digest = _sha256_bytes(py_path.read_bytes())
        files[py_path.name] = digest
        agg.update(f"{py_path.name}:{digest}\n".encode("utf-8"))

    return {
        "files": files,
        "aggregate_sha256": agg.hexdigest(),
    }


def write_compiler_fingerprint(path: Path | str) -> dict[str, Any]:
    """Compute compiler fingerprint and write it as JSON to `path`."""
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fp = compute_compiler_fingerprint()
    out_path.write_text(json.dumps(fp, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return fp


def verify_compiler(expected: Path | str | dict[str, Any]) -> dict[str, Any]:
    """Verify current compiler files against `expected` fingerprint Path or dict."""
    if isinstance(expected, (Path, str)):
        exp_path = Path(expected)
        try:
            expected_fp = json.loads(exp_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise CompilerTamperError(f"Failed to load compiler fingerprint from {exp_path}: {exc}") from exc
    elif isinstance(expected, dict):
        expected_fp = expected
    else:
        raise CompilerTamperError(f"Expected Path or dict, got {type(expected).__name__}")

    if not isinstance(expected_fp, dict) or not isinstance(expected_fp.get("files"), dict):
        raise CompilerTamperError("Malformed compiler fingerprint: missing 'files' dict.")

    current_fp = compute_compiler_fingerprint()
    exp_files = {str(k): str(v) for k, v in expected_fp["files"].items()}
    cur_files = current_fp["files"]

    diffs: list[str] = []
    for name in sorted(set(exp_files) | set(cur_files)):
        if name not in cur_files:
            diffs.append(f"missing:{name}")
        elif name not in exp_files:
            diffs.append(f"unexpected:{name}")
        elif cur_files[name] != exp_files[name]:
            diffs.append(f"modified:{name}")

    exp_agg = str(expected_fp.get("aggregate_sha256") or "")
    if exp_agg and exp_agg != current_fp["aggregate_sha256"]:
        diffs.append("aggregate_sha256_mismatch")

    if diffs:
        raise CompilerTamperError(
            "Compiler integrity check failed: " + ", ".join(diffs)
        )

    return current_fp
