"""Safe seed ingestion, zip-bomb/symlink guards, priority budget convergence, and agent staging."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import zipfile
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

from typedgraph2env.runtime.config import TERMINAL_BENCH_CANARY_GUID
from typedgraph2env.runtime.nfs_storage import (
    SEED_PLAN_FILENAME,
    NFSSeedMountItem,
    canonical_seed_nfs_rel_path,
)

DEFAULT_MAX_SEED_BYTES = 512 * 1024 * 1024
DEFAULT_MAX_SEED_FILES = 8192

_MAX_ZIP_RATIO = 100.0
_ZIP_RATIO_MIN_BYTES = 1024
_CANARY_RE = re.compile(re.escape(TERMINAL_BENCH_CANARY_GUID), re.IGNORECASE)

_CATEGORY_PRIORITY: tuple[str, ...] = (
    "core_data",
    "archive",
    "code",
    "text_or_image",
)

_ARCHIVE_SUFFIXES = frozenset({
    ".zip", ".tar", ".gz", ".tgz", ".bz2", ".xz", ".7z", ".rar", ".zst",
})
_CODE_SUFFIXES = frozenset({
    ".py", ".r", ".m", ".sh", ".bash", ".jl", ".cpp", ".cc", ".c", ".h",
    ".hpp", ".java", ".js", ".ts", ".ipynb", ".pl", ".rb", ".go", ".rs",
})
_TEXT_OR_IMAGE_SUFFIXES = frozenset({
    ".md", ".txt", ".rst", ".pdf", ".html", ".htm",
    ".png", ".jpg", ".jpeg", ".gif", ".svg", ".tif", ".tiff", ".bmp", ".webp",
})
_STAGE_STRIP_SUFFIXES = frozenset({".md", ".txt", ".json"})
_CANARY_SCAN_SUFFIXES = frozenset({
    ".md", ".txt", ".json", ".jsonl", ".py", ".r", ".m", ".sh", ".csv", ".tsv", ".yml", ".yaml",
})
_MAX_CANARY_SCAN_BYTES = 16 * 1024 * 1024


@dataclass
class LoadedSeed:
    """Normalized representation of an ingested SE or Paper seed."""

    seed_id: str
    pillar: str
    seed_dir: Path
    files: tuple[dict[str, Any], ...]
    total_bytes: int
    attribution: dict[str, Any]
    skipped_reason: str = ""
    canary_hits: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)
    coupled_members: tuple[LoadedSeed, ...] = ()
    bundle_graph: dict[str, Any] | None = None
    nfs_rel_path: str = ""

    def __post_init__(self) -> None:
        self.seed_dir = Path(self.seed_dir)
        self.files = tuple(self.files)
        self.metadata = dict(self.metadata)
        self.attribution = dict(self.attribution)
        self.coupled_members = tuple(self.coupled_members)
        if self.bundle_graph is not None:
            self.bundle_graph = dict(self.bundle_graph)
        if not self.nfs_rel_path and self.pillar in {"se", "paper"} and self.seed_id:
            self.nfs_rel_path = canonical_seed_nfs_rel_path(self.pillar, self.seed_id)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _validate_seed_root(seed_dir: Path) -> Path:
    seed_dir = Path(seed_dir)
    if seed_dir.is_symlink():
        raise ValueError(f"Symlink seed_dir rejected: {seed_dir}")
    if not seed_dir.exists():
        raise FileNotFoundError(f"Seed directory not found: {seed_dir}")
    if not seed_dir.is_dir():
        raise ValueError(f"Seed path is not a directory: {seed_dir}")
    return seed_dir.resolve()


def _is_unsafe_rel_path(rel_path: str) -> bool:
    if not rel_path or rel_path.startswith(("/", "\\")):
        return True
    if "\\" in rel_path:
        return True
    if len(rel_path) >= 2 and rel_path[1] == ":" and rel_path[0].isalpha():
        return True
    parts = PurePosixPath(rel_path).parts
    return ".." in parts


def _assert_safe_member(seed_dir: Path, seed_root: Path, target: Path) -> None:
    if target.is_symlink():
        raise ValueError(f"Symlink rejected in seed: {target}")
    rel_parts = target.relative_to(seed_dir).parts
    cur = seed_dir
    for part in rel_parts:
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"Symlink component rejected in seed: {cur}")
    resolved = target.resolve()
    if not resolved.is_relative_to(seed_root):
        raise ValueError(f"Path traversal rejected in seed: {target}")


def _scan_and_strip_text(text: str) -> tuple[str, int]:
    hits = len(_CANARY_RE.findall(text))
    if hits == 0:
        return text, 0
    return _CANARY_RE.sub("", text), hits


def _strip_canary_obj(obj: Any) -> tuple[Any, int]:
    if isinstance(obj, str):
        return _scan_and_strip_text(obj)
    if isinstance(obj, list):
        total = 0
        out = []
        for item in obj:
            cleaned, hits = _strip_canary_obj(item)
            total += hits
            out.append(cleaned)
        return out, total
    if isinstance(obj, dict):
        total = 0
        out_dict: dict[Any, Any] = {}
        for k, v in obj.items():
            ck, kh = _strip_canary_obj(k)
            cv, vh = _strip_canary_obj(v)
            total += kh + vh
            out_dict[ck] = cv
        return out_dict, total
    return obj, 0


def _read_json_safe(path: Path) -> tuple[Any, int]:
    raw_text = path.read_text(encoding="utf-8", errors="replace")
    _, raw_hits = _scan_and_strip_text(raw_text)
    data = json.loads(raw_text)
    cleaned, _ = _strip_canary_obj(data)
    return cleaned, raw_hits


def _make_file_entry(
    path: Path,
    rel_path: str,
    category: str,
    *,
    included: bool = True,
) -> dict[str, Any]:
    return {
        "rel_path": rel_path,
        "category": category,
        "size_bytes": path.stat().st_size,
        "sha256": _sha256_file(path),
        "included": included,
    }


def _apply_budget_convergence(
    entries: list[dict[str, Any]],
    *,
    max_bytes: int,
    max_files: int,
) -> tuple[tuple[dict[str, Any], ...], int, str]:
    by_cat: dict[str, list[dict[str, Any]]] = {cat: [] for cat in _CATEGORY_PRIORITY}
    for entry in entries:
        cat = entry["category"]
        by_cat.setdefault(cat, []).append(entry)
    for cat_list in by_cat.values():
        cat_list.sort(key=lambda e: e["rel_path"])

    core_files = by_cat["core_data"]
    core_bytes = sum(int(e["size_bytes"]) for e in core_files)
    if core_bytes > max_bytes or len(core_files) > max_files:
        dropped = tuple({**e, "included": False} for e in sorted(entries, key=lambda x: x["rel_path"]))
        return dropped, 0, "core_data_over_budget"

    used_bytes = 0
    used_files = 0
    decided: list[dict[str, Any]] = []
    for cat in _CATEGORY_PRIORITY:
        for entry in by_cat.get(cat, []):
            sz = int(entry["size_bytes"])
            if used_bytes + sz <= max_bytes and used_files + 1 <= max_files:
                decided.append({**entry, "included": True})
                used_bytes += sz
                used_files += 1
            else:
                decided.append({**entry, "included": False})

    decided.sort(key=lambda e: e["rel_path"])
    return tuple(decided), used_bytes, ""


def _inspect_zip_safety(zip_path: Path, rel_path: str, max_bytes: int, max_files: int) -> str:
    """Validate zip archive for path traversal, symlinks, and zip-bomb thresholds."""
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            infos = zf.infolist()
            if len(infos) > max_files:
                return "zip_bomb_detected"
            total_uncompressed = 0
            total_compressed = 0
            for info in infos:
                if _is_unsafe_rel_path(info.filename):
                    raise ValueError(f"Path traversal rejected in zip {rel_path}: {info.filename}")
                mode = (info.external_attr >> 16) & 0o170000
                if mode == 0o120000:
                    raise ValueError(f"Symlink entry rejected in zip {rel_path}: {info.filename}")
                total_uncompressed += max(0, int(info.file_size))
                total_compressed += max(0, int(info.compress_size))
                if total_uncompressed > max_bytes:
                    return "zip_bomb_detected"
                if info.file_size > _ZIP_RATIO_MIN_BYTES:
                    if info.compress_size <= 0 or (info.file_size / info.compress_size) > _MAX_ZIP_RATIO:
                        return "zip_bomb_detected"
            if total_uncompressed > _ZIP_RATIO_MIN_BYTES:
                if total_compressed <= 0 or (total_uncompressed / total_compressed) > _MAX_ZIP_RATIO:
                    return "zip_bomb_detected"
    except zipfile.BadZipFile as exc:
        raise ValueError(f"Corrupt zip archive {rel_path}: {exc}") from exc
    return ""


def _categorize_paper_file(rel_path: str, path: Path) -> str:
    suffix = path.suffix.lower()
    parts = PurePosixPath(rel_path).parts
    top = parts[0] if parts else ""
    if suffix in _ARCHIVE_SUFFIXES:
        return "archive"
    if rel_path in {"metadata.json", "asset_manifest.json"}:
        return "core_data"
    if rel_path in {"markdown.md", "content_list.json"}:
        return "text_or_image"
    if top == "code" or suffix in _CODE_SUFFIXES:
        return "code"
    if suffix in _TEXT_OR_IMAGE_SUFFIXES:
        return "text_or_image"
    if top == "data":
        return "core_data"
    return "text_or_image"


def load_se_seed(
    seed_dir: Path,
    *,
    max_bytes: int = DEFAULT_MAX_SEED_BYTES,
    max_files: int = DEFAULT_MAX_SEED_FILES,
) -> LoadedSeed:
    """Load a StackExchange seed (`main.json` + optional `related_*.json`)."""
    seed_dir = Path(seed_dir)
    seed_root = _validate_seed_root(seed_dir)

    main_path = seed_dir / "main.json"
    if not main_path.exists() and not main_path.is_symlink():
        raise FileNotFoundError(f"Missing main.json in SE seed: {seed_dir}")
    _assert_safe_member(seed_dir, seed_root, main_path)
    if not main_path.is_file():
        raise ValueError(f"main.json is not a regular file: {main_path}")

    main_data, canary_hits = _read_json_safe(main_path)
    if not isinstance(main_data, dict):
        raise ValueError(f"main.json must decode to a JSON object: {main_path}")

    entries: list[dict[str, Any]] = [
        _make_file_entry(main_path, "main.json", "core_data"),
    ]
    related_items: list[Any] = []
    for rel_path_obj in sorted(seed_dir.glob("related_*.json")):
        _assert_safe_member(seed_dir, seed_root, rel_path_obj)
        if not rel_path_obj.is_file():
            continue
        rel_data, rel_hits = _read_json_safe(rel_path_obj)
        canary_hits += rel_hits
        related_items.append(rel_data)
        entries.append(_make_file_entry(rel_path_obj, rel_path_obj.name, "text_or_image"))

    decided_files, total_bytes, skipped_reason = _apply_budget_convergence(
        entries, max_bytes=max_bytes, max_files=max_files
    )

    source = str(main_data.get("source") or "").strip()
    qid = main_data.get("question_id")
    seed_id = str(
        main_data.get("seed_id")
        or (f"{source}_{qid}" if source and qid is not None else (str(qid) if qid is not None else seed_dir.name))
    )
    tags = main_data.get("tags")
    if isinstance(tags, str):
        tags_list = [t.strip() for t in tags.split(",") if t.strip()]
    elif isinstance(tags, list):
        tags_list = [str(t) for t in tags]
    else:
        tags_list = []

    url = str(main_data.get("url") or main_data.get("link") or "")
    title = str(main_data.get("title") or "")
    license_str = str(main_data.get("license") or "CC BY-SA 4.0")

    attribution = {
        "license": license_str,
        "url": url,
        "source": source,
        "tags": tags_list,
        "title": title,
    }
    metadata = {
        "seed_id": seed_id,
        "source": source,
        "question_id": qid,
        "title": title,
        "url": url,
        "tags": tags_list,
        "license": license_str,
        "main": main_data,
        "related": related_items,
    }

    return LoadedSeed(
        seed_id=seed_id,
        pillar="se",
        seed_dir=seed_dir,
        files=decided_files,
        total_bytes=total_bytes,
        attribution=attribution,
        skipped_reason=skipped_reason,
        canary_hits=canary_hits,
        metadata=metadata,
    )


def load_paper_seed(
    seed_dir: Path,
    *,
    max_bytes: int = DEFAULT_MAX_SEED_BYTES,
    max_files: int = DEFAULT_MAX_SEED_FILES,
) -> LoadedSeed:
    """Load a scientific paper seed (`metadata.json`, `markdown.md`, `asset_manifest.json`, `data/`, `code/`)."""
    seed_dir = Path(seed_dir)
    seed_root = _validate_seed_root(seed_dir)

    meta_path = seed_dir / "metadata.json"
    md_path = seed_dir / "markdown.md"
    if not (meta_path.exists() or meta_path.is_symlink() or md_path.exists() or md_path.is_symlink()):
        raise FileNotFoundError(f"Missing metadata.json and markdown.md in paper seed: {seed_dir}")

    discovered: list[tuple[str, Path]] = []
    for item in sorted(seed_dir.rglob("*")):
        _assert_safe_member(seed_dir, seed_root, item)
        if item.is_dir():
            continue
        if not item.is_file():
            continue
        rel = item.relative_to(seed_dir).as_posix()
        if _is_unsafe_rel_path(rel):
            raise ValueError(f"Path traversal rejected in paper seed: {rel}")
        discovered.append((rel, item))

    canary_hits = 0
    meta_data: dict[str, Any] = {}
    if meta_path.is_file():
        loaded_meta, hits = _read_json_safe(meta_path)
        canary_hits += hits
        if isinstance(loaded_meta, dict):
            meta_data = loaded_meta

    asset_manifest: dict[str, Any] | None = None
    manifest_path = seed_dir / "asset_manifest.json"
    if manifest_path.is_file():
        loaded_am, hits = _read_json_safe(manifest_path)
        canary_hits += hits
        if isinstance(loaded_am, dict):
            asset_manifest = loaded_am
            for am_entry in asset_manifest.get("files") or ():
                if isinstance(am_entry, dict) and "rel_path" in am_entry:
                    am_rel = str(am_entry["rel_path"])
                    if _is_unsafe_rel_path(am_rel):
                        raise ValueError(f"Path traversal in asset_manifest.json: {am_rel}")
                    _assert_safe_member(seed_dir, seed_root, seed_dir / am_rel)

    for rel, item in discovered:
        if rel in {"metadata.json", "asset_manifest.json"}:
            continue
        if item.suffix.lower() in _CANARY_SCAN_SUFFIXES and item.stat().st_size <= _MAX_CANARY_SCAN_BYTES:
            _, hits = _scan_and_strip_text(item.read_text(encoding="utf-8", errors="replace"))
            canary_hits += hits

    selection = meta_data.get("selection") if isinstance(meta_data.get("selection"), dict) else {}
    doi = str(meta_data.get("doi") or selection.get("doi") or "")
    title = str(meta_data.get("title") or selection.get("title") or "")
    venue = str(meta_data.get("venue") or selection.get("venue") or "")
    url = str(meta_data.get("url") or (f"https://doi.org/{doi}" if doi else ""))
    seed_id = str(
        selection.get("paper_id")
        or meta_data.get("paper_id")
        or (f"doi_{doi.replace('/', '_')}" if doi else seed_dir.name)
    )

    attribution = {
        "doi": doi,
        "title": title,
        "venue": venue,
        "url": url,
        "year": selection.get("year") or meta_data.get("year"),
        "source": "paper_seeds",
    }
    metadata: dict[str, Any] = {
        "seed_id": seed_id,
        "doi": doi,
        "title": title,
        "venue": venue,
        "metadata": meta_data,
    }
    if asset_manifest is not None:
        metadata["asset_manifest"] = asset_manifest

    entries: list[dict[str, Any]] = []
    zip_bomb_reason = ""
    for rel, item in discovered:
        cat = _categorize_paper_file(rel, item)
        if item.suffix.lower() == ".zip" and not zip_bomb_reason:
            zip_bomb_reason = _inspect_zip_safety(item, rel, max_bytes=max_bytes, max_files=max_files)
        entries.append(_make_file_entry(item, rel, cat))

    if zip_bomb_reason:
        dropped = tuple({**e, "included": False} for e in entries)
        return LoadedSeed(
            seed_id=seed_id,
            pillar="paper",
            seed_dir=seed_dir,
            files=dropped,
            total_bytes=0,
            attribution=attribution,
            skipped_reason=zip_bomb_reason,
            canary_hits=canary_hits,
            metadata=metadata,
        )

    decided_files, total_bytes, skipped_reason = _apply_budget_convergence(
        entries, max_bytes=max_bytes, max_files=max_files
    )

    return LoadedSeed(
        seed_id=seed_id,
        pillar="paper",
        seed_dir=seed_dir,
        files=decided_files,
        total_bytes=total_bytes,
        attribution=attribution,
        skipped_reason=skipped_reason,
        canary_hits=canary_hits,
        metadata=metadata,
    )


def _safe_bundle_slug(seed_id: str) -> str:
    cleaned = "".join(c if c.isalnum() or c in "._-" else "_" for c in str(seed_id))
    return cleaned[:64] or "member"


def _resolve_seed_dir_with_nfs_fallback(
    raw_dir: str,
    *,
    nfs_rel_path: str = "",
    nfs_mount_root: str | Path | None = None,
) -> str:
    """Resolve `raw_dir`, falling back to `<nfs_mount_root>/<nfs_rel_path>` inside remote E2B Control Sandboxes."""
    if raw_dir and Path(raw_dir).is_dir():
        return str(Path(raw_dir).resolve())
    eff_root = str(nfs_mount_root or os.environ.get("TG2E_HANDOFF_NFS_ROOT", "")).strip()
    if eff_root and nfs_rel_path:
        candidate = Path(eff_root) / nfs_rel_path
        if candidate.is_dir() and not candidate.is_symlink():
            return str(candidate.resolve())
    return raw_dir


def attach_bundle_to_seed(
    seed: LoadedSeed,
    bundle_spec: dict[str, Any],
    *,
    max_bytes: int = DEFAULT_MAX_SEED_BYTES,
    max_files: int = DEFAULT_MAX_SEED_FILES,
) -> LoadedSeed:
    """Attach Level-1 Macro-Graph coupled member seeds and bundle_graph metadata to a focal LoadedSeed."""
    raw_members = bundle_spec.get("member_seeds")
    raw_edges = list(bundle_spec.get("macro_edges") or ())
    focal_resolved = seed.seed_dir.resolve()
    eff_focal_id = str(bundle_spec.get("seed_id") or seed.seed_id)
    focal_nfs_rel = str(
        bundle_spec.get("nfs_rel_path")
        or (
            raw_members[0].get("nfs_rel_path")
            if isinstance(raw_members, list) and raw_members and isinstance(raw_members[0], dict)
            else ""
        )
        or canonical_seed_nfs_rel_path(seed.pillar, eff_focal_id)
    )
    bundle_id = str(bundle_spec.get("bundle_id") or f"bnd_{_safe_bundle_slug(eff_focal_id)}")
    domain_group = str(bundle_spec.get("domain_group") or f"{seed.pillar}:default")

    coupled: list[LoadedSeed] = []
    member_entries: list[dict[str, Any]] = [
        {
            "member_index": 0,
            "seed_id": eff_focal_id,
            "role": "focal",
            "source": str(seed.attribution.get("source") or ""),
            "title": str(seed.attribution.get("title") or ""),
            "staged_path": ".",
            "shared_stacks": list((raw_members[0].get("shared_stacks") if isinstance(raw_members, list) and raw_members and isinstance(raw_members[0], dict) else ()) or ()),
            "shared_carriers": list((raw_members[0].get("shared_carriers") if isinstance(raw_members, list) and raw_members and isinstance(raw_members[0], dict) else ()) or ()),
            "shared_operators": list((raw_members[0].get("shared_operators") if isinstance(raw_members, list) and raw_members and isinstance(raw_members[0], dict) else ()) or ()),
            "affinity_to_bundle": 1.0,
        }
    ]
    coupled_attributions: list[dict[str, Any]] = [
        {"seed_id": eff_focal_id, "role": "focal", **seed.attribution}
    ]
    extra_canary = 0
    used_bytes = seed.total_bytes

    if isinstance(raw_members, (list, tuple)):
        for m_item in raw_members:
            if not isinstance(m_item, dict):
                continue
            m_id_hint = str(m_item.get("seed_id") or "").strip()
            m_nfs_hint = str(
                m_item.get("nfs_rel_path")
                or (canonical_seed_nfs_rel_path(seed.pillar, m_id_hint) if m_id_hint else "")
            )
            m_dir_str = _resolve_seed_dir_with_nfs_fallback(
                str(m_item.get("seed_dir") or "").strip(),
                nfs_rel_path=m_nfs_hint,
            )
            if not m_dir_str:
                continue
            m_dir = Path(m_dir_str)
            if not m_dir.is_dir() or m_dir.is_symlink():
                continue
            if m_dir.resolve() == focal_resolved:
                continue
            rem_bytes = max(0, max_bytes - used_bytes)
            if rem_bytes <= 0:
                break
            try:
                loaded_m = load_seed(m_dir, pillar=seed.pillar, max_bytes=rem_bytes, max_files=max_files)
            except Exception:
                continue
            if loaded_m.skipped_reason:
                continue
            m_id = str(m_item.get("seed_id") or loaded_m.seed_id)
            m_nfs_rel = str(m_item.get("nfs_rel_path") or canonical_seed_nfs_rel_path(seed.pillar, m_id))
            loaded_m = LoadedSeed(
                seed_id=m_id,
                pillar=loaded_m.pillar,
                seed_dir=loaded_m.seed_dir,
                files=loaded_m.files,
                total_bytes=loaded_m.total_bytes,
                attribution=loaded_m.attribution,
                skipped_reason=loaded_m.skipped_reason,
                canary_hits=loaded_m.canary_hits,
                metadata=loaded_m.metadata,
                nfs_rel_path=m_nfs_rel,
            )
            coupled.append(loaded_m)
            used_bytes += loaded_m.total_bytes
            extra_canary += loaded_m.canary_hits
            idx = len(coupled)
            slug = _safe_bundle_slug(m_id)
            staged_path = (
                f"coupled_post_{idx}_{slug}.json"
                if seed.pillar == "se"
                else f"coupled_papers/{slug}"
            )
            member_entries.append({
                "member_index": idx,
                "seed_id": m_id,
                "role": "coupled_neighbor",
                "source": str(m_item.get("source") or loaded_m.attribution.get("source") or ""),
                "title": str(m_item.get("title") or loaded_m.attribution.get("title") or ""),
                "staged_path": staged_path,
                "shared_stacks": list(m_item.get("shared_stacks") or ()),
                "shared_carriers": list(m_item.get("shared_carriers") or ()),
                "shared_operators": list(m_item.get("shared_operators") or ()),
                "affinity_to_bundle": float(m_item.get("affinity_to_bundle") or 0.0),
            })
            coupled_attributions.append(
                {"seed_id": m_id, "role": "coupled_neighbor", **loaded_m.attribution}
            )

    merged_attr = dict(seed.attribution)
    if len(coupled_attributions) > 1:
        merged_attr["coupled_sources"] = coupled_attributions

    bundle_graph_payload = {
        "schema_version": "1.0",
        "bundle_id": bundle_id,
        "focal_seed_id": eff_focal_id,
        "pillar": seed.pillar,
        "domain_group": domain_group,
        "bundle_size": 1 + len(coupled),
        "members": member_entries,
        "macro_edges": raw_edges,
    }
    cleaned_bg, bg_hits = _strip_canary_obj(bundle_graph_payload)

    return LoadedSeed(
        seed_id=seed.seed_id,
        pillar=seed.pillar,
        seed_dir=seed.seed_dir,
        files=seed.files,
        total_bytes=used_bytes,
        attribution=merged_attr,
        skipped_reason=seed.skipped_reason,
        canary_hits=seed.canary_hits + extra_canary + bg_hits,
        metadata=seed.metadata,
        coupled_members=tuple(coupled),
        bundle_graph=cleaned_bg,
        nfs_rel_path=focal_nfs_rel,
    )


def load_seed(
    seed_dir: Path,
    pillar: str | None = None,
    *,
    max_bytes: int = DEFAULT_MAX_SEED_BYTES,
    max_files: int = DEFAULT_MAX_SEED_FILES,
) -> LoadedSeed:
    """Auto-detect or explicitly load an SE or Paper seed (plus optional bundle_manifest.json)."""
    seed_dir = Path(seed_dir)
    loaded: LoadedSeed | None = None
    if pillar is not None:
        norm = pillar.strip().lower()
        if norm == "se":
            loaded = load_se_seed(seed_dir, max_bytes=max_bytes, max_files=max_files)
        elif norm == "paper":
            loaded = load_paper_seed(seed_dir, max_bytes=max_bytes, max_files=max_files)
        else:
            raise ValueError(f"Unsupported pillar {pillar!r}; expected 'se' or 'paper'.")
    else:
        _validate_seed_root(seed_dir)
        main_path = seed_dir / "main.json"
        if main_path.exists() or main_path.is_symlink():
            loaded = load_se_seed(seed_dir, max_bytes=max_bytes, max_files=max_files)
        else:
            meta_path = seed_dir / "metadata.json"
            md_path = seed_dir / "markdown.md"
            if meta_path.exists() or meta_path.is_symlink() or md_path.exists() or md_path.is_symlink():
                loaded = load_paper_seed(seed_dir, max_bytes=max_bytes, max_files=max_files)

    if loaded is None:
        raise ValueError(f"Cannot auto-detect pillar (se/paper) for seed_dir: {seed_dir}")

    bundle_manifest = seed_dir / "bundle_manifest.json"
    if not loaded.skipped_reason and bundle_manifest.is_file() and not bundle_manifest.is_symlink():
        b_data, _ = _read_json_safe(bundle_manifest)
        if isinstance(b_data, dict) and ("member_seeds" in b_data or "macro_edges" in b_data):
            loaded = attach_bundle_to_seed(loaded, b_data, max_bytes=max_bytes, max_files=max_files)
    return loaded


def load_manifest(
    manifest_path: Path,
    *,
    nfs_mount_root: str | Path | None = None,
) -> list[dict[str, Any]]:
    """Read a JSONL seed manifest and return normalized entry dicts (resolving NFS paths when needed)."""
    manifest_path = Path(manifest_path)
    entries: list[dict[str, Any]] = []
    with manifest_path.open("r", encoding="utf-8") as f:
        for line_no, raw_line in enumerate(f, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            raw = json.loads(stripped)
            if not isinstance(raw, dict):
                raise ValueError(f"Manifest line {line_no} is not a JSON object")

            source = str(raw.get("source") or "").strip()
            seed_id = str(
                raw.get("seed_id") or raw.get("task_id") or raw.get("paper_id") or raw.get("id") or ""
            ).strip()
            raw_dir = str(raw.get("seed_dir") or raw.get("seed_folder") or raw.get("path") or "").strip()
            if raw_dir and not Path(raw_dir).is_absolute():
                raw_dir = str((manifest_path.parent / raw_dir).resolve())

            raw_pillar = str(raw.get("pillar") or "").strip().lower()
            if raw_pillar in {"se", "paper"}:
                pillar = raw_pillar
            elif (
                source == "paper_seeds"
                or "paper" in source.lower()
                or seed_id.startswith("doi_")
                or raw.get("category") == "Scientific Computing"
                or "/paper_seeds/" in raw_dir
            ):
                pillar = "paper"
            else:
                pillar = "se"

            nfs_rel = str(raw.get("nfs_rel_path") or (canonical_seed_nfs_rel_path(pillar, seed_id) if seed_id else ""))
            resolved_dir = _resolve_seed_dir_with_nfs_fallback(
                raw_dir, nfs_rel_path=nfs_rel, nfs_mount_root=nfs_mount_root
            )

            entry_obj: dict[str, Any] = {
                "seed_id": seed_id,
                "pillar": pillar,
                "seed_dir": resolved_dir,
                "nfs_rel_path": nfs_rel,
                "source": source,
                "title": str(raw.get("title") or "").strip(),
                "raw": dict(raw),
            }
            for opt_key in (
                "bundle_id",
                "domain_group",
                "bundle_size",
                "wave",
                "wave_order",
                "member_seeds",
                "macro_edges",
            ):
                if opt_key in raw:
                    entry_obj[opt_key] = raw[opt_key]
            if isinstance(entry_obj.get("member_seeds"), list):
                resolved_members = []
                for m in entry_obj["member_seeds"]:
                    if not isinstance(m, dict):
                        continue
                    mc = dict(m)
                    mpil = str(mc.get("pillar") or pillar)
                    msid = str(mc.get("seed_id") or "")
                    mnrel = str(mc.get("nfs_rel_path") or (canonical_seed_nfs_rel_path(mpil, msid) if msid else ""))
                    mc["nfs_rel_path"] = mnrel
                    mc["seed_dir"] = _resolve_seed_dir_with_nfs_fallback(
                        str(mc.get("seed_dir") or ""),
                        nfs_rel_path=mnrel,
                        nfs_mount_root=nfs_mount_root,
                    )
                    resolved_members.append(mc)
                entry_obj["member_seeds"] = resolved_members
            entries.append(entry_obj)
    return entries


def materialize_provenance_shadow_tree(
    seed: LoadedSeed,
    shadow_dir: Path,
    *,
    include_bundle: bool = True,
) -> Path:
    """Create a 0-byte file tree mirroring `inbox/seed/` for zero-copy host provenance checks."""
    shadow_dir = Path(shadow_dir)
    if shadow_dir.exists():
        shutil.rmtree(shadow_dir)
    shadow_dir.mkdir(parents=True, exist_ok=True)
    shadow_root = shadow_dir.resolve()

    def _touch(rel_p: str) -> None:
        if not rel_p or _is_unsafe_rel_path(rel_p):
            return
        target = shadow_dir / rel_p
        target.parent.mkdir(parents=True, exist_ok=True)
        if (target.parent.resolve() / target.name).is_relative_to(shadow_root):
            target.write_bytes(b"")

    for entry in seed.files:
        if entry.get("included", False):
            _touch(str(entry.get("rel_path") or ""))

    if include_bundle:
        for idx, neighbor in enumerate(seed.coupled_members, start=1):
            slug = _safe_bundle_slug(neighbor.seed_id)
            if seed.pillar == "se":
                _touch(f"coupled_post_{idx}_{slug}.json")
                for n_entry in neighbor.files:
                    n_rel = str(n_entry.get("rel_path") or "")
                    if n_entry.get("included", False) and n_rel.startswith("related_"):
                        _touch(f"coupled_members/{slug}/{n_rel}")
            else:
                for n_entry in neighbor.files:
                    if n_entry.get("included", False):
                        _touch(f"coupled_papers/{slug}/{n_entry.get('rel_path', '')}")
        if seed.bundle_graph is not None:
            _touch("bundle_graph.json")
    return shadow_dir


def stage_seed_for_agent(
    seed: LoadedSeed,
    dst_dir: Path,
    *,
    include_bundle: bool = True,
    nfs_seed_staging: bool = False,
    nfs_plan_path: Path | None = None,
) -> Path:
    """Safely stage included seed files (or emit a transient E2B NFS pull plan) for a worker stage."""
    dst_dir = Path(dst_dir)
    if dst_dir.is_symlink():
        raise ValueError(f"Symlink destination directory rejected: {dst_dir}")
    dst_dir.mkdir(parents=True, exist_ok=True)
    dst_root = dst_dir.resolve()

    if nfs_seed_staging:
        focal_rel = seed.nfs_rel_path or canonical_seed_nfs_rel_path(seed.pillar, seed.seed_id)
        plan_items: list[dict[str, Any]] = [
            NFSSeedMountItem(nfs_rel_path=focal_rel, target_rel=".", mode="dir").to_dict()
        ]
        if include_bundle:
            for idx, neighbor in enumerate(seed.coupled_members, start=1):
                slug = _safe_bundle_slug(neighbor.seed_id)
                n_rel = neighbor.nfs_rel_path or canonical_seed_nfs_rel_path(neighbor.pillar, neighbor.seed_id)
                if seed.pillar == "se":
                    plan_items.append(
                        NFSSeedMountItem(
                            nfs_rel_path=n_rel,
                            target_rel=f"coupled_post_{idx}_{slug}.json",
                            mode="se_coupled_post",
                            coupled_member_slug=slug,
                        ).to_dict()
                    )
                else:
                    plan_items.append(
                        NFSSeedMountItem(
                            nfs_rel_path=n_rel,
                            target_rel=f"coupled_papers/{slug}",
                            mode="dir",
                            coupled_member_slug=slug,
                        ).to_dict()
                    )
            if seed.bundle_graph is not None:
                bg_path = dst_dir / "bundle_graph.json"
                if bg_path.resolve().is_relative_to(dst_root):
                    cleaned_bg, _ = _strip_canary_obj(seed.bundle_graph)
                    bg_path.write_text(
                        json.dumps(cleaned_bg, ensure_ascii=False, indent=2) + "\n",
                        encoding="utf-8",
                    )

        eff_plan_path = Path(nfs_plan_path) if nfs_plan_path is not None else (dst_dir.parent.parent / SEED_PLAN_FILENAME)
        eff_plan_path.parent.mkdir(parents=True, exist_ok=True)
        eff_plan_path.write_text(
            json.dumps(
                {
                    "schema_version": "1.0",
                    "seed_id": seed.seed_id,
                    "pillar": seed.pillar,
                    "items": plan_items,
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        return dst_dir

    if seed.seed_dir.is_symlink() or not seed.seed_dir.is_dir():
        return dst_dir
    seed_root = seed.seed_dir.resolve()

    for entry in seed.files:
        if not entry.get("included", False):
            continue
        rel = str(entry.get("rel_path") or "")
        if _is_unsafe_rel_path(rel):
            continue
        src_file = seed.seed_dir / rel
        try:
            _assert_safe_member(seed.seed_dir, seed_root, src_file)
        except ValueError:
            continue
        if not src_file.is_file():
            continue

        dst_file = dst_dir / rel
        dst_resolved = dst_file.resolve()
        if not dst_resolved.is_relative_to(dst_root):
            continue
        dst_file.parent.mkdir(parents=True, exist_ok=True)

        if src_file.suffix.lower() in _STAGE_STRIP_SUFFIXES:
            text = src_file.read_text(encoding="utf-8", errors="replace")
            cleaned, hits = _scan_and_strip_text(text)
            if hits > 0:
                dst_file.write_text(cleaned, encoding="utf-8")
                continue
        shutil.copy2(src_file, dst_file)

    if include_bundle:
        for idx, neighbor in enumerate(seed.coupled_members, start=1):
            slug = _safe_bundle_slug(neighbor.seed_id)
            if seed.pillar == "se":
                if neighbor.seed_dir.is_symlink() or not neighbor.seed_dir.is_dir():
                    continue
                n_root = neighbor.seed_dir.resolve()
                n_main = neighbor.seed_dir / "main.json"
                try:
                    _assert_safe_member(neighbor.seed_dir, n_root, n_main)
                except ValueError:
                    continue
                if n_main.is_file():
                    dst_post = dst_dir / f"coupled_post_{idx}_{slug}.json"
                    if dst_post.resolve().is_relative_to(dst_root):
                        txt, _ = _scan_and_strip_text(n_main.read_text(encoding="utf-8", errors="replace"))
                        dst_post.write_text(txt, encoding="utf-8")
                for n_entry in neighbor.files:
                    if not n_entry.get("included", False):
                        continue
                    n_rel = str(n_entry.get("rel_path") or "")
                    if not n_rel.startswith("related_") or _is_unsafe_rel_path(n_rel):
                        continue
                    n_rf = neighbor.seed_dir / n_rel
                    try:
                        _assert_safe_member(neighbor.seed_dir, n_root, n_rf)
                    except ValueError:
                        continue
                    if n_rf.is_file():
                        dst_rf = dst_dir / "coupled_members" / slug / n_rel
                        if dst_rf.resolve().is_relative_to(dst_root):
                            dst_rf.parent.mkdir(parents=True, exist_ok=True)
                            txt, _ = _scan_and_strip_text(n_rf.read_text(encoding="utf-8", errors="replace"))
                            dst_rf.write_text(txt, encoding="utf-8")
            else:
                sub_dst = dst_dir / "coupled_papers" / slug
                if sub_dst.resolve().is_relative_to(dst_root):
                    stage_seed_for_agent(neighbor, sub_dst, include_bundle=False)

        if seed.bundle_graph is not None:
            bg_path = dst_dir / "bundle_graph.json"
            if bg_path.resolve().is_relative_to(dst_root):
                cleaned_bg, _ = _strip_canary_obj(seed.bundle_graph)
                bg_path.write_text(
                    json.dumps(cleaned_bg, ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8",
                )

    return dst_dir
