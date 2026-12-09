"""Bounded, non-executing transfer and release checks for untrusted agent output."""

import hashlib
import io
import mmap
import json
import os
import re
import shutil
import stat
import tarfile
import tomllib
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from tempfile import TemporaryFile

MAX_BYTES = 512 * 1024 * 1024
MAX_FILES = 4096
# Approved paper trees have a separate entry limit and stay on NFS in managed runs.
PAPER_MAX_BYTES = 512 * 1024 * 1024
PAPER_MAX_FILES = 8192
MAX_JSON = 512 * 1024


class ArtifactError(ValueError):
    pass


def relative(name):
    if (
        not isinstance(name, str)
        or not name
        or "\\" in name
        or any(ord(c) < 32 for c in name)
        or any(part in {"", ".", ".."} for part in name.split("/"))
        or len(name) > 512
    ):
        raise ArtifactError("Invalid relative artifact path")
    return PurePosixPath(name)


def required_file(path):
    if path.is_symlink() or not path.is_file():
        raise ArtifactError(f"Missing regular file: {path.name}")
    return path


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def read_json(path):
    def unique(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise ArtifactError("Duplicate JSON key")
            obj[key] = value
        return obj

    def invalid_number(_):
        raise ArtifactError("Non-finite JSON value")

    try:
        if required_file(path).stat().st_size > MAX_JSON:
            raise ArtifactError("JSON exceeds size limit")
        value = json.loads(
            path.read_text(encoding="utf-8"), object_pairs_hook=unique,
            parse_constant=invalid_number,
        )
    except ArtifactError:
        raise
    except (ValueError, RecursionError) as exc:
        raise ArtifactError(f"Invalid JSON record: {path.name}") from exc
    if not isinstance(value, dict):
        raise ArtifactError(f"Expected JSON object: {path.name}")
    return value


def _tree_entries(root, paper=None, remote_paper=None):
    if root.is_symlink() or not root.is_dir():
        raise ArtifactError(f"Expected regular directory: {root.name}")
    link = root / "inbox/paper"
    if paper is not None and (
        not paper.is_absolute() or paper.resolve() != paper or not paper.is_dir()
        or not link.is_symlink() or link.resolve() != paper
    ):
        raise ArtifactError("Request paper link does not match the approved paper directory")
    remote_copy = False
    if remote_paper is not None:
        if (
            not remote_paper.is_absolute() or remote_paper.resolve() != remote_paper
            or not remote_paper.is_dir()
        ):
            raise ArtifactError("Request paper link does not match the remote paper reference")
        if link.is_symlink():
            if link.resolve() != remote_paper:
                raise ArtifactError("Request paper link does not match the remote paper reference")
        else:
            # A standalone run copies only the small reference manifest into
            # inbox/paper; compare it with the approved source and omit it too.
            marker = link / ".x5-paper.json"
            source = remote_paper / ".x5-paper.json"
            if (
                link.is_symlink() or not link.is_dir() or marker.is_symlink()
                or not marker.is_file() or not source.is_file()
                or marker.read_bytes() != source.read_bytes()
            ):
                raise ArtifactError("Request paper link does not match the remote paper reference")
            remote_copy = True
    for path in sorted(root.rglob("*")):
        name = path.relative_to(root).as_posix()
        if remote_paper is not None and (
            path == link or (remote_copy and link in path.parents)
        ):
            # The approved paper stays on NFS and is mounted inside the stage
            # sandbox; it must never be copied into the controller archive.
            continue
        if paper is not None and path == link:
            yield paper, name
            for item in sorted(paper.rglob("*")):
                yield item, f"{name}/{item.relative_to(paper).as_posix()}"
        else:
            yield path, name


def _regular_entries(root, paper=None, remote_paper=None, *,
                     max_bytes=None, max_files=None):
    max_bytes = MAX_BYTES if max_bytes is None else max_bytes
    max_files = MAX_FILES if max_files is None else max_files
    total = 0
    for n, (path, name) in enumerate(_tree_entries(root, paper, remote_paper), start=1):
        mode = path.lstat().st_mode
        relative(name)
        if n > max_files:
            raise ArtifactError("Too many artifact entries")
        if stat.S_ISDIR(mode):
            continue
        if not stat.S_ISREG(mode):
            raise ArtifactError("Only regular files and directories are allowed")
        total += path.stat().st_size
        if total > max_bytes:
            raise ArtifactError("Artifact tree exceeds size limit")
        yield path, name


def tree_files(root, *, max_bytes=None, max_files=None):
    """Validate and enumerate a tree without dereferencing symlinks."""
    for path, _ in _regular_entries(root, max_bytes=max_bytes, max_files=max_files):
        yield path


def _pack_to(root, data, *, paper, remote_paper):
    """Pack plain files; only an explicitly authorized paper link may be moved.

    ``paper`` expands a local, approved paper tree into the archive.  With
    ``remote_paper`` the same link is validated but left out: the sandbox mounts
    that reference directly from NFS instead of receiving a controller copy.
    """
    if paper is not None and remote_paper is not None:
        raise ArtifactError("A request cannot carry both a local and a remote paper")
    with tarfile.open(fileobj=data, mode="w", dereference=True) as tar:
        for path, name in _regular_entries(root, paper, remote_paper):
            info = tar.gettarinfo(str(path), arcname=name)
            # The request contains file bytes, never host hardlinks or symlinks.
            if not info.isreg():
                raise ArtifactError("Transfer contains a non-regular file")
            with path.open("rb") as stream:
                tar.addfile(info, stream)
    if data.tell() > MAX_BYTES:
        raise ArtifactError("Transfer exceeds size limit")


def pack(root, *, paper=None, remote_paper=None):
    with io.BytesIO() as data:
        _pack_to(root, data, paper=paper, remote_paper=remote_paper)
        return data.getvalue()


@contextmanager
def packed_archive(root, *, paper=None, remote_paper=None):
    """A file-backed request buffer, released by the caller after upload."""
    with TemporaryFile(dir=root.parent) as stream:
        _pack_to(root, stream, paper=paper, remote_paper=remote_paper)
        stream.flush()
        with mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as mapped:
            with memoryview(mapped) as payload:
                yield payload


def unpack(data, root, *, limit=MAX_BYTES, expanded_limit=MAX_BYTES):
    if len(data) > limit:
        raise ArtifactError("Transfer exceeds size limit")
    with io.BytesIO(data) as stream:
        unpack_archive(stream, root, limit=limit, expanded_limit=expanded_limit)


def unpack_archive(stream, root, *, limit=MAX_BYTES, expanded_limit=MAX_BYTES):
    """Copy only plain files; never call extract()/extractall() on sandbox data."""
    if stream.seek(0, os.SEEK_END) > limit:
        raise ArtifactError("Transfer exceeds size limit")
    stream.seek(0)
    root.mkdir(mode=0o700)
    seen = set()
    total = 0
    try:
        with tarfile.open(fileobj=stream, mode="r:*") as tar:
            for member in tar:
                name = member.name.removeprefix("./")
                if member.isdir() and name in {"", "."}:
                    continue
                rel = relative(name)
                if rel in seen or len(seen) >= MAX_FILES:
                    raise ArtifactError("Duplicate or excessive archive entries")
                seen.add(rel)
                dest = root / rel
                if member.isdir():
                    dest.mkdir(exist_ok=True, parents=True)
                    continue
                if member.type not in {tarfile.REGTYPE, tarfile.AREGTYPE} or member.issparse():
                    raise ArtifactError("Archive contains a non-regular artifact")
                total += member.size
                if member.size < 0 or total > expanded_limit:
                    raise ArtifactError("Archive exceeds unpacked size limit")
                dest.parent.mkdir(exist_ok=True, parents=True)
                with tar.extractfile(member) as src, dest.open("xb") as dst:
                    shutil.copyfileobj(src, dst)
                dest.chmod(0o755 if member.mode & 0o111 else 0o644)
    except (tarfile.TarError, OSError) as exc:
        raise ArtifactError("Invalid stage archive") from exc


CORE_FILES = {"task.toml", "instruction.md"}
REQUIRED_RELEASE = CORE_FILES | {"environment/Dockerfile", "tests/test.sh"}
RESIDUE = re.compile(
    r"(^|[-_.])(?:draft|scratch|trajectory|transcript|logs?|cache|"
    r"credentials?|secrets?|api[-_]?keys?|qualification|task-spec|scoring-plan|"
    r"hack-audit|verification|outbox|inbox)(?=$|[-_.])",
    re.IGNORECASE,
)
DATA_RESIDUE = re.compile(
    r"(^|[-_.])(?:draft|scratch|trajectory|transcript|cache|"
    r"credentials?|secrets?|api[-_]?keys?|qualification|task-spec|scoring-plan|"
    r"hack-audit|verification|outbox|inbox)(?=$|[-_.])",
    re.IGNORECASE,
)
SESSION_RESIDUE = re.compile(r"^sessions?(?:\.[^/]+)?$", re.IGNORECASE)
SOLVER_RESIDUE = re.compile(
    r"(^|[-_.])(?:solution|oracle)(?=$|[-_.])",
    re.IGNORECASE,
)
DEV_SUFFIXES = {".log", ".pid", ".pyc", ".pyo", ".pem", ".key", ".swp", ".bak"}


def residue_reason(rel):
    """Return a concise explanation if ``rel`` looks like dev/runtime residue."""
    if rel.suffix.lower() in DEV_SUFFIXES:
        return f"disallowed suffix {rel.suffix.lower()!r}"
    in_env_data = len(rel.parts) >= 3 and rel.parts[0] == "environment" and rel.parts[1] == "data"
    pattern = DATA_RESIDUE if in_env_data else RESIDUE
    for part in rel.parts:
        if part.startswith("."):
            return f"hidden path component {part!r}"
        match = pattern.search(part)
        if match:
            token = match.group(0).strip("-_.")
            return f"disallowed residue token {token!r} in {part!r}"
        if SESSION_RESIDUE.fullmatch(part):
            return f"disallowed session residue {part!r}"
        if rel.parts[0] != "tests":
            solver_match = SOLVER_RESIDUE.search(part)
            if solver_match:
                token = solver_match.group(0).strip("-_.")
                return f"disallowed solver-side token {token!r} in {part!r}"
    return None


_residue_reason = residue_reason
ATIF_SCHEMA = re.compile(rb'"schema_version"[ \t\r\n]*:[ \t\r\n]*"ATIF-v[0-9]+(?:\.[0-9]+)*"')
NATIVE_TRACE_FIELDS = (
    re.compile(rb'"sessionId"[ \t]*:[ \t]*"[^"\r\n]'),
    re.compile(rb'"(?:uuid|parentUuid)"[ \t]*:'),
    re.compile(rb'"type"[ \t]*:[ \t]*"(?:user|assistant|tool_use|tool_result|progress|summary|system)"'),
    re.compile(rb'"(?:message|timestamp|version)"[ \t]*:'),
)


def check_credentials(paths):
    markers = [b"-----BEGIN PRIVATE KEY-----", b"-----BEGIN RSA PRIVATE KEY-----",
               b"-----BEGIN OPENSSH PRIVATE KEY-----", b"-----BEGIN EC PRIVATE KEY-----"]
    for key in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "E2B_API_KEY"):
        value = os.environ.get(key, "").encode()
        if len(value) >= 8:
            markers.append(value)
    overlap = max(map(len, markers)) - 1
    for path in paths:
        with path.open("rb") as stream:
            tail = b""
            while chunk := stream.read(1024 * 1024):
                window = tail + chunk
                if any(marker in window for marker in markers):
                    raise ArtifactError("Candidate appears to contain runtime credentials or a private key")
                tail = window[-overlap:]


def check_transcripts(paths):
    """Catch accidental copies of native Claude JSONL and Harbor ATIF before audit.

    Check contents, not extensions; normal JSONL is allowed. This is a literal
    format check, not detection of arbitrary excerpts or re-encoded data.
    """
    for path in paths:
        matches = set()
        with path.open("rb") as stream:
            tail = b""
            while chunk := stream.read(1024 * 1024):
                window = tail + chunk
                if ATIF_SCHEMA.search(window):
                    raise ArtifactError("Candidate contains an agent execution transcript; remove it from the release")
                matches.update(index for index, pattern in enumerate(NATIVE_TRACE_FIELDS)
                               if index not in matches and pattern.search(window))
                if len(matches) == len(NATIVE_TRACE_FIELDS):
                    raise ArtifactError("Candidate contains an agent execution transcript; remove it from the release")
                tail = window[-512:]


MANIFEST = "release-files.json"
MAX_MANIFEST_ERRORS = 8


def manifest_entry(index, value):
    """Validate one files[] entry and report only its array position."""
    if not isinstance(value, str):
        kind = (
            "null" if value is None
            else "object" if isinstance(value, dict)
            else "array" if isinstance(value, list)
            else type(value).__name__
        )
        return None, f"{MANIFEST}.files[{index}] must be a relative path string, not {kind}"
    try:
        return relative(value), None
    except ArtifactError:
        return None, (
            f"{MANIFEST}.files[{index}] must be a relative path string without "
            "empty, '.', '..', backslash or control-character parts"
        )


def manifest_files(files, available):
    """Return selected names and index-scoped schema diagnostics.

    ``files[]`` is strictly an array of relative path strings. Each diagnostic
    names the array index so a format error does not require rebuilding the task.
    """
    if not isinstance(files, list):
        raise ArtifactError(f"{MANIFEST}.files must be an array of relative path strings")
    if len(files) > MAX_FILES:
        raise ArtifactError(f"{MANIFEST}.files must contain at most {MAX_FILES} entries")
    selected, positions, errors = set(), {}, []
    dropped = 0

    def fail(message):
        nonlocal dropped
        if len(errors) < MAX_MANIFEST_ERRORS:
            errors.append(message)
        else:
            dropped += 1

    for index, value in enumerate(files):
        rel, error = manifest_entry(index, value)
        if error:
            fail(error)
            continue
        if value in positions:
            fail(f"{MANIFEST}.files[{index}] duplicates {MANIFEST}.files[{positions[value]}]")
            continue
        positions[value] = index
        if value not in available:
            fail(f"{MANIFEST}.files[{index}] names a file that is absent from task/")
            continue
        if value not in CORE_FILES and (
            len(rel.parts) < 2 or rel.parts[0] not in {"environment", "tests"}
        ):
            fail(
                f"{MANIFEST}.files[{index}] must be under environment/ or tests/, "
                "or name task.toml or instruction.md"
            )
        reason = _residue_reason(rel)
        if reason:
            fail(f"{MANIFEST}.files[{index}] selects development or production residue: {value!r} ({reason})")
        selected.add(value)
    if not REQUIRED_RELEASE <= selected:
        errors.append(
            "Release is missing " + ", ".join(sorted(REQUIRED_RELEASE - selected))
        )
    if dropped:
        errors.append(f"{MANIFEST}.files has {dropped} additional invalid entries")
    if errors:
        raise ArtifactError("; ".join(errors))
    return selected


def clean_release(outbox, dest, *, dockerfile_bytes=None, reconciled_dir=None):
    task = outbox / "task"
    available = {path.relative_to(task).as_posix(): path for path in tree_files(task)}
    raw_files = read_json(outbox / MANIFEST).get("files")

    # When reconciled_dir or dockerfile_bytes are provided by the controller,
    # validate user manifest syntax first while permitting omission of
    # controller-managed instruction.md, environment/data/, or environment/Dockerfile.
    if not isinstance(raw_files, list):
        raise ArtifactError(f"{MANIFEST}.files must be an array of relative path strings")
    files = list(raw_files)

    injected_files = {}
    if reconciled_dir is not None:
        final_inst = required_file(reconciled_dir / "instruction.md")
        if "instruction.md" in available:
            if available["instruction.md"].read_bytes() != final_inst.read_bytes():
                raise ArtifactError(
                    "Do not modify V2's finalized instruction.md in verifier-authoring; "
                    "return verdict revise if the statement needs changes"
                )
        else:
            injected_files["instruction.md"] = (final_inst.read_bytes(), 0o644)
            if "instruction.md" not in files:
                files.append("instruction.md")
        reconciled_data = reconciled_dir / "data"
        if reconciled_data.exists():
            expected_data = {
                f"environment/data/{path.relative_to(reconciled_data).as_posix()}": path
                for path in tree_files(reconciled_data)
            }
            actual_data = {
                name: path for name, path in available.items()
                if name.startswith("environment/data/")
            }
            if actual_data:
                if set(actual_data) != set(expected_data):
                    raise ArtifactError(
                        "Do not add, remove, or rename V2's finalized environment/data/ files in verifier-authoring; "
                        "return verdict revise if inputs need changes"
                    )
                for name, expected_path in expected_data.items():
                    if actual_data[name].read_bytes() != expected_path.read_bytes():
                        raise ArtifactError(
                            f"Do not modify V2's finalized {name} in verifier-authoring; "
                            "return verdict revise if inputs need changes"
                        )
                    if name not in files:
                        files.append(name)
            else:
                for name, expected_path in expected_data.items():
                    mode = 0o755 if expected_path.stat().st_mode & 0o111 else 0o644
                    injected_files[name] = (expected_path.read_bytes(), mode)
                    if name not in files:
                        files.append(name)
        elif any(name.startswith("environment/data/") for name in available):
            raise ArtifactError(
                "Do not add environment/data/ files in verifier-authoring when V2 finalized no data/; "
                "return verdict revise if inputs need changes"
            )

    if dockerfile_bytes is not None:
        if not dockerfile_bytes:
            raise ArtifactError("Empty required Harbor file: environment/Dockerfile")
        injected_files["environment/Dockerfile"] = (dockerfile_bytes, 0o644)
        if "environment/Dockerfile" not in files:
            files.append("environment/Dockerfile")

    effective_available = {**available, **{name: task / name for name in injected_files}}
    selected = manifest_files(files, effective_available)

    for name in REQUIRED_RELEASE:
        if name in injected_files:
            if not injected_files[name][0]:
                raise ArtifactError(f"Empty required Harbor file: {name}")
        elif not available[name].stat().st_size:
            raise ArtifactError(f"Empty required Harbor file: {name}")

    disk_paths = [available[name] for name in sorted(selected) if name not in injected_files]
    check_credentials(disk_paths)
    check_transcripts(disk_paths)

    dest.mkdir(mode=0o700)
    for name in sorted(selected):
        dst = dest / name
        dst.parent.mkdir(parents=True, exist_ok=True)
        if name in injected_files:
            payload, mode = injected_files[name]
            dst.write_bytes(payload)
            dst.chmod(mode)
        else:
            shutil.copyfile(available[name], dst)
            dst.chmod(0o755 if name.endswith(".sh") or available[name].stat().st_mode & 0o111 else 0o644)

    try:
        with (dest / "task.toml").open("rb") as stream:
            config = tomllib.load(stream)
        verifier, agent, env = (config.get(k, {}) for k in ("verifier", "agent", "environment"))
        if not all(isinstance(value, dict) for value in (verifier, agent, env)):
            raise ArtifactError("Invalid Harbor task sections")
        if verifier.get("environment_mode") != "separate":
            raise ArtifactError("Generated tasks require an explicitly separate verifier")
        user = agent.get("user")
        if not (
            type(user) is int and user > 0
            or isinstance(user, str) and re.fullmatch(r"(?!root$)[a-z_][a-z0-9_-]*|[1-9][0-9]*", user)
        ):
            raise ArtifactError("Generated tasks require an explicit non-root agent user")
        if verifier.get("collect") or env.get("mcp_servers") or env.get("env") or agent.get("env"):
            raise ArtifactError("Runtime collection hooks, MCP or agent environment overrides are not allowed")
        if config.get("steps") or config.get("solution"):
            raise ArtifactError("Release must be a single-stage task without packaged solution configuration")
        if "verifier" in config and not isinstance(verifier.get("environment", {}), dict):
            raise ArtifactError("Invalid isolated verifier environment")
        verifier_env = verifier.get("environment", {})
        if verifier_env.get("mcp_servers") or verifier_env.get("env"):
            raise ArtifactError("Verifier environment may not inherit service credentials or MCP")
        bindings = verifier.get("env", {})
        if not isinstance(bindings, dict) or any(
            not isinstance(value, str) or not re.fullmatch(r"\$\{[A-Z][A-Z0-9_]*\}", value)
            for value in bindings.values()
        ):
            raise ArtifactError("Verifier environment bindings must use host variable placeholders")
        artifact_entries = config.get("artifacts", [])
        if not isinstance(artifact_entries, list):
            raise ArtifactError("Invalid Harbor artifact configuration")
        for entry in artifact_entries:
            source = entry if isinstance(entry, str) else entry.get("source") if isinstance(entry, dict) else None
            if not isinstance(source, str) or not source.startswith("/"):
                raise ArtifactError("Use explicit absolute source paths for Harbor artifacts")
            source_path = relative(source[1:].removesuffix("/"))
            if source_path.parts[0] in {"root", "home", "proc", "sys", "etc", "tests", "solution"} or (
                source_path.parts[0] == "logs" and source_path.parts[:2] != ("logs", "artifacts")
            ):
                raise ArtifactError("Artifact collection is restricted to declared answer outputs")
    except (ValueError, RecursionError) as exc:
        if isinstance(exc, ArtifactError):
            raise
        raise ArtifactError("Invalid task.toml") from exc


def release_digest(root, *, max_bytes=None, max_files=None):
    tree = hashlib.sha256()
    for path in tree_files(root, max_bytes=max_bytes, max_files=max_files):
        with path.open("rb") as content:
            file_hash = hashlib.file_digest(content, "sha256").hexdigest()
        record = [path.relative_to(root).as_posix(), path.stat().st_mode & 0o777, file_hash]
        tree.update(json.dumps(record, ensure_ascii=True).encode() + b"\n")
    return tree.hexdigest()
