"""Static Docker build-context closure and clean-room materialization.

The release gate does not build an image.  It reads ``environment/Dockerfile``
only to reproduce the file-level result of the local ``COPY``/``ADD``
instructions in a throwaway root.  Missing build-context sources are reported
as package findings instead of being silently replaced by an empty directory.
No instruction is executed here.
"""

from __future__ import annotations

import fnmatch
import json
import os
import posixpath
import re
import shlex
import shutil
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from .artifacts import ArtifactError

MAX_DOCKERFILE_BYTES = 512 * 1024
MAX_CONTEXT_FILES = 8192
MAX_CONTEXT_BYTES = 512 * 1024 * 1024
MAX_EXTRA_PACKAGES = 32
REQUIRED_BASE_IMAGE = os.environ.get("X5_DOCKER_BASE_IMAGE", "ubuntu:22.04")
INTERNAL_PYPI_INDEX = os.environ.get("X5_PYPI_INDEX_URL", "")
INTERNAL_PYPI_HOST = os.environ.get("X5_PYPI_TRUSTED_HOST", "")
E2B_MIRROR_CA = os.environ.get("X5_MIRROR_CA_SOURCE", "")
ROLLOUT_CANARY_CA = os.environ.get("X5_MIRROR_CA_TARGET", "")
BASE_SCIENTIFIC_STACK = (
    "numpy==2.1.3",
    "pandas==2.2.3",
    "scipy==1.14.1",
    "statsmodels==0.14.4",
    "scikit-learn",
    "openpyxl",
    "matplotlib",
)
BASE_SCIENTIFIC_PACKAGES = frozenset({
    "numpy", "pandas", "scipy", "statsmodels", "scikit-learn", "openpyxl", "matplotlib",
})
_PIP_SPEC = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}"
    r"(?:\[[A-Za-z0-9,._-]{1,64}\])?"
    r"(?:(?:==|>=|<=|~=|!=|>|<)[A-Za-z0-9._+-]{1,48}"
    r"(?:,(?:==|>=|<=|~=|!=|>|<)[A-Za-z0-9._+-]{1,48})*)?$"
)
_APT_PKG = re.compile(r"^[a-z0-9][a-z0-9.+-]{0,63}$")
_VARIABLE = re.compile(r"\$(?:\{([A-Za-z_][A-Za-z0-9_]*)\}|([A-Za-z_][A-Za-z0-9_]*))")
_PIP_INSTALL = re.compile(r"(?<![\w./-])(?:pip3?|python3?\s+-m\s+pip)\s+install\b")


def validate_extra_packages(items, kind):
    """Validate and deduplicate optional pip or apt package specifications."""
    if items is None:
        return ()
    if not isinstance(items, list):
        raise ArtifactError(f"extra_{kind}_packages must be an array of strings")
    if len(items) > MAX_EXTRA_PACKAGES:
        raise ArtifactError(f"extra_{kind}_packages must contain at most {MAX_EXTRA_PACKAGES} entries")
    pattern = _PIP_SPEC if kind == "pip" else _APT_PKG
    limit = 128 if kind == "pip" else 64
    result, seen = [], set()
    for index, raw in enumerate(items):
        if not isinstance(raw, str) or not raw.strip() or len(raw) > limit or raw != raw.strip():
            raise ArtifactError(f"Invalid package spec in extra_{kind}_packages[{index}]")
        if not pattern.fullmatch(raw):
            raise ArtifactError(f"Disallowed package spec in extra_{kind}_packages[{index}]: {raw!r}")
        if kind == "pip" and raw.lower() in BASE_SCIENTIFIC_PACKAGES:
            continue
        key = raw.lower() if kind == "pip" else raw
        if key not in seen:
            seen.add(key)
            result.append(raw)
    return tuple(result)


def render_dockerfile(*, has_data=True, extra_pip_packages=(), extra_apt_packages=()):
    """Deterministically render the canonical Harbor Ubuntu 22.04 environment Dockerfile."""
    pip_pkgs = validate_extra_packages(list(extra_pip_packages) if extra_pip_packages is not None else None, "pip")
    apt_pkgs = validate_extra_packages(list(extra_apt_packages) if extra_apt_packages is not None else None, "apt")
    def _pip_block(packages):
        block = ["", "RUN pip install --no-cache-dir \\"]
        if INTERNAL_PYPI_INDEX:
            block.append(f"    -i {INTERNAL_PYPI_INDEX} \\")
        if INTERNAL_PYPI_HOST:
            block.append(f"    --trusted-host {INTERNAL_PYPI_HOST} \\")
        block.append(f"    {packages}")
        return block

    lines = [
        f"FROM {REQUIRED_BASE_IMAGE}",
        "",
        "RUN if ! command -v python3 >/dev/null 2>&1 || ! python3 -m pip --version >/dev/null 2>&1; then \\",
        "      apt-get update && apt-get install -y --no-install-recommends python3 python3-pip \\",
        "      && rm -rf /var/lib/apt/lists/*; \\",
        "    fi \\",
        '    && (command -v python >/dev/null 2>&1 || ln -sf "$(command -v python3)" /usr/local/bin/python)',
        *_pip_block(" ".join(BASE_SCIENTIFIC_STACK)),
    ]
    if apt_pkgs:
        lines.extend([
            "",
            "RUN apt-get update && apt-get install -y --no-install-recommends \\",
            f"    {' '.join(shlex.quote(pkg) for pkg in apt_pkgs)} \\",
            "    && rm -rf /var/lib/apt/lists/*",
        ])
    if pip_pkgs:
        lines.extend(_pip_block(" ".join(shlex.quote(pkg) for pkg in pip_pkgs)))
    if E2B_MIRROR_CA and ROLLOUT_CANARY_CA:
        lines.extend([
            "",
            f"RUN if [ -f {E2B_MIRROR_CA} ] && [ ! -f {ROLLOUT_CANARY_CA} ]; then \\",
            f"      install -m 0644 {E2B_MIRROR_CA} {ROLLOUT_CANARY_CA}; \\",
            "    fi",
        ])
    lines.extend([
        "",
        "RUN id -u agent >/dev/null 2>&1 || useradd --create-home --shell /bin/bash agent",
        "",
        "WORKDIR /app",
    ])
    if has_data:
        lines.append("COPY data/ /app/data/")
    lines.extend([
        "RUN mkdir -p /app && chown -R agent:agent /app /home/agent && ([ ! -d /app/data ] || chmod -R a+rX /app/data)",
        "",
        "USER agent",
        "WORKDIR /app",
        "",
    ])
    return "\n".join(lines)


def finding(rule, issue, evidence, action):
    return {"id": rule, "issue": issue, "evidence": evidence, "action": action}


@dataclass(frozen=True)
class Copy:
    source: str
    destination: str
    line: int
    directory: bool = False


@dataclass(frozen=True)
class Template:
    workdir: str
    env: tuple[tuple[str, str], ...]
    copies: tuple[Copy, ...]
    findings: tuple[dict, ...]


def _lines(text):
    """Yield (start line, logical instruction) across Dockerfile continuations."""
    buffer, start = "", None
    for number, raw in enumerate(text.splitlines(), 1):
        if start is None:
            start = number
        line = raw.rstrip()
        if line.endswith("\\"):
            buffer += line[:-1] + " "
            continue
        buffer += line
        if buffer.strip():
            yield start, buffer.strip()
        buffer, start = "", None
    if buffer.strip():
        yield start or 1, buffer.strip()


def _expand(value, variables):
    def replace(match):
        return variables.get(match.group(1) or match.group(2), match.group(0))

    return _VARIABLE.sub(replace, value)


def _from_image(value, variables):
    try:
        tokens = shlex.split(value)
    except ValueError:
        tokens = value.split()
    for token in tokens:
        if token.startswith("--"):
            continue
        return _expand(token, variables)
    return ""


def _env_pairs(value):
    try:
        tokens = shlex.split(value)
    except ValueError:
        return {}
    if not tokens:
        return {}
    if all("=" in token for token in tokens):
        pairs = {}
        for token in tokens:
            key, _, item = token.partition("=")
            if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                pairs[key] = item
        return pairs
    key, item = tokens[0], " ".join(tokens[1:])
    return {key: item} if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) else {}


def _destination(value, workdir):
    if not value or any(ord(character) < 32 for character in value):
        raise ValueError("empty or unsafe destination")
    if not value.startswith("/"):
        value = posixpath.join(workdir, value)
    value = posixpath.normpath(value)
    if not value.startswith("/") or value == "/" or ".." in PurePosixPath(value).parts:
        raise ValueError("unsafe destination")
    return value


def _source(value):
    if (
        not value or "\\" in value or value.startswith("/")
        or any(ord(character) < 32 for character in value)
    ):
        raise ValueError("unsafe source")
    value = posixpath.normpath(value.removeprefix("./"))
    if value in {".", ""}:
        return "."
    if value == ".." or value.startswith("../") or ".." in PurePosixPath(value).parts:
        raise ValueError("source escapes the build context")
    return value


def _read_ignore(context):
    path = context / ".dockerignore"
    if not path.exists():
        return ()
    if path.is_symlink() or not path.is_file():
        raise ArtifactError("environment/.dockerignore must be a regular file")
    try:
        if path.stat().st_size > MAX_DOCKERFILE_BYTES:
            raise ArtifactError("environment/.dockerignore is too large")
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ArtifactError("Invalid environment/.dockerignore") from exc
    patterns = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        patterns.append(line)
    return tuple(patterns)


def _pattern_matches(pattern, path):
    pattern = pattern.lstrip("/").rstrip("/")
    if not pattern:
        return False
    if fnmatch.fnmatchcase(path, pattern):
        return True
    if "/" not in pattern and any(fnmatch.fnmatchcase(part, pattern) for part in path.split("/")):
        return True
    # A pattern that names a directory also excludes everything below it.
    parts = path.split("/")
    return any(
        fnmatch.fnmatchcase("/".join(parts[:index]), pattern)
        for index in range(1, len(parts))
    )


def _ignored(relative, patterns):
    ignored = False
    for pattern in patterns:
        negated = pattern.startswith("!")
        candidate = pattern[1:] if negated else pattern
        if _pattern_matches(candidate, relative):
            ignored = not negated
    return ignored


def _context_matches(context, source, patterns):
    if source == ".":
        matches = [context]
    elif any(character in source for character in "*?["):
        matches = sorted(path for path in context.glob(source) if path.exists())
    else:
        matches = [context / source] if (context / source).exists() else []
    result = []
    root = context.resolve()
    for path in matches:
        try:
            relative = path.relative_to(context).as_posix()
        except ValueError:
            continue
        if path.is_symlink():
            continue
        try:
            path.resolve().relative_to(root)
        except ValueError:
            continue
        if relative != "." and _ignored(relative, patterns):
            continue
        result.append(path)
    return result


def _walk(path, patterns, context):
    """Yield regular files below ``path`` in deterministic order."""
    if path.is_file():
        relative = path.relative_to(context).as_posix()
        if not _ignored(relative, patterns):
            yield path
        return
    for child in sorted(path.rglob("*")):
        if child.is_symlink():
            continue
        if not child.is_file():
            continue
        relative = child.relative_to(context).as_posix()
        # Docker never copies its own Dockerfile or .dockerignore from ``COPY .``.
        if child.parent == context and child.name in {"Dockerfile", ".dockerignore"}:
            continue
        if not _ignored(relative, patterns):
            yield child


def read_template(candidate):
    """Parse the local COPY/ADD dependency closure without executing anything."""
    candidate = Path(candidate)
    dockerfile = candidate / "environment" / "Dockerfile"
    if dockerfile.is_symlink() or not dockerfile.is_file():
        raise ArtifactError("Missing regular environment/Dockerfile")
    try:
        size = dockerfile.stat().st_size
        if size <= 0 or size > MAX_DOCKERFILE_BYTES:
            raise ArtifactError("environment/Dockerfile has an invalid size")
        text = dockerfile.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ArtifactError("Invalid environment/Dockerfile") from exc
    context = candidate / "environment"
    try:
        patterns = _read_ignore(context)
    except ArtifactError:
        raise
    except OSError as exc:
        raise ArtifactError("Invalid environment/.dockerignore") from exc

    workdir = "/"
    env, args = {}, {}
    copies, findings = [], []
    from_count = 0
    final_user = "root"
    has_ca_bridge = False
    has_idempotent_agent = False
    has_agent_chown = False
    has_data_chmod = False

    def reject(rule, issue, line, action):
        findings.append(finding(
            rule, issue, f"environment/Dockerfile line {line}", action,
        ))

    for line, logical in _lines(text):
        parts = logical.split(None, 1)
        instruction = parts[0].upper()
        value = parts[1].strip() if len(parts) == 2 else ""
        variables = {**env, **args}
        if instruction == "FROM":
            from_count += 1
            if from_count > 1:
                findings.append(finding(
                    "invalid-task-files",
                    "Multi-stage Dockerfiles cannot be checked by the clean-room gate.",
                    f"environment/Dockerfile line {line}",
                    "Use the single-stage environment/Dockerfile template.",
                ))
            else:
                image = _from_image(value, variables)
                if image != REQUIRED_BASE_IMAGE:
                    reject(
                        "invalid-task-files",
                        f"Dockerfile FROM must use {REQUIRED_BASE_IMAGE} (got {image!r}).",
                        line,
                        f"Use inbox/harbor-Dockerfile with FROM {REQUIRED_BASE_IMAGE}.",
                    )
        elif instruction == "WORKDIR":
            try:
                tokens = shlex.split(value)
                item = _expand(tokens[0], variables) if tokens else ""
                workdir = _destination(item, workdir)
            except (ValueError, IndexError):
                reject("invalid-task-files", "Invalid Dockerfile WORKDIR.",
                       line, "Use a relative or absolute POSIX work directory.")
        elif instruction == "ARG":
            name, separator, default = value.partition("=")
            name = name.strip()
            if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                args[name] = _expand(default, variables) if separator else ""
        elif instruction == "ENV":
            for key, item in _env_pairs(value).items():
                env[key] = _expand(item, variables)
        elif instruction == "USER":
            final_user = _expand(value, variables).strip() or "root"
        elif instruction == "RUN":
            expanded_run = _expand(value, variables)
            if _PIP_INSTALL.search(expanded_run) and INTERNAL_PYPI_INDEX:
                index_ok = (
                    INTERNAL_PYPI_INDEX in expanded_run
                    or INTERNAL_PYPI_INDEX in env.get("PIP_INDEX_URL", "")
                )
                trusted_ok = (not INTERNAL_PYPI_HOST) or bool(
                    re.search(
                        r"--trusted-host(?:=|\s+)" + re.escape(INTERNAL_PYPI_HOST) + r"\b",
                        expanded_run,
                    )
                    or INTERNAL_PYPI_HOST in env.get("PIP_TRUSTED_HOST", "").split()
                )
                if not (index_ok and trusted_ok):
                    reject(
                        "invalid-task-files",
                        "Dockerfile pip install must use the configured PyPI mirror.",
                        line,
                        f"Pass -i {INTERNAL_PYPI_INDEX} --trusted-host {INTERNAL_PYPI_HOST} to pip install.",
                    )
            if E2B_MIRROR_CA and ROLLOUT_CANARY_CA and E2B_MIRROR_CA in expanded_run and ROLLOUT_CANARY_CA in expanded_run:
                has_ca_bridge = True
            if (
                re.search(r"\b(?:useradd|adduser)\b[^\n]*\bagent\b", expanded_run)
                and ("id -u agent" in expanded_run or "getent passwd agent" in expanded_run)
            ):
                has_idempotent_agent = True
            if (
                re.search(r"\bchown\b", expanded_run)
                and "agent" in expanded_run
                and "/app" in expanded_run
                and "/home/agent" in expanded_run
            ):
                has_agent_chown = True
            if (
                re.search(r"\bchmod\b", expanded_run)
                and ("a+rX" in expanded_run or "a+r" in expanded_run)
                and "/app/data" in expanded_run
            ):
                has_data_chmod = True
        elif instruction in {"COPY", "ADD"}:
            raw = value
            unsupported_from = False
            while raw.startswith("--"):
                flag, _, raw = raw.partition(" ")
                if flag.startswith("--from"):
                    unsupported_from = True
            if unsupported_from:
                reject(
                    "invalid-task-files",
                    "COPY --from requires a multi-stage image that the clean-room gate cannot emulate.",
                    line, "Copy the dependency from environment/ with a single-stage COPY.",
                )
                continue
            try:
                arguments = json.loads(raw) if raw.lstrip().startswith("[") else shlex.split(raw)
            except (ValueError, json.JSONDecodeError):
                reject("invalid-task-files", "Invalid Dockerfile COPY/ADD arguments.",
                       line, "Use relative build-context sources and an absolute destination.")
                continue
            if not isinstance(arguments, list) or len(arguments) < 2 or not all(
                isinstance(item, str) for item in arguments
            ):
                reject("invalid-task-files", "Invalid Dockerfile COPY/ADD arguments.",
                       line, "Use relative build-context sources and an absolute destination.")
                continue
            sources = [_expand(item, variables) for item in arguments[:-1]]
            raw_destination = _expand(arguments[-1], variables)
            destination_is_dir = (
                raw_destination.endswith("/")
                or raw_destination in {".", ".."}
                or len(arguments) > 2
            )
            try:
                destination = _destination(raw_destination, workdir)
            except ValueError:
                reject("invalid-task-files", "Unsafe Dockerfile COPY/ADD destination.",
                       line, "Use an absolute destination inside the image.")
                continue
            if destination.startswith(("/tests", "/solution")):
                findings.append(finding(
                    "agent-image-test-leak",
                    "COPY/ADD writes grading material into the agent image.",
                    f"environment/Dockerfile line {line}",
                    "Keep tests/ and solution/ out of the agent build context and image.",
                ))
            reserved = PurePosixPath(destination).parts
            if len(reserved) > 1 and reserved[1] in {
                "bin", "dev", "etc", "lib", "lib64", "logs", "proc", "sbin", "sys",
                "tests", "usr",
            }:
                findings.append(finding(
                    "invalid-task-files",
                    "COPY/ADD overwrites a reserved clean-room runtime directory.",
                    f"environment/Dockerfile line {line}",
                    "Put task inputs under /app or another non-runtime directory.",
                ))
            for item in sources:
                if item.lower().startswith(("http://", "https://", "git@")):
                    findings.append(finding(
                        "verifier-network-download",
                        "Dockerfile ADD/COPY fetches a remote source.",
                        f"environment/Dockerfile line {line}",
                        "Bake the dependency into environment/ instead of downloading it.",
                    ))
                    continue
                try:
                    source = _source(item)
                except ValueError:
                    findings.append(finding(
                        "agent-image-test-leak" if "tests" in PurePosixPath(item).parts
                        or "solution" in PurePosixPath(item).parts else "invalid-task-files",
                        "Dockerfile COPY/ADD source is outside the environment build context.",
                        f"environment/Dockerfile line {line}",
                        "Keep the source under environment/ and use a relative path.",
                    ))
                    continue
                try:
                    matches = _context_matches(context, source, patterns)
                except ValueError:
                    findings.append(finding(
                        "invalid-task-files",
                        f"Dockerfile COPY/ADD source environment/{source} is not a valid glob.",
                        f"environment/Dockerfile line {line}",
                        "Use a literal relative path or a valid glob under environment/.",
                    ))
                    continue
                if not matches:
                    reason = (
                        "is excluded by environment/.dockerignore"
                        if (context / source).exists() else "is absent from environment/"
                    )
                    hint = ("COPY sources are relative to environment/. "
                            "Package the source and include it in release-files.json.")
                    prefix = PurePosixPath(source).parts
                    if len(prefix) > 1 and prefix[0] == "environment":
                        hint = "Remove the leading environment/ from COPY sources; the build context is environment/."
                    findings.append(finding(
                        "invalid-task-files",
                        f"Dockerfile COPY/ADD source environment/{source} {reason}.",
                        f"environment/Dockerfile line {line}",
                        hint,
                    ))
                    continue
                if len(matches) > 1 and not arguments[-1].endswith("/"):
                    findings.append(finding(
                        "invalid-task-files",
                        "Dockerfile COPY/ADD with multiple sources needs a trailing-slash destination.",
                        f"environment/Dockerfile line {line}",
                        "Use a directory destination for a multi-source COPY/ADD.",
                    ))
                for match in matches:
                    relative = match.relative_to(context).as_posix()
                    copies.append(Copy(relative, destination, line, destination_is_dir))
    if from_count == 0:
        findings.append(finding(
            "invalid-task-files",
            "Dockerfile is missing a FROM instruction.",
            "environment/Dockerfile line 1",
            f"Use inbox/harbor-Dockerfile with FROM {REQUIRED_BASE_IMAGE}.",
        ))
    if E2B_MIRROR_CA and ROLLOUT_CANARY_CA and not has_ca_bridge:
        findings.append(finding(
            "invalid-task-files",
            f"Dockerfile must copy the mirror CA certificate to {ROLLOUT_CANARY_CA}.",
            "environment/Dockerfile",
            f"Add the idempotent {E2B_MIRROR_CA} -> {ROLLOUT_CANARY_CA} install step from inbox/harbor-Dockerfile.",
        ))
    if not has_idempotent_agent:
        findings.append(finding(
            "invalid-task-files",
            "Dockerfile must create the non-root 'agent' user idempotently.",
            "environment/Dockerfile",
            "Add: RUN id -u agent >/dev/null 2>&1 || useradd --create-home --shell /bin/bash agent",
        ))
    if not has_agent_chown:
        findings.append(finding(
            "invalid-task-files",
            "Dockerfile must set agent ownership on /app and /home/agent.",
            "environment/Dockerfile",
            "Add: RUN mkdir -p /app && chown -R agent:agent /app /home/agent && ([ ! -d /app/data ] || chmod -R a+rX /app/data)",
        ))
    elif any(
        copy.destination == "/app/data" or copy.destination.startswith("/app/data/")
        for copy in copies
    ) and not has_data_chmod:
        findings.append(finding(
            "invalid-task-files",
            "Dockerfile must ensure /app/data is readable by agent (chmod -R a+rX /app/data).",
            "environment/Dockerfile",
            "Add chmod -R a+rX /app/data before switching to USER agent.",
        ))
    if final_user != "agent":
        findings.append(finding(
            "invalid-task-files",
            "The final Dockerfile USER must be the non-root 'agent' account.",
            "environment/Dockerfile",
            "End environment/Dockerfile with USER agent and WORKDIR /app.",
        ))
    return Template(workdir, tuple(env.items()), tuple(copies), tuple(findings))


def validate_build_context(candidate):
    """Fail a stage handoff before the same packaging issue reaches hackCheck."""
    findings = read_template(candidate).findings
    if findings:
        lines = [f"{f['evidence']}: {f['issue']} {f['action']}" for f in findings[:6]]
        raise ArtifactError("\n".join(lines))


def _copy_file(source, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
    mode = 0o755 if source.stat().st_mode & 0o111 else 0o644
    destination.chmod(mode)


def _copy_directory(source, destination, patterns, context, budget):
    destination.mkdir(parents=True, exist_ok=True)
    for path in _walk(source, patterns, context):
        budget[0] += 1
        budget[1] += path.stat().st_size
        if budget[0] > MAX_CONTEXT_FILES:
            raise ArtifactError("Environment build context exceeds the file limit")
        if budget[1] > MAX_CONTEXT_BYTES:
            raise ArtifactError("Environment build context exceeds the size limit")
        relative = path.relative_to(source)
        _copy_file(path, destination / relative)


def materialize(template, candidate, destination):
    """Copy the static file result of the Dockerfile into a clean root.

    Missing sources are skipped, never synthesized as empty directories.  The
    caller already has the corresponding ``invalid-task-files`` finding.
    """
    candidate = Path(candidate)
    context = candidate / "environment"
    destination = Path(destination)
    try:
        patterns = _read_ignore(context)
    except OSError as exc:
        raise ArtifactError("Invalid environment/.dockerignore") from exc
    budget = [0, 0]
    for copy in template.copies:
        matches = _context_matches(context, copy.source, patterns)
        if not matches:
            continue
        target = destination / copy.destination.lstrip("/")
        if len(matches) > 1:
            target.mkdir(parents=True, exist_ok=True)
            for source in matches:
                if source.is_dir():
                    _copy_directory(source, target / source.name, patterns, context, budget)
                else:
                    budget[0] += 1
                    budget[1] += source.stat().st_size
                    if budget[0] > MAX_CONTEXT_FILES or budget[1] > MAX_CONTEXT_BYTES:
                        raise ArtifactError("Environment build context exceeds the size limit")
                    _copy_file(source, target / source.name)
            continue
        source = matches[0]
        if source.is_dir():
            _copy_directory(source, target, patterns, context, budget)
        else:
            budget[0] += 1
            budget[1] += source.stat().st_size
            if budget[0] > MAX_CONTEXT_FILES or budget[1] > MAX_CONTEXT_BYTES:
                raise ArtifactError("Environment build context exceeds the size limit")
            if copy.directory or (target.exists() and target.is_dir()):
                _copy_file(source, target / source.name)
            else:
                _copy_file(source, target)
    return destination
