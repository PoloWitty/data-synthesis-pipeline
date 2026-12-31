"""Self-contained E2B Harbor 0.26.0 environment adapter and validator for typedgraph2env."""

from __future__ import annotations

import asyncio
import io
import json
import os
import posixpath
import re
import shlex
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DOCKER_REGISTRY_MIRROR = os.environ.get("TG2E_DOCKER_REGISTRY_MIRROR", "").strip().rstrip("/")
PYPI_INDEX_URL = os.environ.get("TG2E_PYPI_INDEX_URL", "").strip()
PYPI_TRUSTED_HOST = os.environ.get("TG2E_PYPI_TRUSTED_HOST", "").strip()
BASE_TEMPLATES_PATH = Path(__file__).with_name("task_base_templates.json")

_WORKSPACE_ROOT = Path(__file__).resolve().parents[2]

ENSURE_AGENT_TOOLS_CMD = (
    "command -v tmux >/dev/null 2>&1 || ("
    "if command -v apt-get >/dev/null 2>&1; then "
    "DEBIAN_FRONTEND=noninteractive apt-get update -qq && "
    "DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tmux procps && "
    "rm -rf /var/lib/apt/lists/*; "
    "elif command -v dnf >/dev/null 2>&1; then "
    "dnf install -y tmux procps-ng && dnf clean all; "
    "elif command -v yum >/dev/null 2>&1; then "
    "yum install -y tmux procps-ng && yum clean all; "
    "elif command -v apk >/dev/null 2>&1; then "
    "apk add --no-cache tmux procps; "
    "fi) && command -v tmux >/dev/null 2>&1 && tmux -V"
)

_FROM_RE = re.compile(
    r"^\s*FROM\s+(?:--[^\s]+\s+)*([^\s]+)",
    re.IGNORECASE | re.MULTILINE,
)
_FROM_LINE_RE = re.compile(
    r"^(\s*FROM\s+(?:--[^\s]+\s+)*)([^\s]+)(.*)$",
    re.IGNORECASE | re.MULTILINE,
)
_VAR_REF_RE = re.compile(
    r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}|\$([A-Za-z_][A-Za-z0-9_]*)"
)


def rewrite_image_for_mirror(image: str, *, mirror: str | None = None) -> str:
    """Rewrite a Docker/OCI image reference to use an optional cache mirror prefix.

    When neither ``mirror`` nor ``TG2E_DOCKER_REGISTRY_MIRROR`` is configured,
    returns ``image`` unchanged.
    """
    eff_mirror = (DOCKER_REGISTRY_MIRROR if mirror is None else mirror).strip().rstrip("/")
    image = image.strip()
    if not image or not eff_mirror:
        return image
    if image.startswith(f"{eff_mirror}/"):
        return image

    first, sep, rest = image.partition("/")
    if sep == "":
        return f"{eff_mirror}/cache-docker/library/{image}"
    if first in ("docker.io", "index.docker.io"):
        if "/" not in rest:
            return f"{eff_mirror}/cache-docker/library/{rest}"
        return f"{eff_mirror}/cache-docker/{rest}"
    if first == "ghcr.io":
        return f"{eff_mirror}/cache-ghcr/{rest}"
    if first == "gcr.io":
        return f"{eff_mirror}/cache-gcr/{rest}"
    if first == "quay.io":
        return f"{eff_mirror}/cache-quay/{rest}"
    if first == "mcr.microsoft.com":
        return f"{eff_mirror}/cache-mcr/{rest}"
    if first == "registry.k8s.io":
        return f"{eff_mirror}/cache-registry-k8s/{rest}"
    if "." not in first and ":" not in first and first != "localhost":
        return f"{eff_mirror}/cache-docker/{image}"
    return image


def _load_base_templates_from_file(path: Path) -> dict[str, str]:
    loaded: dict[str, str] = {}
    if not path.is_file():
        return loaded
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return loaded
    if not isinstance(data, dict):
        return loaded
    for key, val in data.items():
        if isinstance(val, dict) and val.get("template_id"):
            loaded[str(key)] = str(val["template_id"])
        elif isinstance(val, str) and val:
            loaded[str(key)] = val
    return loaded


def _load_base_templates() -> dict[str, str]:
    result = _load_base_templates_from_file(BASE_TEMPLATES_PATH)
    extra_path = os.environ.get("TG2E_BASE_TEMPLATES_FILE", "").strip()
    if extra_path:
        result.update(_load_base_templates_from_file(Path(extra_path)))
    return result


def _detect_base_image(dockerfile_path: Path) -> str | None:
    if not dockerfile_path.is_file():
        return None
    matches = _FROM_RE.findall(dockerfile_path.read_text(encoding="utf-8"))
    return matches[-1] if matches else None


def _select_compat_base_key(base_image: str | None) -> str | None:
    """Select an E2B compat base template key for task Dockerfiles."""
    if not base_image:
        return None
    low = base_image.lower().strip()
    if "tg2e-task-base-r-v1" in low:
        return "tg2e-task-base-r-v1"
    if "tg2e-task-base-v1" in low:
        return "tg2e-task-base-v1"
    if "ubuntu:24.04" in low or low in ("ubuntu", "ubuntu:latest", "docker.io/library/ubuntu:24.04"):
        return "debian-compat"
    if "ubuntu" in low:
        return None
    if "python:3.13" in low:
        return "py313"
    if "python:3.11" in low:
        return "py311"
    if "python:3.10" in low:
        return "py310"
    if "debian" in low or "python:" in low:
        return "debian-compat"
    return None


def _parse_env_instruction(value: str) -> dict[str, str]:
    tokens = shlex.split(value)
    if not tokens:
        return {}
    if "=" in tokens[0]:
        envs: dict[str, str] = {}
        for tok in tokens:
            if "=" in tok:
                k, _, v = tok.partition("=")
                envs[k] = v
        return envs
    if len(tokens) >= 2:
        return {tokens[0]: " ".join(tokens[1:])}
    return {}


def _rewrite_dockerfile_from(dockerfile_text: str) -> str:
    """Rewrite FROM image references in a Dockerfile when a cache mirror is configured."""
    if not DOCKER_REGISTRY_MIRROR:
        return dockerfile_text

    def _repl(match: re.Match[str]) -> str:
        prefix, img, suffix = match.group(1), match.group(2), match.group(3)
        return f"{prefix}{rewrite_image_for_mirror(img)}{suffix}"

    return _FROM_LINE_RE.sub(_repl, dockerfile_text)


def _pypi_env_dict() -> dict[str, str]:
    envs: dict[str, str] = {
        "DEBIAN_FRONTEND": "noninteractive",
        "PIP_BREAK_SYSTEM_PACKAGES": "1",
    }
    if PYPI_INDEX_URL:
        envs["PIP_INDEX_URL"] = PYPI_INDEX_URL
        envs["UV_DEFAULT_INDEX"] = PYPI_INDEX_URL
        envs["UV_NATIVE_TLS"] = "true"
    if PYPI_TRUSTED_HOST:
        envs["PIP_TRUSTED_HOST"] = PYPI_TRUSTED_HOST
        envs["UV_INSECURE_HOST"] = PYPI_TRUSTED_HOST
    return envs


def _inject_mirror_pypi_envs(dockerfile_text: str) -> str:
    """Inject optional PyPI mirror ENVs after the final FROM line for build-time pip/uv."""
    if not PYPI_INDEX_URL:
        return dockerfile_text
    parts = [f"PIP_INDEX_URL={shlex.quote(PYPI_INDEX_URL)}", "PIP_BREAK_SYSTEM_PACKAGES=1"]
    parts.append(f"UV_DEFAULT_INDEX={shlex.quote(PYPI_INDEX_URL)}")
    parts.append("UV_NATIVE_TLS=true")
    if PYPI_TRUSTED_HOST:
        parts.append(f"PIP_TRUSTED_HOST={shlex.quote(PYPI_TRUSTED_HOST)}")
        parts.append(f"UV_INSECURE_HOST={shlex.quote(PYPI_TRUSTED_HOST)}")
    env_block = "ENV " + " ".join(parts)
    matches = list(_FROM_LINE_RE.finditer(dockerfile_text))
    if not matches:
        return env_block + "\n" + dockerfile_text
    insert_at = matches[-1].end()
    return dockerfile_text[:insert_at] + "\n" + env_block + dockerfile_text[insert_at:]


def _expand_dockerfile_vars(value: str, variables: dict[str, str]) -> str:
    """Expand $VAR, ${VAR}, and ${VAR:-default} references using Dockerfile ARG/ENV values."""

    def _sub(match: re.Match[str]) -> str:
        if match.group(1) is not None:
            name = match.group(1)
            default = match.group(2)
            val = variables.get(name)
            if val:
                return val
            return default if default is not None else match.group(0)
        name = match.group(3)
        return variables.get(name, match.group(0))

    return _VAR_REF_RE.sub(_sub, value)


def _create_harbor_e2b_environment_class():
    """Lazily construct TypedGraphE2BEnvironment so offline imports need no harbor/e2b packages."""
    from dockerfile_parse import DockerfileParser
    from e2b import Template
    from harbor.environments.capabilities import EnvironmentCapabilities
    from harbor.environments.e2b import (
        IMAGE_CAPTURE_DIR,
        IMAGE_ENV_CAPTURE_PATH,
        IMAGE_USER_CAPTURE_PATH,
        E2BEnvironment,
        E2BOptions,
        _template_name,
        dockerfile_build_arg_names,
        dockerfile_sets_user,
        image_env_capture_command,
    )
    from harbor.models.task.config import NetworkMode, NetworkPolicy
    from pydantic import Field

    class _TypedGraphE2BOptions(E2BOptions):
        """Options for TypedGraphE2BEnvironment, enforcing offline sandbox execution by default."""

        force_no_network: bool = Field(
            default=True,
            description="Enforce NetworkMode.NO_NETWORK (allow_internet_access=False) at E2B sandbox creation.",
        )

    class _TypedGraphE2BEnvironment(E2BEnvironment):
        """Harbor E2B environment adapted for typedgraph2env Dockerfiles and optional mirrors."""

        options_model = _TypedGraphE2BOptions
        options: _TypedGraphE2BOptions

        def __init__(
            self,
            *args: Any,
            environment_dir: Path | None = None,
            task_env_config: Any = None,
            **kwargs: Any,
        ) -> None:
            env_dir = Path(environment_dir) if environment_dir is not None else None
            dockerfile_path = (env_dir / "Dockerfile") if env_dir is not None else None
            base_img = _detect_base_image(dockerfile_path) if dockerfile_path else None
            compat_key = _select_compat_base_key(base_img)

            self._compat_base_key: str | None = compat_key
            self._compat_base_template_id: str | None = None

            if compat_key is not None:
                base_templates = _load_base_templates()
                if compat_key in base_templates:
                    self._compat_base_template_id = base_templates[compat_key]
                    if task_env_config is not None and getattr(task_env_config, "docker_image", None):
                        task_env_config = task_env_config.model_copy(update={"docker_image": None})
                else:
                    self._compat_base_key = None

            if (
                self._compat_base_template_id is None
                and task_env_config is not None
                and getattr(task_env_config, "docker_image", None)
            ):
                rewritten = rewrite_image_for_mirror(task_env_config.docker_image)
                task_env_config = task_env_config.model_copy(update={"docker_image": rewritten})

            super().__init__(
                *args,
                environment_dir=environment_dir,
                task_env_config=task_env_config,
                **kwargs,
            )

            if self.options.force_no_network:
                self._network_policy = NetworkPolicy(network_mode=NetworkMode.NO_NETWORK)
                if self._phase_network_policies:
                    self._phase_network_policies = [self._network_policy] * len(self._phase_network_policies)

            if self._compat_base_template_id is not None:
                self._template_name = _template_name(
                    f"{self.environment_id}:{self._compat_base_template_id}",
                    None,
                    self._image_user,
                )

        @property
        def capabilities(self) -> EnvironmentCapabilities:
            return EnvironmentCapabilities(
                disable_internet=True,
                network_allowlist=True,
                network_allowlist_hostnames=True,
                network_allowlist_wildcard_hostnames=True,
                network_allowlist_ipv4_addresses=True,
                network_allowlist_ipv6_addresses=False,
                network_allowlist_ipv4_cidrs=False,
                network_allowlist_ipv6_cidrs=False,
                dynamic_network_policy=False,
            )

        def _sandbox_create_network_options(self, network_policy: NetworkPolicy | None = None):
            policy = network_policy or self.network_policy
            if self.options.force_no_network or policy.network_mode == NetworkMode.NO_NETWORK:
                return {"deny_out": ["0.0.0.0/0"]}
            return super()._sandbox_create_network_options(policy)

        async def _apply_network_policy(self, network_policy: NetworkPolicy) -> None:
            return

        async def _create_sandbox(self) -> None:
            if self.options.force_no_network:
                self._network_policy = NetworkPolicy(network_mode=NetworkMode.NO_NETWORK)
            await super()._create_sandbox()

        async def _prepare_sandbox(self) -> None:
            last_exc: Exception | None = None
            for attempt in range(4):
                try:
                    await super()._prepare_sandbox()
                    return
                except Exception as exc:
                    last_exc = exc
                    if "SandboxUnreachableException" not in type(exc).__name__ or attempt == 3:
                        raise
                    await asyncio.sleep(1.5 * (attempt + 1))
            if last_exc is not None:
                raise last_exc

        def _template_definition(self):
            if self._compat_base_template_id is None:
                if self.task_env_config.docker_image:
                    return super()._template_definition()
                dockerfile_text = self._environment_definition_path.read_text(encoding="utf-8")
                rewritten_text = _inject_mirror_pypi_envs(_rewrite_dockerfile_from(dockerfile_text))
                template = Template(
                    file_context_path=str(self.environment_dir),
                ).from_dockerfile(dockerfile_content_or_path=rewritten_text)
                sets_user = dockerfile_sets_user(self._environment_definition_path)
                if not sets_user:
                    template = template.set_user(self._image_user or "root")
                if self._workdir is None:
                    template = template.set_workdir("/")
                build_args = dockerfile_build_arg_names(self._environment_definition_path)
                capture_env = image_env_capture_command(build_args)
                return (
                    template.run_cmd(ENSURE_AGENT_TOOLS_CMD, user="root")
                    .run_cmd(f"install -d -m 0777 {IMAGE_CAPTURE_DIR}", user="root")
                    .run_cmd(
                        f"{capture_env} > {IMAGE_ENV_CAPTURE_PATH}"
                        f" && {{ id -un 2>/dev/null || id -u; }} > {IMAGE_USER_CAPTURE_PATH}"
                    )
                    .run_cmd(
                        f"chown -R root:root {IMAGE_CAPTURE_DIR}"
                        f" && chmod 0755 {IMAGE_CAPTURE_DIR}"
                        f" && chmod 0600 {IMAGE_ENV_CAPTURE_PATH}"
                        f" && chmod 0644 {IMAGE_USER_CAPTURE_PATH}",
                        user="root",
                    )
                )

            dockerfile_text = self._environment_definition_path.read_text(encoding="utf-8")
            parser = DockerfileParser(fileobj=io.StringIO(dockerfile_text))
            initial_envs = _pypi_env_dict()

            template = (
                Template(file_context_path=str(self.environment_dir))
                .from_template(self._compat_base_template_id)
                .set_user("root")
                .set_workdir("/")
                .set_envs(initial_envs)
            )

            workdir = "/"
            user = "root"
            created_dirs = {"/"}
            arg_vars: dict[str, str] = {}
            env_vars: dict[str, str] = dict(initial_envs)

            for inst in parser.structure:
                kind = (inst.get("instruction") or "").upper()
                raw_val = (inst.get("value") or "").strip()
                combined_vars = {**env_vars, **arg_vars}

                if kind in ("FROM", "COMMENT", "EXPOSE", "LABEL", "CMD", "ENTRYPOINT"):
                    continue
                elif kind == "ARG":
                    name, sep, default_val = raw_val.partition("=")
                    name = name.strip()
                    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                        arg_vars[name] = (
                            _expand_dockerfile_vars(default_val.strip(), combined_vars) if sep else ""
                        )
                elif kind == "WORKDIR":
                    expanded_wd = _expand_dockerfile_vars(raw_val, combined_vars).strip()
                    workdir = (
                        expanded_wd
                        if expanded_wd.startswith("/")
                        else posixpath.normpath(posixpath.join(workdir, expanded_wd))
                    )
                    created_dirs.add(workdir)
                    template = template.run_cmd(
                        f"mkdir -p {shlex.quote(workdir)}", user="root"
                    ).set_workdir(workdir)
                elif kind == "ENV":
                    envs = {
                        k: _expand_dockerfile_vars(v, combined_vars)
                        for k, v in _parse_env_instruction(raw_val).items()
                    }
                    if envs:
                        env_vars.update(envs)
                        template = template.set_envs(envs)
                elif kind == "USER":
                    user = _expand_dockerfile_vars(raw_val, combined_vars).strip() or "root"
                    template = template.set_user(user)
                elif kind in ("COPY", "ADD"):
                    expanded_copy = _expand_dockerfile_vars(raw_val, combined_vars)
                    if expanded_copy.startswith("["):
                        tokens = json.loads(expanded_copy)
                    else:
                        tokens = shlex.split(expanded_copy)
                    from_stage: str | None = None
                    chown_user: str | None = None
                    rest: list[str] = []
                    for tok in tokens:
                        if tok.startswith("--from="):
                            from_stage = tok.split("=", 1)[1]
                        elif tok.startswith("--chown="):
                            chown_user = tok.split("=", 1)[1]
                        elif tok.startswith("--"):
                            continue
                        else:
                            rest.append(tok)
                    if from_stage is not None and "uv" in from_stage.lower():
                        continue
                    if len(rest) < 2:
                        continue
                    srcs, raw_dest = rest[:-1], rest[-1]
                    if any(s.startswith(("http://", "https://")) for s in srcs):
                        continue
                    dest = (
                        raw_dest
                        if raw_dest.startswith("/")
                        else posixpath.normpath(posixpath.join(workdir, raw_dest))
                    )
                    any_src_dir = any(
                        (self.environment_dir / (s[2:] if s.startswith("./") else s)).is_dir()
                        for s in srcs
                    )
                    if (
                        raw_dest in (".", "./")
                        or raw_dest.endswith("/")
                        or len(srcs) > 1
                        or dest in created_dirs
                        or any_src_dir
                    ):
                        dest = dest.rstrip("/") + "/"

                    for src in srcs:
                        norm_src = src[2:] if src.startswith("./") else src
                        template = template.copy(
                            norm_src,
                            dest,
                            user=chown_user or user,
                        )
                elif kind == "RUN":
                    if raw_val.startswith("["):
                        cmd = shlex.join(json.loads(raw_val))
                    else:
                        cmd = raw_val
                    cmd = _expand_dockerfile_vars(cmd, combined_vars)
                    if cmd:
                        template = template.run_cmd(cmd, user=user)

            sets_user = dockerfile_sets_user(self._environment_definition_path)
            if not sets_user:
                template = template.set_user(self._image_user or "root")
            if self._workdir is None:
                template = template.set_workdir("/")

            build_args = dockerfile_build_arg_names(self._environment_definition_path)
            capture_env = image_env_capture_command(build_args)
            return (
                template.run_cmd(f"install -d -m 0777 {IMAGE_CAPTURE_DIR}", user="root")
                .run_cmd(
                    f"{capture_env} > {IMAGE_ENV_CAPTURE_PATH}"
                    f" && {{ id -un 2>/dev/null || id -u; }} > {IMAGE_USER_CAPTURE_PATH}"
                )
                .run_cmd(
                    f"chown -R root:root {IMAGE_CAPTURE_DIR}"
                    f" && chmod 0755 {IMAGE_CAPTURE_DIR}"
                    f" && chmod 0600 {IMAGE_ENV_CAPTURE_PATH}"
                    f" && chmod 0644 {IMAGE_USER_CAPTURE_PATH}",
                    user="root",
                )
            )

    return _TypedGraphE2BOptions, _TypedGraphE2BEnvironment


_CACHED_E2B_CLASSES: tuple[type, type] | None = None


def __getattr__(name: str) -> Any:
    global _CACHED_E2B_CLASSES
    if name in ("TypedGraphE2BOptions", "TypedGraphE2BEnvironment"):
        if _CACHED_E2B_CLASSES is None:
            _CACHED_E2B_CLASSES = _create_harbor_e2b_environment_class()
        return _CACHED_E2B_CLASSES[0] if name == "TypedGraphE2BOptions" else _CACHED_E2B_CLASSES[1]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


@dataclass
class HarborValidationResult:
    """Outcome of running Harbor (nop or oracle) on E2B for one task."""

    agent: str
    succeeded: bool
    reward: float | None = None
    tests_total: int = 0
    tests_passed: int = 0
    tests_failed: int = 0
    ctrf_data: dict[str, Any] | None = None
    error_summary: str = ""
    stdout_tail: str = ""
    trial_dir: str = ""
    returncode: int = 0
    build_succeeded: bool = True
    infra_error: bool = False

    def format_feedback(self, max_trace_chars: int = 1200) -> str:
        lines = [
            f"### Harbor `{self.agent}` validation",
            f"- succeeded: {self.succeeded}",
            f"- reward: {self.reward}",
            f"- tests: {self.tests_passed}/{self.tests_total} passed, {self.tests_failed} failed",
        ]
        if self.error_summary:
            lines.append(f"- error: {self.error_summary}")
        if self.ctrf_data:
            tests = self.ctrf_data.get("results", {}).get("tests", [])
            for t in tests:
                name = t.get("name", "unknown")
                status = t.get("status", "unknown")
                lines.append(f"  - [{status}] {name}")
                if status != "passed":
                    trace = str(t.get("trace", "") or "").strip()
                    if trace:
                        lines.append(f"    trace: {trace[:max_trace_chars]}")
        if self.stdout_tail and (not self.succeeded or self.tests_failed > 0 or self.tests_total == 0):
            lines.append("```")
            lines.append(self.stdout_tail[-2500:])
            lines.append("```")
        return "\n".join(lines)


def _load_dotenv(path: Path, env: dict[str, str], *, override: bool = False) -> None:
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if key and (override or key not in env):
            env[key] = val


def resolve_harbor_bin(harbor_bin: Path | str | None = None) -> Path:
    """Resolve the Harbor CLI binary from explicit arg, env vars, or PATH."""
    if harbor_bin:
        return Path(harbor_bin)
    for var in ("TG2E_HARBOR_BIN", "SETA_HARBOR_BIN"):
        override = os.environ.get(var, "").strip()
        if override:
            return Path(override)
    found = shutil.which("harbor")
    return Path(found or "harbor")


def build_harbor_subprocess_env() -> dict[str, str]:
    """Prepare environment variables for invoking the Harbor CLI against E2B."""
    env = os.environ.copy()
    _load_dotenv(Path.cwd() / ".env", env, override=False)
    env.pop("E2B_TEMPLATE_ID", None)
    env.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")

    no_proxy_raw = env.get("no_proxy") or env.get("NO_PROXY") or ""
    no_proxy_entries = [p.strip() for p in no_proxy_raw.split(",") if p.strip()]
    for host in ("127.0.0.1", "localhost"):
        if host not in no_proxy_entries:
            no_proxy_entries.insert(0, host)
    merged_no_proxy = ",".join(no_proxy_entries)
    env["no_proxy"] = merged_no_proxy
    env["NO_PROXY"] = merged_no_proxy

    py_paths = [str(_WORKSPACE_ROOT)]
    if env.get("PYTHONPATH"):
        py_paths.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(py_paths)
    return env


def _read_tail_safe(path: Path, max_chars: int = 4000) -> str:
    if not path.is_file():
        return ""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    if len(text) > max_chars:
        return "...(truncated)...\n" + text[-max_chars:]
    return text


_TRANSIENT_BUILD_MARKERS = (
    "an internal error occurred",
    "sandboxunreachableexception",
    "502",
    "503",
    "504",
    "timeoutexception",
)


def _is_transient_harbor_infra_error(res: HarborValidationResult) -> bool:
    if res.succeeded:
        return False
    blob = f"{res.error_summary}\n{res.stdout_tail}".lower()
    return any(m in blob for m in _TRANSIENT_BUILD_MARKERS)


async def run_harbor_e2b_validation(
    task_dir: Path,
    harbor_out: Path,
    *,
    agent: str,
    force_build: bool = True,
    force_no_network: bool = True,
    timeout_sec: int = 900,
    harbor_bin: Path | str | None = None,
    max_transient_retries: int = 1,
) -> HarborValidationResult:
    """Run ``harbor run`` for a single task using TypedGraphE2BEnvironment."""
    last_res: HarborValidationResult | None = None
    for attempt in range(max_transient_retries + 1):
        res = await _run_harbor_e2b_validation_once(
            task_dir,
            harbor_out,
            agent=agent,
            force_build=force_build,
            force_no_network=force_no_network,
            timeout_sec=timeout_sec,
            harbor_bin=harbor_bin,
        )
        last_res = res
        if not _is_transient_harbor_infra_error(res) or attempt >= max_transient_retries:
            return res
        await asyncio.sleep(8)
    assert last_res is not None
    return last_res


async def _run_harbor_e2b_validation_once(
    task_dir: Path,
    harbor_out: Path,
    *,
    agent: str,
    force_build: bool = True,
    force_no_network: bool = True,
    timeout_sec: int = 900,
    harbor_bin: Path | str | None = None,
) -> HarborValidationResult:
    """Single attempt of ``harbor run`` for a task using TypedGraphE2BEnvironment."""
    import yaml

    task_dir = Path(task_dir).resolve()
    harbor_out = Path(harbor_out).resolve()
    harbor_out.mkdir(parents=True, exist_ok=True)

    job_name = f"val_{agent}_{uuid.uuid4().hex[:8]}"
    job_cfg = {
        "job_name": job_name,
        "jobs_dir": str(harbor_out),
        "n_attempts": 1,
        "n_concurrent_trials": 1,
        "quiet": True,
        "retry": {
            "max_retries": 2,
            "exclude_exceptions": [
                "AgentTimeoutError",
                "VerifierTimeoutError",
                "NonZeroAgentExitCodeError",
                "RewardFileNotFoundError",
                "RewardFileEmptyError",
            ],
        },
        "environment": {
            "import_path": "typedgraph2env.runtime.harbor_e2b_env:TypedGraphE2BEnvironment",
            "delete": True,
            "force_build": force_build,
            "kwargs": {
                "force_no_network": force_no_network,
            },
        },
        "agents": [{"name": agent}],
        "tasks": [{"path": str(task_dir)}],
    }

    job_yaml_path = harbor_out / f"{job_name}_job.yaml"
    job_yaml_path.write_text(yaml.safe_dump(job_cfg, sort_keys=False), encoding="utf-8")

    env = build_harbor_subprocess_env()
    resolved_harbor = resolve_harbor_bin(harbor_bin)
    proc = await asyncio.create_subprocess_exec(
        str(resolved_harbor),
        "run",
        "-c",
        str(job_yaml_path),
        "--yes",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
        cwd=str(_WORKSPACE_ROOT),
    )

    try:
        stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_sec)
        proc_stdout = stdout_b.decode("utf-8", errors="replace")
        proc_stderr = stderr_b.decode("utf-8", errors="replace")
        timed_out = False
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        proc_stdout = ""
        proc_stderr = f"Harbor subprocess timed out after {timeout_sec}s"
        timed_out = True

    job_dir = harbor_out / job_name
    trial_dir: Path | None = None
    if job_dir.is_dir():
        candidates = sorted(
            [p for p in job_dir.iterdir() if p.is_dir()],
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        if candidates:
            trial_dir = candidates[0]

    reward: float | None = None
    ctrf_data: dict[str, Any] | None = None
    tests_total = tests_passed = tests_failed = 0
    error_parts: list[str] = []
    stdout_tail = ""

    if timed_out:
        error_parts.append(proc_stderr)

    if trial_dir is not None:
        result_json = trial_dir / "result.json"
        if result_json.is_file():
            try:
                rdata = json.loads(result_json.read_text(encoding="utf-8"))
                exc_info = rdata.get("exception_info")
                if exc_info:
                    etype = exc_info.get("exception_type") or "Exception"
                    emsg = exc_info.get("exception_message") or ""
                    etb = exc_info.get("exception_traceback") or ""
                    error_parts.append(f"{etype}: {emsg}")
                    if etb:
                        error_parts.append(etb[-1500:])
            except Exception as exc:
                error_parts.append(f"Failed to parse result.json: {exc}")

        reward_file = trial_dir / "verifier" / "reward.txt"
        if reward_file.is_file():
            try:
                reward = float(reward_file.read_text(encoding="utf-8").strip())
            except ValueError as exc:
                error_parts.append(f"Invalid reward.txt: {exc}")

        ctrf_file = trial_dir / "verifier" / "ctrf.json"
        if ctrf_file.is_file():
            try:
                ctrf_data = json.loads(ctrf_file.read_text(encoding="utf-8"))
                summary = ctrf_data.get("results", {}).get("summary", {})
                tests_total = int(summary.get("tests", 0))
                tests_passed = int(summary.get("passed", 0))
                tests_failed = int(summary.get("failed", 0))
            except Exception as exc:
                error_parts.append(f"Invalid ctrf.json: {exc}")

        v_stdout = _read_tail_safe(trial_dir / "verifier" / "test-stdout.txt", 3000)
        v_stderr = _read_tail_safe(trial_dir / "verifier" / "test-stderr.txt", 1500)
        t_log = _read_tail_safe(trial_dir / "trial.log", 1500)
        stdout_tail = "\n".join(part for part in (v_stdout, v_stderr, t_log) if part).strip()

    if not stdout_tail:
        stdout_tail = "\n".join(part for part in (proc_stdout[-2000:], proc_stderr[-2000:]) if part).strip()

    if proc.returncode != 0 and not error_parts and not timed_out:
        error_parts.append(f"harbor exited with code {proc.returncode}")

    succeeded = (not timed_out) and (reward is not None) and not any(
        "Exception" in p or "Error" in p or "timed out" in p for p in error_parts
    )
    infra_err = (not succeeded) and (
        timed_out or any(m in f"{' '.join(error_parts)}\n{stdout_tail}".lower() for m in _TRANSIENT_BUILD_MARKERS)
    )

    return HarborValidationResult(
        agent=agent,
        succeeded=succeeded,
        reward=reward,
        tests_total=tests_total,
        tests_passed=tests_passed,
        tests_failed=tests_failed,
        ctrf_data=ctrf_data,
        error_summary="\n".join(error_parts).strip(),
        stdout_tail=stdout_tail,
        trial_dir=str(trial_dir) if trial_dir else "",
        returncode=proc.returncode or 0,
        build_succeeded=(not timed_out) and (not any("Build" in p for p in error_parts)),
        infra_error=infra_err,
    )


__all__ = [
    "HarborValidationResult",
    "TypedGraphE2BEnvironment",
    "TypedGraphE2BOptions",
    "build_harbor_subprocess_env",
    "resolve_harbor_bin",
    "rewrite_image_for_mirror",
    "run_harbor_e2b_validation",
]
