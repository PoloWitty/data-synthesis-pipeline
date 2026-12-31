"""Unified E2B task base image builder for typedgraph2env v2 tasks.

Packages common APT tools/compilers and Python scientific/verifier dependencies
scanned from the 445-seed Part B pool and 933 SETA Tier 1 Dockerfiles.
Stateful daemons (nginx, mysql, postgresql, redis, bind9, cron, postfix) are
deliberately NOT pre-installed so SE daemon-setup State Locks stay genuine.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

BASE_IMAGE = os.environ.get("TG2E_DOCKER_BASE_IMAGE", "ubuntu:24.04").strip() or "ubuntu:24.04"
NEXUS_PYPI = os.environ.get("TG2E_PYPI_INDEX_URL", "").strip()
NEXUS_HOST = os.environ.get("TG2E_PYPI_TRUSTED_HOST", "").strip()
DEFAULT_TASK_BASE_NAME = "tg2e-task-base-v1"
DEFAULT_TASK_BASE_R_NAME = "tg2e-task-base-r-v1"
VERIFIER_VENV_DIR = "/opt/verifier-venv"
VERIFIER_PYTEST_BIN = "/opt/verifier-venv/bin/pytest"
DEFAULT_OUTPUT_PATH = Path(__file__).with_name("task_base_templates.json")
TASK_PYTHON_VERSION = "3.11"

BASE_APT_PACKAGES: tuple[str, ...] = (
    "tmux",
    "ca-certificates",
    "curl",
    "procps",
    "git",
    "sudo",
    "locales",
    "build-essential",
    "dpkg-dev",
    "jq",
    "gawk",
    "file",
    "acl",
    "gnupg",
    "less",
    "perl",
    "openssl",
    "unzip",
    "xz-utils",
    "patch",
    "rsync",
    "tree",
    "zsh",
    "iproute2",
    "bind9-dnsutils",
    "netcat-openbsd",
    "tcpdump",
    "lsof",
    "e2fsprogs",
    "python3",
    "python3-pip",
    "python3-venv",
)

EXCLUDED_STATEFUL_DAEMONS: tuple[str, ...] = (
    "nginx",
    "mysql",
    "postgresql",
    "redis",
    "bind9",
    "cron",
    "postfix",
)

VERIFIER_PIP_PACKAGES: tuple[str, ...] = (
    "pytest",
    "pytest-json-ctrf",
    "numpy",
    "scipy",
    "pandas",
    "openpyxl",
    "xlrd",
    "et-xmlfile",
    "requests",
    "jsonschema",
    "pyyaml",
    "dnspython",
    "pycryptodome",
    "paramiko",
    "aiosmtpd",
    "pymysql",
    "beautifulsoup4",
    "lxml",
)

SCIENTIFIC_PIP_PACKAGES: tuple[str, ...] = (
    "statsmodels",
    "scikit-learn",
    "matplotlib",
    "seaborn",
    "h5py",
    "netcdf4",
    "pyarrow",
    "tifffile",
    "pillow",
    "networkx",
    "pyreadr",
    "lifelines",
)

OPTIONAL_R_APT_PACKAGES: tuple[str, ...] = (
    "r-base",
    "r-cran-ggplot2",
    "r-cran-dplyr",
    "r-cran-data.table",
    "r-cran-cluster",
    "r-cran-vegan",
    "r-cran-mass",
    "r-cran-igraph",
    "r-cran-reshape2",
    "r-cran-scales",
    "r-cran-rcolorbrewer",
)


def render_task_base_spec(*, include_r: bool = False) -> dict[str, Any]:
    """Return a pure-stdlib declarative specification of the task base image."""
    name = DEFAULT_TASK_BASE_R_NAME if include_r else DEFAULT_TASK_BASE_NAME
    apt_packages = BASE_APT_PACKAGES + (OPTIONAL_R_APT_PACKAGES if include_r else ())
    system_pip = VERIFIER_PIP_PACKAGES + SCIENTIFIC_PIP_PACKAGES
    return {
        "name": name,
        "base_image": BASE_IMAGE,
        "nexus_pypi": NEXUS_PYPI,
        "nexus_host": NEXUS_HOST,
        "python_version": TASK_PYTHON_VERSION,
        "include_r": bool(include_r),
        "verifier_venv_dir": VERIFIER_VENV_DIR,
        "verifier_pytest_bin": VERIFIER_PYTEST_BIN,
        "apt_packages": list(apt_packages),
        "excluded_stateful_daemons": list(EXCLUDED_STATEFUL_DAEMONS),
        "verifier_pip_packages": list(VERIFIER_PIP_PACKAGES),
        "scientific_pip_packages": list(SCIENTIFIC_PIP_PACKAGES),
        "system_pip_packages": list(system_pip),
        "optional_r_apt_packages": list(OPTIONAL_R_APT_PACKAGES if include_r else ()),
    }


def render_task_base_dockerfile(*, include_r: bool = False) -> str:
    """Render the exact reference Dockerfile recipe for the pre-baked task base image."""
    spec = render_task_base_spec(include_r=include_r)
    apt_list = " \\\n    ".join(spec["apt_packages"])
    sys_pip_list = " \\\n    ".join(spec["system_pip_packages"])
    ver_pip_list = " \\\n    ".join(spec["verifier_pip_packages"])
    excluded = ", ".join(spec["excluded_stateful_daemons"])
    py_ver = spec["python_version"]
    pip_index_args = ""
    if spec["nexus_pypi"]:
        pip_index_args = f"-i {spec['nexus_pypi']}"
        if spec["nexus_host"]:
            pip_index_args += f" --trusted-host {spec['nexus_host']}"
    uv_pip_line = (
        f"RUN pip3 install --break-system-packages {pip_index_args} uv \\\n"
        if pip_index_args
        else "RUN pip3 install --break-system-packages uv \\\n"
    )
    pip_conf_comment = (
        f"# Default pip index configured in /etc/pip.conf -> {spec['nexus_pypi']}\n\n"
        if spec["nexus_pypi"]
        else "# Uses standard PyPI index unless TG2E_PYPI_INDEX_URL is configured\n\n"
    )
    sys_pip_index_line = f"    {pip_index_args} \\\n" if pip_index_args else ""
    ver_pip_index_line = f"    {pip_index_args} \\\n" if pip_index_args else ""
    return (
        f"# Reference recipe for pre-baked base image: {spec['name']}\n"
        f"# Do NOT rebuild or copy these layers into your task Dockerfile — start `FROM {spec['name']}` instead.\n"
        f"# Deliberately NOT pre-installed (task-specific stateful daemons): {excluded}\n"
        f"FROM {spec['base_image']}\n"
        "USER root\n"
        "WORKDIR /\n\n"
        "# Pre-installed APT packages\n"
        "RUN DEBIAN_FRONTEND=noninteractive apt-get update && apt-get install -y --no-install-recommends \\\n"
        f"    {apt_list} \\\n"
        "    && rm -rf /var/lib/apt/lists/*\n\n"
        "# uv + uvx installed at /bin/uv and /bin/uvx\n"
        f"{uv_pip_line}"
        '    && ln -sf "$(command -v uv)" /bin/uv \\\n'
        '    && ln -sf "$(command -v uvx)" /bin/uvx\n\n'
        f"# Python {py_ver} installed via uv at /opt/tg2e-task-python and wrapped at /usr/local/bin/python{{,3}} and pip{{,3}}\n"
        f"{pip_conf_comment}"
        "# Pre-installed system Python packages (importable from /usr/local/bin/python3)\n"
        f"RUN PIP_BREAK_SYSTEM_PACKAGES=1 /usr/local/bin/python3 -m pip install --no-cache-dir \\\n"
        f"{sys_pip_index_line}"
        f"    {sys_pip_list}\n\n"
        f"# Isolated verifier virtualenv at {spec['verifier_venv_dir']} (pytest at {spec['verifier_pytest_bin']})\n"
        f"RUN /usr/local/bin/python3 -m venv {spec['verifier_venv_dir']} \\\n"
        f"    && {spec['verifier_venv_dir']}/bin/pip install --no-cache-dir --upgrade pip \\\n"
        f"    && {spec['verifier_venv_dir']}/bin/pip install --no-cache-dir \\\n"
        f"{ver_pip_index_line}"
        f"    {ver_pip_list}\n"
    )


def render_task_starter_dockerfile(*, include_r: bool = False) -> str:
    """Render a minimal starter Dockerfile extending the pre-baked task base image."""
    name = DEFAULT_TASK_BASE_R_NAME if include_r else DEFAULT_TASK_BASE_NAME
    return (
        f"FROM {name}\n\n"
        "WORKDIR /app\n\n"
        "# Ensure the unprivileged `agent` user exists (idempotent).\n"
        "RUN id -u agent >/dev/null 2>&1 || useradd -m -s /bin/bash agent\n\n"
        "# Append ONLY task-specific layers below (do NOT replace FROM or reinstall base packages;\n"
        "# check inbox/base_environment/Dockerfile.base for everything already installed).\n"
        "# Example:\n"
        "# COPY app/ /app/\n"
        "# RUN chown -R agent:agent /app\n"
    )


def _log_callback(prefix: str):
    def _on_log(entry: Any) -> None:
        msg = getattr(entry, "message", str(entry))
        level = getattr(entry, "level", "info")
        print(f"[{prefix}][{level}] {msg}", flush=True)

    return _on_log


def build_task_base_template(
    *,
    name: str | None = None,
    include_r: bool = False,
    pool: str = "production",
    cpu_count: int = 2,
    memory_mb: int = 4096,
    disk_mb: int = 12288,
    output_path: Path | None = None,
) -> Any:
    """Build and persist the unified E2B task base template (lazy E2B import)."""
    if not os.environ.get("E2B_API_KEY"):
        raise RuntimeError("E2B_API_KEY must be set in environment")

    from e2b import AsyncTemplate, Template
    import e2b.template_async.build_api as build_api
    from e2b.api.client.models import TemplateBuildRequestV3

    original_req = TemplateBuildRequestV3

    def _patched_req(**kwargs: Any) -> Any:
        body = original_req(**kwargs)
        body.additional_properties = {"diskSizeMB": int(disk_mb)}
        return body

    spec = render_task_base_spec(include_r=include_r)
    eff_name = name or spec["name"]
    out_path = Path(output_path) if output_path is not None else DEFAULT_OUTPUT_PATH
    apt_list = " ".join(spec["apt_packages"])
    ver_pip = " ".join(spec["verifier_pip_packages"])
    sys_pip = " ".join(spec["system_pip_packages"])
    py_ver = spec["python_version"]

    pip_index_flags = ""
    pip_env_prefix = ""
    uv_env_prefix = ""
    pip_conf_cmd = ""
    if NEXUS_PYPI:
        pip_index_flags = f"-i {NEXUS_PYPI} "
        pip_env_prefix = f"PIP_INDEX_URL={NEXUS_PYPI} "
        uv_env_prefix = f"UV_DEFAULT_INDEX={NEXUS_PYPI} UV_NATIVE_TLS=true "
        pip_conf_lines = f"[global]\\nindex-url = {NEXUS_PYPI}\\n"
        if NEXUS_HOST:
            pip_index_flags += f"--trusted-host {NEXUS_HOST} "
            pip_env_prefix += f"PIP_TRUSTED_HOST={NEXUS_HOST} "
            uv_env_prefix += f"UV_INSECURE_HOST={NEXUS_HOST} "
            pip_conf_lines += f"trusted-host = {NEXUS_HOST}\\n"
        pip_conf_cmd = f"printf '{pip_conf_lines}' > /etc/pip.conf && "

    setup_python = (
        f"UV_PYTHON_INSTALL_DIR=/opt/tg2e-task-python "
        f"{uv_env_prefix}"
        f"uv python install {py_ver} && "
        f'PY_BIN="$(UV_PYTHON_INSTALL_DIR=/opt/tg2e-task-python uv python find {py_ver})" && '
        'PY_DIR="$(dirname "$PY_BIN")" && '
        'rm -f "$(dirname "$PY_DIR")"/lib/python*/EXTERNALLY-MANAGED && '
        'PIP_BREAK_SYSTEM_PACKAGES=1 "$PY_BIN" -m ensurepip --upgrade && '
        f'PIP_BREAK_SYSTEM_PACKAGES=1 {pip_env_prefix}'
        f'"$PY_BIN" -m pip install {pip_index_flags}--upgrade pip setuptools wheel && '
        'rm -f /usr/local/bin/python /usr/local/bin/python3 /usr/local/bin/pip /usr/local/bin/pip3 && '
        'printf \'#!/bin/sh\\nexec %s "$@"\\n\' "$PY_BIN" > /usr/local/bin/python && '
        'printf \'#!/bin/sh\\nexec %s "$@"\\n\' "$PY_BIN" > /usr/local/bin/python3 && '
        'printf \'#!/bin/sh\\nexec %s -m pip "$@"\\n\' "$PY_BIN" > /usr/local/bin/pip && '
        'printf \'#!/bin/sh\\nexec %s -m pip "$@"\\n\' "$PY_BIN" > /usr/local/bin/pip3 && '
        'chmod 0755 /usr/local/bin/python /usr/local/bin/python3 /usr/local/bin/pip /usr/local/bin/pip3 && '
        f"{pip_conf_cmd}"
        'chmod -R a+rX /opt/tg2e-task-python'
    )

    install_packages = (
        f'PIP_BREAK_SYSTEM_PACKAGES=1 {pip_env_prefix}'
        f'{uv_env_prefix}'
        f'/usr/local/bin/python3 -m pip install --no-cache-dir '
        f'{pip_index_flags}{sys_pip} && '
        f'/usr/local/bin/python3 -m venv {VERIFIER_VENV_DIR} && '
        f'{pip_env_prefix}'
        f'{VERIFIER_VENV_DIR}/bin/pip install --no-cache-dir '
        f'{pip_index_flags}--upgrade pip && '
        f'{pip_env_prefix}'
        f'{VERIFIER_VENV_DIR}/bin/pip install --no-cache-dir '
        f'{pip_index_flags}{ver_pip} && '
        f'chmod -R a+rX /opt/tg2e-task-python {VERIFIER_VENV_DIR}'
    )

    verify_cmd = (
        f"tmux -V && uv --version && /usr/local/bin/python3 -c "
        f"'import numpy, scipy, pandas, openpyxl, xlrd, requests, jsonschema, yaml, dns, Crypto, paramiko, aiosmtpd, pymysql, bs4, lxml, sklearn, statsmodels, matplotlib, seaborn, h5py, netCDF4, pyarrow, tifffile, PIL, networkx, pyreadr, lifelines' && "
        f"{VERIFIER_PYTEST_BIN} --version && "
        f"{VERIFIER_VENV_DIR}/bin/python -c 'import pytest, numpy, scipy, pandas, openpyxl, requests, jsonschema, yaml, bs4, lxml'"
    )
    if include_r:
        verify_cmd += " && Rscript -e 'library(ggplot2); library(dplyr); library(data.table); library(cluster); library(vegan); library(MASS); library(igraph)'"

    tmpl = (
        Template()
        .from_image(BASE_IMAGE)
        .set_user("root")
        .set_workdir("/")
        .run_cmd(
            f"DEBIAN_FRONTEND=noninteractive apt-get update && "
            f"apt-get install -y --no-install-recommends {apt_list} && "
            f"rm -rf /var/lib/apt/lists/*",
            user="root",
        )
        .run_cmd(
            f"pip3 install --break-system-packages {pip_index_flags}uv && "
            'ln -sf "$(command -v uv)" /bin/uv && '
            'ln -sf "$(command -v uvx)" /bin/uvx',
            user="root",
        )
        .run_cmd(setup_python, user="root")
        .run_cmd(install_packages, user="root")
        .run_cmd(verify_cmd, user="root")
    )

    headers = {"X-E2B-Pool": pool} if pool else None
    build_api.TemplateBuildRequestV3 = _patched_req
    try:
        info = asyncio.run(
            AsyncTemplate.build(
                tmpl,
                name=eff_name,
                cpu_count=cpu_count,
                memory_mb=memory_mb,
                api_headers=headers,
                on_build_logs=_log_callback(eff_name),
            )
        )
    finally:
        build_api.TemplateBuildRequestV3 = original_req

    existing: dict[str, Any] = {}
    if out_path.is_file():
        try:
            loaded = json.loads(out_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing = loaded
        except (OSError, json.JSONDecodeError):
            existing = {}

    existing[eff_name] = {
        "template_id": info.template_id,
        "include_r": bool(include_r),
        "pool": pool,
        "verifier_pytest_bin": VERIFIER_PYTEST_BIN,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(existing, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return info
