"""Credential-free E2B control sandbox template builder for typedgraph2env."""

from __future__ import annotations

import asyncio
import os
import shlex
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path
from typing import Any

from typedgraph2env.runtime.config import DEFAULT_CA_BUNDLE

DEFAULT_BASE_TEMPLATE = os.environ.get("TG2E_CONTROL_BASE_TEMPLATE", "").strip()
DEFAULT_DISK_MB = 12288
DEFAULT_CONCURRENCY = 10
CONTROL_CPU_COUNT = 6
CONTROL_MEMORY_BASE_MB = 3 * 1024
CONTROL_MEMORY_UNIT_MB = 200
CONTROL_MEMORY_CALIBRATION_FACTOR = 2
CONTROL_MEMORY_PER_WORKER_MB = (1 + CONTROL_MEMORY_CALIBRATION_FACTOR) * CONTROL_MEMORY_UNIT_MB
CONTROL_ROOT = "/workspace/typedgraph2env"
CONTROL_PYTHON = "/opt/tg2e-python312"
CONTROL_BIN_PYTHON = "/opt/tg2e-python"
CONTROL_BIN_HARBOR = "/usr/local/bin/harbor"
CONTROL_PYPI_INDEX = os.environ.get("TG2E_PYPI_INDEX_URL", "").strip()
CONTROL_PYPI_HOST = os.environ.get("TG2E_PYPI_TRUSTED_HOST", "").strip()
CONTROL_PIP_PACKAGES: tuple[str, ...] = (
    "harbor==0.26.0",
    "e2b==2.64.0",
    "dockerfile-parse>=2.0.1",
)

_SKIP_PARTS = frozenset({".git", "__pycache__", ".pytest_cache", ".mypy_cache", "runs", "data"})
_SKIP_NAMES = frozenset({".env", ".env.local", "id_rsa", "id_ed25519"})


def control_resources(concurrency: int) -> tuple[int, int]:
    """Control sandbox sizing rule: 6 vCPU and 3072 + 600 * concurrency MiB memory."""
    if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
        raise ValueError("concurrency must be a positive integer")
    return CONTROL_CPU_COUNT, CONTROL_MEMORY_BASE_MB + CONTROL_MEMORY_PER_WORKER_MB * concurrency


def prepare_repo_archive(repo_root: Path, out_tar: Path) -> int:
    """Pack typedgraph2env source & metadata into a credential-free tar.gz archive."""
    repo_root = Path(repo_root).resolve()
    out_tar = Path(out_tar)
    out_tar.parent.mkdir(parents=True, exist_ok=True)
    include_paths = [
        "typedgraph2env",
        "pyproject.toml",
    ]

    def _filter(info: tarfile.TarInfo) -> tarfile.TarInfo | None:
        parts = Path(info.name).parts
        if any(p in _SKIP_PARTS for p in parts):
            return None
        if info.name.endswith((".pyc", ".pyo")):
            return None
        if Path(info.name).name in _SKIP_NAMES:
            return None
        if info.issym() or info.islnk():
            return None
        return info

    with tarfile.open(out_tar, "w:gz", compresslevel=3) as tar:
        for rel in include_paths:
            src = repo_root / rel
            if src.exists() and not src.is_symlink():
                tar.add(src, arcname=rel, filter=_filter)
    return int(out_tar.stat().st_size)


def prepare_python_archive(python_prefix: Path, out_tar: Path) -> int:
    """Package Python 3.12 binary + stdlib without site-packages."""
    prefix = Path(python_prefix).resolve()
    py_bin = prefix / "bin" / "python3.12"
    stdlib = prefix / "lib" / "python3.12"
    if not py_bin.is_file() or not stdlib.is_dir():
        raise FileNotFoundError(f"Python 3.12 prefix not found under {prefix}")
    skip = {"site-packages", "__pycache__", "test", "idlelib", "tkinter", "turtledemo"}

    def _filter(info: tarfile.TarInfo) -> tarfile.TarInfo | None:
        if any(part in skip for part in Path(info.name).parts):
            return None
        if info.name.endswith((".pyc", ".pyo")):
            return None
        return info

    out_tar = Path(out_tar)
    out_tar.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(out_tar, "w:gz", compresslevel=3) as tar:
        tar.add(py_bin, "bin/python3.12")
        tar.add(stdlib, "lib/python3.12", filter=_filter)
        for so in sorted((prefix / "lib").glob("*.so*")):
            if so.is_file():
                tar.add(so, f"lib/{so.name}")
    return int(out_tar.stat().st_size)


def build_control_template(
    *,
    repo_root: Path,
    name: str = "tg2e-control",
    base_template: str = DEFAULT_BASE_TEMPLATE,
    pool: str = "production",
    concurrency: int = DEFAULT_CONCURRENCY,
    disk_mb: int = DEFAULT_DISK_MB,
    python_prefix: Path | None = None,
    keep_context: bool = False,
) -> Any:
    """Build the credential-free control template via E2B AsyncTemplate (lazy import)."""
    from e2b import AsyncTemplate
    import e2b.template_async.build_api as build_api
    from e2b.api.client.models import TemplateBuildRequestV3

    eff_base = (base_template or DEFAULT_BASE_TEMPLATE).strip()
    if not eff_base:
        raise ValueError(
            "Set --base-template or TG2E_CONTROL_BASE_TEMPLATE to an accessible E2B template ID"
        )
    cpu, mem = control_resources(concurrency)
    original_req = TemplateBuildRequestV3

    def _patched_req(**kwargs: Any) -> Any:
        body = original_req(**kwargs)
        body.additional_properties = {"diskSizeMB": int(disk_mb)}
        return body

    build_api.TemplateBuildRequestV3 = _patched_req
    def _log_entry(entry: Any) -> None:
        lvl = getattr(entry, "level", "info")
        msg = getattr(entry, "message", str(entry))
        print(f"[tg2e-control-build:{lvl}] {msg}", flush=True)

    context = Path(tempfile.mkdtemp(prefix="tg2e-control-tpl-"))
    try:
        prepare_repo_archive(repo_root, context / "repo.tar.gz")
        py_prefix = Path(python_prefix) if python_prefix else Path(sys.prefix)
        has_py312 = (py_prefix / "bin" / "python3.12").is_file()
        tpl = (
            AsyncTemplate(file_context_path=context)
            .from_template(eff_base)
            .copy("repo.tar.gz", "/opt/tg2e-setup/repo.tar.gz", mode=0o644)
        )
        if has_py312:
            prepare_python_archive(py_prefix, context / "python312.tar.gz")
            tpl = tpl.copy("python312.tar.gz", "/opt/tg2e-setup/python312.tar.gz", mode=0o644)

        ca_dst = "/etc/ssl/certs/tg2e-ca-bundle.pem"
        ca_env = os.environ.get("TG2E_CA_BUNDLE", "").strip() or os.environ.get("SSL_CERT_FILE", "").strip()
        ca_src = DEFAULT_CA_BUNDLE if (str(DEFAULT_CA_BUNDLE) and DEFAULT_CA_BUNDLE.is_file()) else (Path(ca_env) if ca_env else None)
        has_ca = ca_src is not None and ca_src.is_file()
        if has_ca:
            shutil.copy2(ca_src, context / "ca-bundle.pem")
            tpl = tpl.copy("ca-bundle.pem", ca_dst, mode=0o644)
        ssl_default = ca_dst if has_ca else "/etc/ssl/certs/ca-certificates.crt"

        pip_env_parts: list[str] = []
        if CONTROL_PYPI_INDEX:
            pip_env_parts.append(f"PIP_INDEX_URL={shlex.quote(CONTROL_PYPI_INDEX)}")
        if CONTROL_PYPI_HOST:
            pip_env_parts.append(f"PIP_TRUSTED_HOST={shlex.quote(CONTROL_PYPI_HOST)}")
        pip_env_prefix = (" ".join(pip_env_parts) + " ") if pip_env_parts else ""

        pip_pkgs = " ".join(CONTROL_PIP_PACKAGES)
        if has_py312:
            extract_py = (
                f"mkdir -p {CONTROL_PYTHON}; tar -xzf /opt/tg2e-setup/python312.tar.gz -C {CONTROL_PYTHON}; "
                f"LD_LIBRARY_PATH={CONTROL_PYTHON}/lib {CONTROL_PYTHON}/bin/python3.12 -m ensurepip --upgrade; "
                f"LD_LIBRARY_PATH={CONTROL_PYTHON}/lib SSL_CERT_FILE={ssl_default} {pip_env_prefix}"
                f"{CONTROL_PYTHON}/bin/python3.12 -m pip install --no-cache-dir {pip_pkgs}; "
                f"printf '%s\\n' '#!/bin/sh' "
                f"'export LD_LIBRARY_PATH={CONTROL_PYTHON}/lib${{LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}}' "
                f"'if [ -z \"${{SSL_CERT_FILE:-}}\" ] && [ -f {ssl_default} ]; then export SSL_CERT_FILE={ssl_default}; fi' "
                f"'exec {CONTROL_PYTHON}/bin/python3.12 \"$@\"' > {CONTROL_BIN_PYTHON}; "
                f"chmod 0755 {CONTROL_BIN_PYTHON}; "
                f"printf '%s\\n' '#!/bin/sh' "
                f"'export LD_LIBRARY_PATH={CONTROL_PYTHON}/lib${{LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}}' "
                f"'if [ -z \"${{SSL_CERT_FILE:-}}\" ] && [ -f {ssl_default} ]; then export SSL_CERT_FILE={ssl_default}; fi' "
                f"'exec {CONTROL_PYTHON}/bin/harbor \"$@\"' > {CONTROL_BIN_HARBOR}; "
                f"chmod 0755 {CONTROL_BIN_HARBOR}; "
            )
        else:
            extract_py = (
                f"ln -sf $(command -v python3) {CONTROL_BIN_PYTHON}; "
                f"{pip_env_prefix}"
                f"python3 -m pip install --no-cache-dir {pip_pkgs}; "
            )
        tpl = (
            tpl.run_cmd(
                "set -eu; "
                "command -v mount.nfs >/dev/null || (apt-get update && apt-get install -y --no-install-recommends nfs-common && rm -rf /var/lib/apt/lists/*); "
                f"mkdir -p /opt/tg2e-setup {CONTROL_ROOT}; "
                f"tar -xzf /opt/tg2e-setup/repo.tar.gz -C {CONTROL_ROOT}; "
                + extract_py
                + "rm -f /opt/tg2e-setup/*.tar.gz; "
                f"mkdir -p /mnt/tg2e-nfs; chown -R user:user {CONTROL_ROOT} /mnt/tg2e-nfs; "
                f"chmod -R a+rX {CONTROL_PYTHON} {CONTROL_ROOT} 2>/dev/null || chmod -R a+rX {CONTROL_ROOT}",
                user="root",
            )
            .run_cmd(
                f"set -eu; cd {CONTROL_ROOT}; "
                f"{CONTROL_BIN_PYTHON} -c 'import e2b, harbor, yaml, dockerfile_parse, pydantic, typedgraph2env, typedgraph2env.runtime.harbor_e2b_env'; "
                f"{CONTROL_BIN_PYTHON} -m typedgraph2env check-compiler >/dev/null; "
                "command -v mount.nfs flock tar curl harbor; df -h / | tail -1",
                user="user",
            )
        )
        headers = {"X-E2B-Pool": pool} if pool else None
        return asyncio.run(
            AsyncTemplate.build(
                tpl,
                name,
                cpu_count=cpu,
                memory_mb=mem,
                api_headers=headers,
                on_build_logs=_log_entry,
            )
        )
    finally:
        build_api.TemplateBuildRequestV3 = original_req
        if not keep_context:
            shutil.rmtree(context, ignore_errors=True)
