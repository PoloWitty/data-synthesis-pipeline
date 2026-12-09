"""Build the X5 control template used by the E2B batch controller.

The worker template only carries Python 3.11, while Harbor 0.26.0 requires
Python 3.12. The E2B build service cannot reach GitHub, so this builder packages
the controller host's Python 3.12 prefix (binary, stdlib and shared libraries,
without site-packages) and installs Harbor and the runner dependencies from
PyPI inside the template.

    python -m pipeline_runner.build_control_template \
      --base-template "$X5_E2B_TEMPLATE_ID" --name x5-control

The resulting template is registered in the pool selected by the build API
(currently production). Build and run the controller with the same pool.
"""

import argparse
import asyncio
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

import e2b.template_async.build_api as build_api
from e2b import AsyncTemplate
from e2b.api.client.models import TemplateBuildRequestV3
from e2b.template.logger import LogEntry

from .runtime.env_file import load_env_file

DEFAULT_DISK_MB = 12288
REQUIREMENTS = "pipeline_runner/requirements.txt"
CONTROL_PYTHON = "/opt/python312"
CONTROL_VENV_PYTHON = "/opt/x5-python"
CONTROL_ROOT = "/workspace/analysis_pipeline"


def request_disk_size(mb):
    """Send diskSizeMB even though the SDK's build model omits it."""
    original = TemplateBuildRequestV3

    def request(**kwargs):
        body = original(**kwargs)
        body.additional_properties = {"diskSizeMB": mb}
        return body

    build_api.TemplateBuildRequestV3 = request


def log(entry: LogEntry):
    print(f"[{entry.level}] {entry.message}", flush=True)


def prepare_repo(repo, context):
    archive = context / "repo.tar.gz"
    paths = ["pipeline_runner"]
    for optional in ("pipeline-skills", "task-cases"):
        if (repo / optional).exists():
            paths.append(optional)
    subprocess.run(
        ["tar", "--exclude=__pycache__", "--exclude=*.pyc",
         "-czf", str(archive), "--transform", "s,^,analysis_pipeline/,",
         *paths],
        cwd=repo, check=True,
    )
    print(f"repo archive {archive.stat().st_size} bytes", flush=True)


def prepare_python(prefix, context):
    """Package Python and stdlib, but not site-packages or pip.

    ensurepip installs a consistent pip inside the template. Bundling the
    host's pip as well makes ensurepip overwrite only part of it and leaves a
    broken pip (for example, a missing open_rich_spinner).
    """
    archive = context / "python312.tar.gz"
    stdlib = prefix / "lib" / "python3.12"
    if not (prefix / "bin" / "python3.12").is_file() or not stdlib.is_dir():
        raise SystemExit(f"Python 3.12 prefix not found under {prefix}")
    skip = {"site-packages", "__pycache__", "test", "idlelib", "tkinter", "turtledemo"}

    def std_filter(info):
        if any(part in skip for part in Path(info.name).parts):
            return None
        if info.name.endswith((".pyc", ".pyo")):
            return None
        return info

    with tarfile.open(archive, "w:gz", compresslevel=3) as tar:
        tar.add(prefix / "bin" / "python3.12", "bin/python3.12")
        tar.add(stdlib, "lib/python3.12", filter=std_filter)
        for path in sorted((prefix / "lib").glob("*.so*")):
            if path.is_file():
                tar.add(path, f"lib/{path.name}")
    print(f"python archive {archive.stat().st_size} bytes", flush=True)


def build(args):
    repo = args.repo.resolve()
    context = Path(tempfile.mkdtemp(prefix="x5-control-template-", dir=args.context_dir))
    try:
        prepare_repo(repo, context)
        prepare_python(Path(args.python_prefix).resolve(), context)
        trim = "" if args.no_trim else (
            "rm -rf /opt/claude-code /usr/local/lib/node_modules/npm "
            "/usr/local/lib/node_modules/yarn /usr/local/lib/node_modules/corepack "
            "/usr/share/locale /usr/share/doc /usr/share/man; "
            "for name in numpy pandas scipy matplotlib sklearn statsmodels "
            "openpyxl xlrd odf odfpy pyarrow netCDF4 h5py xarray cftime "
            "shapefile shapely geopandas pyogrio pyproj tifffile rdata pypdf; do "
            "find /usr/local/lib/python3.11/site-packages -maxdepth 1 "
            "\\( -iname \"$name\" -o -iname \"${name}.libs\" -o -iname \"${name}-*.dist-info\" \\) "
            "-exec rm -rf {} +; done; "
            "ldconfig; "
            "rm -rf /root/.cache/pip; "
        )
        template = (
            AsyncTemplate(file_context_path=context)
            .from_template(args.base_template)
            .copy("repo.tar.gz", "/opt/x5-setup/repo.tar.gz", mode=0o644)
            .copy("python312.tar.gz", "/opt/x5-setup/python312.tar.gz", mode=0o644)
            .run_cmd(
                "set -eu; mkdir -p /opt/x5-setup /opt/python312 /workspace; "
                "tar -xzf /opt/x5-setup/python312.tar.gz -C /opt/python312; "
                "tar -xzf /opt/x5-setup/repo.tar.gz -C /workspace; "
                "rm -f /opt/x5-setup/*.tar.gz; "
                "test -x /opt/python312/bin/python3.12; "
                f"test -f {CONTROL_ROOT}/{REQUIREMENTS}",
                user="root",
            )
            .run_cmd(
                "set -eu; "
                f"command -v patch >/dev/null || (apt-get update && "
                "apt-get install -y --no-install-recommends patch && rm -rf /var/lib/apt/lists/*); "
                f"command -v mount.nfs >/dev/null || (apt-get update && "
                "apt-get install -y --no-install-recommends nfs-common && rm -rf /var/lib/apt/lists/*); "
                "command -v awk >/dev/null || (apt-get update && "
                "apt-get install -y --no-install-recommends mawk && rm -rf /var/lib/apt/lists/*)",
                user="root",
            )
            .run_cmd(
                "set -eu; export LD_LIBRARY_PATH=/opt/python312/lib; "
                "/opt/python312/bin/python3.12 --version; "
                "/opt/python312/bin/python3.12 -m ensurepip --upgrade; "
                "/opt/python312/bin/python3.12 -m pip install --no-cache-dir "
                f"-r {CONTROL_ROOT}/{REQUIREMENTS}",
                user="root",
            )
            .run_cmd(
                "set -eu; site=$(LD_LIBRARY_PATH=/opt/python312/lib "
                "/opt/python312/bin/python3.12 -c 'from importlib.metadata import distribution; "
                "d=distribution(\"harbor\"); assert d.version==\"0.26.0\", d.version; "
                "print(d.locate_file(\"\"))'); "
                "patch --batch --forward -d \"$site\" -p1 "
                f"< {CONTROL_ROOT}/pipeline_runner/patches/"
                "harbor-0.26.0-claude-cost-fallback.patch",
                user="root",
            )
            .run_cmd(
                "set -eu; "
                "printf '%s\\n' '#!/bin/sh' "
                "'export LD_LIBRARY_PATH=/opt/python312/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}' "
                f"'exec {CONTROL_PYTHON}/bin/python3.12 \"$@\"' > {CONTROL_VENV_PYTHON}; "
                f"chmod 0755 {CONTROL_VENV_PYTHON}; "
                f"chown -R user:user {CONTROL_ROOT}; "
                f"chmod -R a+rX {CONTROL_PYTHON} {CONTROL_ROOT}; "
                "mkdir -p /mnt/x5-nfs; chown user:user /mnt/x5-nfs; "
                "ldconfig || true; "
                + trim,
                user="root",
            )
            .run_cmd(
                "set -eu; "
                f"cd {CONTROL_ROOT}; PYTHONDONTWRITEBYTECODE=1 {CONTROL_VENV_PYTHON} -c "
                "'import harbor, e2b, pipeline_runner; "
                "from importlib.metadata import version; "
                "print(\"harbor\", version(\"harbor\"), \"e2b\", version(\"e2b\"))'; "
                "command -v mount.nfs flock tar patch curl; "
                f"{CONTROL_VENV_PYTHON} -m pipeline_runner --help >/dev/null; "
                "df -h / | tail -1",
                user="user",
            )
        )
        return asyncio.run(AsyncTemplate.build(
            template, args.name, cpu_count=args.cpu, memory_mb=args.memory,
            on_build_logs=log,
        ))
    finally:
        if args.keep_context:
            print(f"build context kept at {context}", flush=True)
        else:
            shutil.rmtree(context, ignore_errors=True)


def cli(argv=None):
    load_env_file(Path.cwd() / ".env", override=False)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path.cwd())
    parser.add_argument("--base-template", default=os.environ.get("X5_E2B_TEMPLATE_ID"))
    parser.add_argument("--name", default="x5-control")
    parser.add_argument("--python-prefix", default=sys.prefix)
    parser.add_argument("--cpu", type=int, default=2)
    parser.add_argument("--memory", type=int, default=4096)
    parser.add_argument("--disk-mb", type=int, default=DEFAULT_DISK_MB)
    parser.add_argument("--context-dir", default=None)
    parser.add_argument("--keep-context", action="store_true")
    parser.add_argument("--no-trim", action="store_true",
                        help="keep worker-only Claude Code and analysis packages")
    args = parser.parse_args(argv)
    load_env_file(args.repo / ".env", override=False)
    if not os.environ.get("E2B_API_KEY"):
        parser.error("E2B_API_KEY missing; configure it in your environment or .env")
    if not args.base_template:
        parser.error("Set --base-template (or X5_E2B_TEMPLATE_ID) to a template you can access")
    request_disk_size(args.disk_mb)
    info = build(args)
    print(f"template_id={info.template_id} alias={info.alias} build={info.build_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(cli())
