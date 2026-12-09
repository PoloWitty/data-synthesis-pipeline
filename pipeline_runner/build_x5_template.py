"""Build the E2B template the X5 runner expects.

Supply an accessible base template with Node, Python, GNU tar and Bash. The
build creates a separate ``agent`` account with no sudo access because E2B
can restore passwordless sudo for its default ``user`` account. Select the
separate account with ``--sandbox-user agent`` when running the pipeline.

E2B's build service cannot reach the npm registry, so this script uploads a
Claude Code package that was already fetched on the control host:

    npm install --prefix .local/claude-code \
      @anthropic-ai/claude-code@2.1.330

Then run:

    python -m pipeline_runner.build_x5_template --base-template YOUR_BASE_TEMPLATE

The build itself runs in E2B's build service; no local Docker is needed.
"""

import argparse
import asyncio
import json
import os
import shlex
from datetime import UTC, datetime
from pathlib import Path

from e2b import AsyncTemplate
from e2b.template.logger import LogEntry

from .backends.egress import RELAY_DIR, RELAY_SCRIPT, RELAY_USER
from .backends.model_pricing import DEFAULT_PRICES, managed_settings_for
from .runtime import AGENT_CPUS, AGENT_MEMORY_MB, AGENT_STORAGE_MB
from .runtime.env_file import load_env_file

SCIENTIFIC_READER_PACKAGES = (
    "pandas", "openpyxl", "xlrd", "odfpy", "pyarrow",
    "netCDF4", "h5py", "xarray", "cftime",
    "numpy", "scipy", "tifffile", "pyshp", "shapely", "geopandas",
    "rdata", "pypdf",
)
CORE_ANALYSIS_PACKAGES = ("numpy", "pandas", "scipy", "matplotlib", "scikit-learn", "statsmodels")
ANALYSIS_PACKAGES = " ".join(dict.fromkeys((*CORE_ANALYSIS_PACKAGES, *SCIENTIFIC_READER_PACKAGES)))
SCIENTIFIC_READER_IMPORTS = (
    "numpy", "pandas", "scipy", "matplotlib", "sklearn", "statsmodels",
    "openpyxl", "xlrd", "odf", "pyarrow",
    "netCDF4", "h5py", "xarray", "cftime",
    "shapefile", "shapely", "geopandas", "tifffile",
    "rdata", "pypdf",
)
PACKAGE_INSTALL_BATCHES = (
    "numpy pandas scipy matplotlib scikit-learn statsmodels",
    "openpyxl xlrd odfpy pyarrow netCDF4 h5py xarray cftime",
    "tifffile pyshp shapely geopandas rdata pypdf",
)
DEFAULT_CLAUDE_DIR = Path(".local/claude-code")


def log(entry: LogEntry):
    print(f"[{entry.level}] {entry.message}", flush=True)


async def build(name, cpu, memory, disk_mb, claude_dir, *, base_template, pool="pilot"):
    src = "node_modules/@anthropic-ai/claude-code"
    template = (
        AsyncTemplate(file_context_path=claude_dir)
        .from_template(base_template)
        # Vendor Claude Code from the control host; the build service has no
        # npm access.
        .copy(src, "/opt/claude-code", mode=0o755)
        .run_cmd(
            "ln -sf /opt/claude-code/bin/claude.exe /usr/local/bin/claude && "
            "claude --version",
            user="root",
        )
        # Baked default for manual runs. The runner rewrites this file at
        # sandbox creation with the peak/off-peak rate for that moment.
        .run_cmd(
            "mkdir -p /etc/claude-code && printf '%s' '"
            + json.dumps(
                managed_settings_for(DEFAULT_PRICES, datetime(2026, 1, 3, 12, 0, tzinfo=UTC)),
                separators=(",", ":"),
            )
            + "' > /etc/claude-code/managed-settings.json && "
            "chmod 755 /etc/claude-code && "
            "chmod 644 /etc/claude-code/managed-settings.json",
            user="root",
        )
        # Free builder disk space before installing the scientific Python stack.
        .run_cmd(
            "rm -rf /usr/share/locale /usr/share/doc /usr/share/man "
            "/usr/local/lib/node_modules/npm /usr/local/lib/node_modules/yarn "
            "/usr/local/lib/node_modules/corepack",
            user="root",
        )
        # Analysis stacks used by stage agents and verifier regressions. The
        # stage sandbox has no public PyPI egress, so bake them in. Install in
        # batches with --no-compile and clean /tmp between batches to keep peak
        # disk usage within the E2B builder rootfs.
        .run_cmd(
            "set -eu; "
            + " && ".join(
                f"python3 -m pip install --break-system-packages --no-cache-dir --no-compile {batch} "
                "&& rm -rf /tmp/pip-* /root/.cache/pip"
                for batch in PACKAGE_INSTALL_BATCHES
            )
            + " && python3 -c "
            + shlex.quote("import " + ", ".join(SCIENTIFIC_READER_IMPORTS)),
            user="root",
        )
        # A non-root account without sudo. E2B's image configuration always
        # restores passwordless sudo for its own ``user`` account, so the
        # runner must not use that account.
        .run_cmd(
            "useradd --create-home --shell /bin/bash agent",
            user="root",
        )
        .run_cmd(
            "if ! command -v nft >/dev/null; then "
            "apt-get update && apt-get install -y --no-install-recommends nftables "
            "&& rm -rf /var/lib/apt/lists/* || exit 1; fi; "
            f"useradd --system --user-group --no-create-home --shell /usr/sbin/nologin {RELAY_USER}",
            user="root",
        )
        .run_cmd(
            f"install -d -m 0755 {RELAY_DIR} && "
            f"printf %s {shlex.quote(RELAY_SCRIPT.read_text())} > {RELAY_DIR}/relay.py && "
            f"chmod 0644 {RELAY_DIR}/relay.py",
            user="root",
        )
        # Harbor's verifier writes /logs/verifier/reward.txt. The stage sandbox
        # has no Harbor runtime, so provide the directory for local regression
        # runs; ownership stays with the non-root stage user.
        .run_cmd(
            "mkdir -p /logs/verifier /logs/artifacts && chown -R agent:agent /logs",
            user="root",
        )
        # Keep the base image small before E2B provisions workspace storage.
        .run_cmd(
            "find /usr/local/lib/python3.11/site-packages -name __pycache__ "
            "-type d -prune -exec rm -rf {} + && "
            "find /usr/local/lib/python3.11/site-packages -name '*.pyc' -delete",
            user="root",
        )
        .run_cmd(
            "command -v claude && claude --version && "
            "test \"$(id -u)\" -ne 0 && ! sudo -n true",
            user="agent",
        )
    )
    info = await AsyncTemplate.build(
        template, name, cpu_count=cpu, memory_mb=memory, min_free_disk_mb=disk_mb,
        api_headers={"X-E2B-Pool": pool}, on_build_logs=log,
    )
    print(f"template_id={info.template_id} alias={info.alias} build={info.build_id}")
    return info


def cli():
    load_env_file(Path.cwd() / ".env", override=False)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default="x5-claude-code")
    parser.add_argument("--cpu", type=int, default=AGENT_CPUS)
    parser.add_argument("--memory", type=int, default=AGENT_MEMORY_MB)
    parser.add_argument("--disk-mb", type=int, default=AGENT_STORAGE_MB,
                        help="Minimum free disk space to request from E2B, in MiB")
    parser.add_argument("--pool", choices=("pilot", "production"), default="pilot")
    parser.add_argument("--claude-dir", type=Path, default=DEFAULT_CLAUDE_DIR)
    parser.add_argument("--base-template", default=os.environ.get("X5_TEMPLATE_BASE"))
    args = parser.parse_args()
    if not os.environ.get("E2B_API_KEY"):
        parser.error("Configure E2B_API_KEY before building")
    if not args.base_template:
        parser.error("Set --base-template (or X5_TEMPLATE_BASE) to a template you can access")
    package = args.claude_dir / "node_modules" / "@anthropic-ai" / "claude-code"
    if not (package / "bin" / "claude.exe").is_file():
        parser.error(f"Claude Code package not found under {args.claude_dir}")
    claude_dir = args.claude_dir.resolve()
    os.chdir(claude_dir)
    asyncio.run(build(
        args.name, args.cpu, args.memory, args.disk_mb, claude_dir,
        base_template=args.base_template, pool=args.pool,
    ))


if __name__ == "__main__":
    cli()
