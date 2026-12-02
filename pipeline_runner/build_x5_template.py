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
from datetime import UTC, datetime
from pathlib import Path

import e2b.template_async.build_api as build_api
from e2b import AsyncTemplate
from e2b.api.client.models import TemplateBuildRequestV3
from e2b.template.logger import LogEntry

from .backends.egress import RELAY_USER
from .backends.model_pricing import DEFAULT_PRICES, managed_settings_for
from .runtime.env_file import load_env_file

ANALYSIS_PACKAGES = "numpy pandas scipy matplotlib scikit-learn statsmodels"
DEFAULT_CLAUDE_DIR = Path(".local/claude-code")


def log(entry: LogEntry):
    print(f"[{entry.level}] {entry.message}", flush=True)


def request_disk_size(mb):
    """Send diskSizeMB even though the SDK's build model omits it."""
    original = TemplateBuildRequestV3

    def request(**kwargs):
        body = original(**kwargs)
        body.additional_properties = {"diskSizeMB": mb}
        return body

    build_api.TemplateBuildRequestV3 = request


async def build(name, cpu, memory, disk_mb, claude_dir, *, base_template):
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
        # Analysis stacks used by stage agents and verifier regressions. The
        # stage sandbox has no public PyPI egress, so bake them in.
        .run_cmd(
            "python3 -m pip install --break-system-packages --no-cache-dir "
            + ANALYSIS_PACKAGES,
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
        # Harbor's verifier writes /logs/verifier/reward.txt. The stage sandbox
        # has no Harbor runtime, so provide the directory for local regression
        # runs; ownership stays with the non-root stage user.
        .run_cmd(
            "mkdir -p /logs/verifier /logs/artifacts && chown -R agent:agent /logs",
            user="root",
        )
        # The base image ships only 2.9 GB of disk; reclaim non-essential
        # documentation, package-manager caches and Python bytecode so the
        # paper and stage workspaces have headroom.
        .run_cmd(
            "rm -rf /usr/share/locale /usr/share/doc /usr/share/man "
            "/usr/local/lib/node_modules/npm /usr/local/lib/node_modules/yarn "
            "/usr/local/lib/node_modules/corepack && "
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
        template, name, cpu_count=cpu, memory_mb=memory, on_build_logs=log,
    )
    print(f"template_id={info.template_id} alias={info.alias} build={info.build_id}")
    return info


def cli():
    load_env_file(Path.cwd() / ".env", override=True)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default="x5-claude-code")
    parser.add_argument("--cpu", type=int, default=2)
    parser.add_argument("--memory", type=int, default=2048)
    parser.add_argument("--disk-mb", type=int, default=8192)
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
    request_disk_size(args.disk_mb)
    asyncio.run(build(
        args.name, args.cpu, args.memory, args.disk_mb, claude_dir,
        base_template=args.base_template,
    ))


if __name__ == "__main__":
    cli()
