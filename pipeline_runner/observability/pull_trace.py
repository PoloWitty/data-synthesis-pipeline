"""Mirror one archived Harbor trial from NFS to the local read-only viewer."""

import argparse
import asyncio
import json
import shlex
from pathlib import Path, PurePosixPath

from ..backends.handoff_nfs import MOUNT_OPTIONS, NFS_SOURCE
from ..controller import (
    ControlError, LAUNCH, NAME, _atomic_write, _load_state, _path, _private_dir, _state_path, _under,
)
from ..runtime.env_file import load_env_file

MOUNT = "/mnt/x5-trace-read"
TRACE_LIMIT = 64 * 1024 * 1024
METADATA_LIMIT = 2 * 1024 * 1024


async def pull_trial(workspace, batch, run_id, trial):
    if not LAUNCH.fullmatch(run_id) or not NAME.fullmatch(trial):
        raise ControlError("Invalid Harbor run ID or trial name")
    workspace = workspace.expanduser().absolute()
    state = _load_state(_state_path(workspace, batch), batch)
    if state is None or state["pool"] not in ("pilot", "production"):
        raise ControlError("No controller record for this batch")
    handoff = _path(state["handoff_nfs_root"], "handoff root")
    remote = _path(state["remote_workspace"], "remote workspace")
    if not _under(remote, handoff):
        raise ControlError("The remote workspace is outside the project export")
    relative = PurePosixPath(remote).relative_to(handoff)
    jobs = PurePosixPath("intermediates", batch, "observability", "jobs")
    target = _private_dir(_private_dir(workspace / jobs.parent) / "jobs")
    remote_job = PurePosixPath(MOUNT) / relative / jobs / run_id
    files = [
        f"{trial}/agent/trajectory.json",
        f"{trial}/config.json",
        f"{trial}/result.json",
        "config.json",
        "result.json",
    ]
    command = [
        f"install -d -m 0755 {MOUNT}",
        f"timeout -k 5 45 mount -t nfs -o ro,{MOUNT_OPTIONS} {NFS_SOURCE} {MOUNT}",
        f'test "$(findmnt -rn -o SOURCE -M {MOUNT})" = {NFS_SOURCE}',
    ]
    from e2b import AsyncSandbox
    from ..backends.scratch_nfs import NFS_SERVER

    sandbox = await AsyncSandbox.create(
        template=state["template"], timeout=300, secure=True,
        api_headers={"X-E2B-Pool": state["pool"]},
        network={"allow_out": [NFS_SERVER], "deny_out": ["0.0.0.0/0"], "allow_public_traffic": False},
        metadata={"x5.role": "trace-reader", "x5.batch": batch},
    )
    try:
        await sandbox.commands.run("set -eu; " + "; ".join(command), user="root", timeout=60)
        collected = []
        for name in files:
            path = str(remote_job / name)
            quoted = shlex.quote(path)
            await sandbox.commands.run(
                f'test "$(realpath -e -- {quoted})" = {quoted} && test -f {quoted}',
                user=state["sandbox_user"], timeout=20,
            )
            limit = TRACE_LIMIT if name.endswith("/trajectory.json") else METADATA_LIMIT
            payload = bytearray()
            async with await sandbox.files.read(path, format="stream", user=state["sandbox_user"]) as stream:
                async for chunk in stream:
                    if len(payload) + len(chunk) > limit:
                        raise ControlError("Archived Harbor file exceeds the on-demand read limit")
                    payload.extend(chunk)
            if not isinstance(json.loads(payload), dict):
                raise ControlError("Archived Harbor file is not a JSON object")
            collected.append((name, payload))
        job = _private_dir(target / run_id)
        _private_dir(job / trial)
        for name, payload in collected:
            _atomic_write(job / name, payload)
    finally:
        await sandbox.kill()
    return f"/jobs/{run_id}/trials/{trial}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True, help="Local launcher workspace")
    parser.add_argument("--batch", required=True)
    parser.add_argument("--run-id", required=True, help="32-character run ID shown in the dashboard")
    parser.add_argument("--trial", required=True, help="Execution ID, for example 02-task-construction")
    args = parser.parse_args()
    load_env_file(Path.cwd() / ".env", override=False)
    try:
        print(asyncio.run(pull_trial(args.workspace, args.batch, args.run_id, args.trial)))
    except ControlError as exc:
        parser.error(str(exc))
    except Exception as exc:
        parser.error(f"Could not fetch the archived trial ({type(exc).__name__})")


if __name__ == "__main__":
    main()
