"""Run an approved NFS paper catalog in an E2B batch controller."""

import argparse
import asyncio
import json
import os
import re
import sys
from pathlib import Path


CAPABILITIES = tuple(f"x5-{number}" for number in range(1, 10))
PAPER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,74}\Z")


async def run_batch(args):
    # Executed as a file by the launcher. Its checkout is the working directory.
    from pipeline_runner.observability.observe import now
    from pipeline_runner.runtime import MAX_STAGE_TIMEOUT
    from pipeline_runner.runtime.checkpoints import atomic_json

    if not 60 <= args.stage_timeout <= MAX_STAGE_TIMEOUT:
        raise ValueError(f"stage_timeout must be 60..{MAX_STAGE_TIMEOUT}")
    workspace = Path(os.environ["X5_CONTROL_WORKSPACE"])
    batch = os.environ["X5_CONTROL_BATCH"]
    batch_dir = Path(os.environ["X5_CONTROL_BATCH_DIR"])
    catalog = json.loads(args.papers.read_text(encoding="utf-8"))["papers"]
    inputs = {}
    for row in catalog:
        paper = row["paper_id"]
        source = row["paper_nfs"]
        digest = row["paper_nfs_sha256"]
        if (not isinstance(paper, str) or not PAPER_ID.fullmatch(paper) or paper in inputs
                or not isinstance(source, str) or not source
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
            raise ValueError("The approved catalog contains an invalid or duplicate paper reference")
        inputs[paper] = (source, digest)
    if not inputs:
        raise ValueError("The approved catalog is empty")
    capabilities = sorted(set(args.capability or CAPABILITIES))
    status_path = batch_dir / "status.json"
    plan = {
        "papers": {paper: list(reference) for paper, reference in inputs.items()},
        "capabilities": capabilities,
        "pool": args.pool,
        "stage_timeout": args.stage_timeout,
        "run_timeout": args.run_timeout,
    }
    if status_path.exists():
        if not args.resume:
            raise ValueError("A batch status already exists; use the same plan with --resume")
        existing = json.loads(status_path.read_text(encoding="utf-8"))
        if existing.get("plan") != plan:
            raise ValueError("Resume requires the original paper catalog, capabilities and pool")
    logs = batch_dir / "logs"
    logs.mkdir(mode=0o700, parents=True, exist_ok=True)
    runs = {
        f"{paper}-{capability}": {
            "paper_id": paper, "capability": capability, "status": "pending",
        }
        for paper in inputs for capability in capabilities
    }
    started_at = now()

    def snapshot():
        atomic_json(status_path, {
            "batch": batch, "started_at": started_at, "updated_at": now(),
            "plan": plan, "runs": runs,
        })

    slots = asyncio.Semaphore(args.concurrency)

    async def run(run_id, row):
        async with slots:
            run_dir = workspace / "intermediates" / batch / run_id
            result = run_dir / "result.json"
            manifest = run_dir / "run.json"
            # Let the runner verify and replay even already terminal handoffs.
            resume = args.resume and manifest.is_file()
            if args.resume and not resume and run_dir.exists():
                row.update(status="error", reason="run_manifest_missing")
                snapshot()
                return
            source, digest = inputs[row["paper_id"]]
            command = [
                sys.executable, "-m", "pipeline_runner", "--approved-input",
                "--workspace", str(workspace), "--batch", batch, "--run-id", run_id,
                "--paper-nfs", source, "--paper-nfs-sha256", digest,
                "--paper-id", row["paper_id"], "--capability", row["capability"],
                "--pool", args.pool, "--sandbox-user", "agent", "--checkpoint-batch", batch,
                "--stage-timeout", str(args.stage_timeout),
                "--run-timeout", str(args.run_timeout),
            ]
            if resume:
                command.append("--resume")
            row.update(status="running", started_at=now())
            snapshot()
            with (logs / f"{run_id}.log").open("ab") as stream:
                process = await asyncio.create_subprocess_exec(
                    *command, stdout=stream, stderr=asyncio.subprocess.STDOUT,
                )
                code = await process.wait()
            if not result.is_file():
                row.update(status="error", reason="runner_did_not_write_result")
            else:
                payload = json.loads(result.read_text(encoding="utf-8"))
                status = {0: "passed", 1: "failed"}.get(code, "error")
                reason = payload.get("reason") if payload.get("status") == status else "runner_exit_mismatch"
                row.update(status=status if reason != "runner_exit_mismatch" else "error", reason=reason)
            row.update(finished_at=now(), exit_code=code)
            snapshot()

    snapshot()
    await asyncio.gather(*(run(run_id, row) for run_id, row in runs.items()))
    return 2 if any(row["status"] == "error" for row in runs.values()) else 0


def main():
    # Also supports invocation by absolute file path from the launcher's cwd.
    if not __package__:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from pipeline_runner.runtime import MAX_STAGE_TIMEOUT

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--papers", required=True, type=Path, help="Approved NFS JSON catalog")
    parser.add_argument("--approved-input", required=True, action="store_true")
    parser.add_argument("--capability", action="append", choices=CAPABILITIES)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--stage-timeout", type=int, default=MAX_STAGE_TIMEOUT,
                        help=f"Per-authoring-stage deadline for each runner child (60..{MAX_STAGE_TIMEOUT} s)")
    parser.add_argument("--run-timeout", type=int, default=43200,
                        help="Whole paper x capability deadline for each runner child")
    parser.add_argument("--pool", choices=["pilot", "production"],
                        default=os.environ.get("X5_CONTROL_POOL", "pilot"))
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if args.concurrency < 1:
        parser.error("--concurrency must be positive")
    if not 60 <= args.stage_timeout <= MAX_STAGE_TIMEOUT:
        parser.error(f"--stage-timeout must be 60..{MAX_STAGE_TIMEOUT}")
    try:
        return asyncio.run(run_batch(args))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
