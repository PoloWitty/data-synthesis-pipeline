"""Serve the live dashboard alongside the unmodified Harbor Viewer frontend."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from .observe import DEFAULT_ROOT, STALE_SEC, private_root
from ..runtime.workspace import safe_name

ASSETS = Path(__file__).parent


def managed_root(workspace, batch):
    """Resolve the observability directory of one managed batch."""
    if not safe_name(batch):
        raise ValueError("Invalid batch name")
    workspace = workspace.expanduser().absolute()
    if workspace.is_symlink():
        raise ValueError("Workspace path must not be a symbolic link")
    root = workspace / "intermediates" / batch / "observability"
    if root.is_symlink():
        raise ValueError("Managed observability path must not be a symbolic link")
    if not root.is_dir():
        raise ValueError(f"Batch {batch} has no observability directory under {workspace}")
    return root


def _calibration_report(run_dir: Path, round_no: int) -> dict:
    base = run_dir / "private" / ("calibration" if round_no <= 1 else f"calibration-{round_no}")
    for path in (base / "report.json", base / "calibration" / "report.json"):
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            continue
        if isinstance(report, dict):
            return report
    try:
        cached = json.loads((base / ".calibration.complete.json").read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return {}
    return cached.get("report") if isinstance(cached, dict) and isinstance(cached.get("report"), dict) else {}


def run_stages(batch_dir: Path, run: dict) -> list[dict]:
    """Read the runner's stage log so the board shows every gate, calibration included."""
    paper, capability = run.get("paper_id"), run.get("capability")
    if not isinstance(paper, str) or not isinstance(capability, str):
        return []
    run_dir = batch_dir / f"{paper}-{capability}"
    try:
        events = json.loads((run_dir / "private" / "events.json").read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return []
    rows = []
    for item in events.get("events") or []:
        if not isinstance(item, dict):
            continue
        stage, state = item.get("stage"), item.get("state")
        if not isinstance(stage, str) or not isinstance(state, str):
            continue
        row = {
            "stage": stage,
            "state": state,
            "outer": item.get("outer"),
            "inner": item.get("inner"),
            "calibration_round": item.get("calibration_round"),
            "sandbox": item.get("sandbox"),
        }
        for key in ("origin_run_id", "origin_execution", "origin_trial", "trace_status"):
            if isinstance(item.get(key), str):
                row[key] = item[key]
        if isinstance(item.get("duration_sec"), (int, float)):
            row["duration_sec"] = item["duration_sec"]
        if stage == "difficulty-calibration" and isinstance(row["calibration_round"], int):
            report = _calibration_report(run_dir, row["calibration_round"])
            if isinstance(report.get("mean_reward"), (int, float)):
                row["mean_reward"] = report["mean_reward"]
            if isinstance(report.get("reason"), str):
                row["reason"] = report["reason"]
            if isinstance(report.get("rewards"), list):
                row["rewards"] = [value for value in report["rewards"] if isinstance(value, (int, float))]
            if isinstance(report.get("trials"), list):
                row["trials"] = [
                    {key: trial.get(key) for key in ("index", "reward", "valid", "exception_type")}
                    for trial in report["trials"] if isinstance(trial, dict)
                ]
            job = report.get("job")
            if not isinstance(job, dict):
                diagnostics = report.get("diagnostics")
                job = diagnostics.get("job") if isinstance(diagnostics, dict) else None
            if isinstance(job, dict) and isinstance(job.get("seconds"), (int, float)):
                row["duration_sec"] = job["seconds"]
        rows.append(row)
    return rows


def snapshots(root):
    runs = []
    now = datetime.now(UTC)
    state = root / "state"
    for path in state.glob("*.json"):
        try:
            run = json.loads(path.read_text())
            heartbeat = datetime.fromisoformat(run["heartbeat_at"])
            if run["status"] == "running" and (now - heartbeat).total_seconds() > STALE_SEC:
                run["status"] = "runner_stale"
            runs.append(run)
        except (OSError, ValueError, KeyError, TypeError):
            continue
    runs.sort(key=lambda run: (run.get("started_at", ""), run.get("run_id", "")))
    groups = {}
    for run in runs:
        groups.setdefault((run.get("paper_id"), run.get("capability")), []).append(run)
    for group in groups.values():
        for index, run in enumerate(group, 1):
            run["segment_index"] = index
    indexes = {run.get("run_id"): run.get("segment_index") for run in runs}
    for run in runs:
        stages = run_stages(root.parent, run)
        for row in stages:
            origin = indexes.get(row.get("origin_run_id"))
            if isinstance(origin, int):
                row["origin_segment"] = origin
        run["stages"] = stages
    return sorted(runs, key=lambda run: (run.get("started_at", ""), run.get("run_id", "")), reverse=True)


def create_app(root):
    from harbor.viewer import server
    from starlette.middleware.trustedhost import TrustedHostMiddleware
    from starlette.responses import FileResponse, JSONResponse, RedirectResponse

    root = private_root(root)
    app = server.create_app(root / "jobs", static_dir=Path(server.__file__).parent / "static")
    @app.middleware("http")
    async def overlay(request, call_next):
        # The underlying Viewer has job launch/upload/delete APIs. This service
        # only needs its read APIs and should not offer those operations.
        if request.method not in ("GET", "HEAD"):
            return JSONResponse({"detail": "Read-only viewer"}, status_code=405)
        if request.url.path == "/":
            return RedirectResponse("/x5")
        if request.url.path == "/x5":
            return FileResponse(
                ASSETS / "dashboard.html", headers={
                    "Content-Security-Policy": "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'",
                    "Cache-Control": "no-store",
                },
            )
        if request.url.path == "/x5.js":
            return FileResponse(
                ASSETS / "dashboard.js", media_type="text/javascript",
                headers={"Cache-Control": "no-store"},
            )
        if request.url.path == "/api/x5/runs":
            return JSONResponse({"runs": snapshots(root)}, headers={"Cache-Control": "no-store"})
        return await call_next(request)

    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])
    return app


def cli(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, prog="pipeline_runner observe")
    parser.add_argument("--observability-dir", type=Path, default=None,
                        help=f"Standalone observability root (default: {DEFAULT_ROOT})")
    parser.add_argument("--workspace", type=Path,
                        help="Managed agent_workspace root, together with --batch")
    parser.add_argument("--batch",
                        help="Batch name under <workspace>/intermediates")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("port must be 1..65535")
    if args.workspace is not None:
        if args.batch is None:
            parser.error("--workspace requires --batch")
        if args.observability_dir is not None:
            parser.error("--workspace cannot be combined with --observability-dir")
        try:
            root = managed_root(args.workspace, args.batch)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
    elif args.batch is not None:
        parser.error("--batch requires --workspace")
    else:
        root = args.observability_dir or DEFAULT_ROOT
    import uvicorn

    try:
        app = create_app(root)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    uvicorn.run(app, host="127.0.0.1", port=args.port, proxy_headers=False, access_log=False)
    return 0
