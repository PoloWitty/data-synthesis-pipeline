"""Read-only live observability dashboard served alongside Harbor's built-in ATIF Viewer."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from typedgraph2env.runtime.observe import utc_now_iso

from .run_tracker import STALE_SEC, load_run_snapshots
from .sync_traces import MANIFEST_NAME
from .trace_archive import normalize_jobs_root_for_harbor

ASSETS_DIR = Path(__file__).resolve().parent
_CSP_HEADER = "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'"


def _read_json_safe(path: Path) -> dict[str, Any] | None:
    if not path.is_file() or path.is_symlink():
        return None
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else None
    except (OSError, ValueError):
        return None


def _is_watchdog_alert(run: dict[str, Any]) -> bool:
    if run.get("status") == "runner_stale":
        return True
    if run.get("status") == "running":
        for ex in run.get("executions") or ():
            if isinstance(ex, dict) and ex.get("status") == "running" and ex.get("watchdog") == "suspected_stall":
                return True
    return False


def _synthesize_cost_ledger_totals(obs_root: Path, runs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Fallback cost/token aggregation from synced observability artifacts when cost_ledger.json is absent."""
    prompt_tokens = 0
    completion_tokens = 0
    cached_tokens = 0
    fallback_only_tokens = 0
    cost_usd = 0.0

    for run in runs:
        if not isinstance(run, dict):
            continue
        run_id = run.get("run_id")
        if not isinstance(run_id, str) or not run_id or "/" in run_id or "\\" in run_id or ".." in run_id:
            continue

        run_prompt = 0
        run_completion = 0
        run_cached = 0
        run_cost = 0.0

        # Primary source: synced Harbor job result.json stats.
        job_res = _read_json_safe(obs_root / "jobs" / run_id / "result.json")
        stats = job_res.get("stats") if isinstance(job_res, dict) else None
        if isinstance(stats, dict):
            run_prompt = int(stats.get("n_input_tokens") or 0)
            run_completion = int(stats.get("n_output_tokens") or 0)
            run_cached = int(stats.get("n_cache_tokens") or 0)
            run_cost = float(stats.get("cost_usd") or 0.0)

        # Secondary fallback: sum execution_finished events in state/<run_id>.jsonl.
        if run_prompt == 0 and run_completion == 0 and run_cost == 0.0:
            journal_path = obs_root / "state" / f"{run_id}.jsonl"
            if journal_path.is_file() and not journal_path.is_symlink():
                try:
                    for line in journal_path.read_text(encoding="utf-8").splitlines():
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            ev = json.loads(line)
                        except ValueError:
                            continue
                        if isinstance(ev, dict) and ev.get("event") == "execution_finished":
                            run_prompt += int(ev.get("prompt_tokens") or 0)
                            run_completion += int(ev.get("completion_tokens") or 0)
                            run_cost += float(ev.get("cost_usd") or 0.0)
                except OSError:
                    pass

        if run_prompt > 0 or run_completion > 0 or run_cost > 0.0:
            prompt_tokens += run_prompt
            completion_tokens += run_completion
            cached_tokens += run_cached
            cost_usd += run_cost
        else:
            # Tertiary fallback: total tokens/cost recorded on the run snapshot.
            snap_tokens = int(run.get("tokens_used") or 0)
            snap_cost = float(run.get("cost_usd") or 0.0)
            if snap_tokens > 0 or snap_cost > 0.0:
                fallback_only_tokens += snap_tokens
                cost_usd += snap_cost

    total_tokens = prompt_tokens + completion_tokens + fallback_only_tokens
    if prompt_tokens == 0 and completion_tokens == 0 and total_tokens == 0 and cost_usd == 0.0:
        return None

    return {
        "source": "observability_fallback",
        "totals": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "cached_tokens": cached_tokens,
            "total_tokens": total_tokens,
            "cost_usd": round(cost_usd, 8),
        },
    }


def build_runs_payload(
    obs_root: Path,
    *,
    run_dir: Path | None = None,
    control_state_path: Path | None = None,
    stale_sec: int = STALE_SEC,
) -> dict[str, Any]:
    obs_root = Path(obs_root)
    eff_run_dir = Path(run_dir) if run_dir is not None else obs_root.parent
    normalize_jobs_root_for_harbor(obs_root / "jobs")
    runs = load_run_snapshots(obs_root, stale_sec=stale_sec)

    running = sum(1 for r in runs if r.get("status") == "running")
    watch = sum(1 for r in runs if _is_watchdog_alert(r))
    passed = sum(1 for r in runs if r.get("status") == "passed")
    failed = sum(1 for r in runs if r.get("status") in {"failed", "error"})
    denom = passed + failed
    yield_rate = round(passed / denom, 4) if denom else 0.0

    cost_ledger = _read_json_safe(eff_run_dir / "cost_ledger.json")
    if cost_ledger is None or not isinstance(cost_ledger.get("totals"), dict):
        cost_ledger = _synthesize_cost_ledger_totals(obs_root, runs)
    control_state = _read_json_safe(control_state_path) if control_state_path else None
    trace_sync_doc = _read_json_safe(obs_root / MANIFEST_NAME)
    trace_sync = (
        {
            "updated_at": trace_sync_doc.get("updated_at"),
            "file_count": len(trace_sync_doc.get("files") or {}),
            "last_summary": trace_sync_doc.get("last_summary") or {},
        }
        if trace_sync_doc
        else None
    )

    return {
        "updated_at": utc_now_iso(),
        "runs": runs,
        "counts": {
            "running": running,
            "watch": watch,
            "passed": passed,
            "failed": failed,
            "yield_rate": yield_rate,
        },
        "cost_ledger": cost_ledger,
        "control_state": control_state,
        "trace_sync": trace_sync,
    }


def create_app(
    obs_root: Path,
    *,
    run_dir: Path | None = None,
    control_state_path: Path | None = None,
    stale_sec: int = STALE_SEC,
) -> Any:
    """Create a read-only FastAPI app hosting `/tg2e` and Harbor's built-in ATIF Viewer."""
    from harbor.viewer import server
    from starlette.middleware.trustedhost import TrustedHostMiddleware
    from starlette.responses import FileResponse, JSONResponse, RedirectResponse

    obs_root = Path(obs_root)
    jobs_dir = obs_root / "jobs"
    jobs_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    normalize_jobs_root_for_harbor(jobs_dir)

    app = server.create_app(jobs_dir, static_dir=Path(server.__file__).parent / "static")

    @app.middleware("http")
    async def overlay(request: Any, call_next: Any) -> Any:
        # Harbor Viewer includes upload/launch/delete routes; keep the board strictly read-only.
        if request.method not in ("GET", "HEAD"):
            return JSONResponse({"detail": "Read-only viewer"}, status_code=405)
        if request.url.path == "/":
            return RedirectResponse("/tg2e")
        if request.url.path == "/tg2e":
            return FileResponse(
                ASSETS_DIR / "dashboard.html",
                headers={
                    "Content-Security-Policy": _CSP_HEADER,
                    "Cache-Control": "no-store",
                },
            )
        if request.url.path == "/tg2e.js":
            return FileResponse(
                ASSETS_DIR / "dashboard.js",
                media_type="text/javascript",
                headers={"Cache-Control": "no-store"},
            )
        if request.url.path == "/api/tg2e/runs":
            payload = build_runs_payload(
                obs_root,
                run_dir=run_dir,
                control_state_path=control_state_path,
                stale_sec=stale_sec,
            )
            return JSONResponse(payload, headers={"Cache-Control": "no-store"})
        return await call_next(request)

    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost"])
    return app


def serve_dashboard(
    obs_root: Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8090,
    run_dir: Path | None = None,
    control_state_path: Path | None = None,
) -> int:
    """Serve the read-only live dashboard and Harbor built-in ATIF viewer on loopback."""
    if host not in {"127.0.0.1", "localhost"}:
        raise ValueError("Dashboard server only allows binding to 127.0.0.1 or localhost")
    try:
        import uvicorn
        app = create_app(
            obs_root,
            run_dir=run_dir,
            control_state_path=control_state_path,
        )
    except ImportError as exc:
        print(
            f"[tg2e-observe] Harbor built-in ATIF viewer requires `harbor` and `uvicorn` ({exc}). "
            "Run with the e2b environment Python, e.g. python -m typedgraph2env observe ...",
            file=sys.stderr,
        )
        return 2

    print(
        f"[tg2e-observe] serving read-only dashboard + Harbor ATIF viewer at http://{host}:{int(port)}/tg2e",
        flush=True,
    )
    uvicorn.run(app, host=host, port=int(port), proxy_headers=False, access_log=False)
    return 0
