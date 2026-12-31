"""Structured observability, ATIF trace archiving, incremental trace sync, and live web dashboard."""

from .dashboard import build_runs_payload, create_app, serve_dashboard
from .ops_log import ALLOWED_OPS_FIELDS, JOB_LABEL, append_ops_event
from .run_tracker import HEARTBEAT_SEC, STALE_SEC, PipelineRunTracker, load_run_snapshots
from .sync_traces import (
    DEFAULT_INTERVAL,
    DEFAULT_MAX_BYTES,
    MANIFEST_NAME,
    METADATA_LIMIT,
    TRACE_LIMIT,
    E2BControlTraceReader,
    E2BNFSTraceReader,
    LocalTraceReader,
    TraceReaderProtocol,
    is_allowed_trace_path,
    load_sync_manifest,
    parse_find_output,
    run_trace_sync_loop,
    save_sync_manifest,
    sync_traces_once,
)
from .trace_archive import (
    archive_execution_trace,
    normalize_job_dir_for_harbor,
    normalize_jobs_root_for_harbor,
)

__all__ = [
    "ALLOWED_OPS_FIELDS",
    "DEFAULT_INTERVAL",
    "DEFAULT_MAX_BYTES",
    "E2BControlTraceReader",
    "E2BNFSTraceReader",
    "HEARTBEAT_SEC",
    "JOB_LABEL",
    "LocalTraceReader",
    "MANIFEST_NAME",
    "METADATA_LIMIT",
    "PipelineRunTracker",
    "STALE_SEC",
    "TRACE_LIMIT",
    "TraceReaderProtocol",
    "append_ops_event",
    "archive_execution_trace",
    "build_runs_payload",
    "create_app",
    "is_allowed_trace_path",
    "load_run_snapshots",
    "load_sync_manifest",
    "normalize_job_dir_for_harbor",
    "normalize_jobs_root_for_harbor",
    "parse_find_output",
    "run_trace_sync_loop",
    "save_sync_manifest",
    "serve_dashboard",
    "sync_traces_once",
]
