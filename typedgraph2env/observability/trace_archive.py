"""Harbor-compatible ATIF trajectory archiver for the typedgraph2env Observatory.

Writes jobs and trials using Harbor's on-disk schemas (`JobConfig`, `JobResult`,
`TrialConfig`, `TrialResult`, and ATIF `agent/trajectory.json`) so they open
directly in Harbor's built-in ATIF viewer (`harbor.viewer.server`).

When `harbor` is installed and native Claude Code session transcripts
(`sessions/projects/<slug>/*.jsonl`) are provided, trajectories are converted
with `ClaudeCode.convert_trajectory` (preserving workflow subagents and full
session fidelity, mirroring `analysis_pipeline`'s `harbor_archive`). When only
bounded stream-json or summary steps are available (or in pure-stdlib offline
tests without `harbor`), equivalent Harbor-valid ATIF-v1.8 JSON and job/trial
metadata are emitted.
"""

from __future__ import annotations

import json
import os
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from shutil import copyfileobj
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from typedgraph2env.runtime.checkpoints import atomic_write_json
from typedgraph2env.runtime.observe import redact_secrets, utc_now_iso

_SECRET_ENV_KEYS = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "E2B_API_KEY",
)

_RETRY_EXCLUDE_EXCEPTIONS: tuple[str, ...] = (
    "APIResponseValidationError",
    "AgentAuthenticationError",
    "AgentSafetyRefusalError",
    "AgentTimeoutError",
    "ApiProviderResourceNotFoundError",
    "AuthenticationError",
    "BadRequestError",
    "BudgetExceededError",
    "CancelledError",
    "ContentPolicyViolationError",
    "ContextLengthExceededError",
    "ContextWindowExceededError",
    "DspyImportError",
    "MissingExtraError",
    "ModelNotFoundError",
    "NonZeroAgentExitCodeError",
    "NotFoundError",
    "OutputLengthExceededError",
    "OutputTokenExceededError",
    "PermissionDeniedError",
    "RegradeError",
    "RewardFileEmptyError",
    "RewardFileNotFoundError",
    "ServiceOperationsUnsupportedError",
    "UnprocessableEntityError",
    "UnsupportedModelParametersError",
    "UnsupportedParamsError",
    "VercelScopeError",
    "VerifierOutputParseError",
    "VerifierTimeoutError",
)


def _ensure_private_dir(path: Path) -> Path:
    path = Path(path)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        os.chmod(str(path), 0o700)
    except OSError:
        pass
    return path


def _job_uuid_str(run_id: str) -> str:
    try:
        return str(UUID(hex=run_id))
    except (ValueError, TypeError):
        return str(uuid5(NAMESPACE_URL, f"tg2e:{run_id}"))


def _trial_uuid_str(run_id: str, execution_id: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"tg2e:{run_id}:{execution_id}"))


def _redact_text_and_env(text: str) -> str:
    out = redact_secrets(text)
    for key in _SECRET_ENV_KEYS:
        val = os.environ.get(key)
        if val and len(val) >= 8:
            escaped = json.dumps(val, ensure_ascii=False)[1:-1]
            out = out.replace(val, "[REDACTED]").replace(escaped, "[REDACTED]")
    return out


def _redact_obj(obj: Any) -> Any:
    if isinstance(obj, str):
        return _redact_text_and_env(obj)
    if isinstance(obj, list):
        return [_redact_obj(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _redact_obj(v) for k, v in obj.items()}
    return obj


@contextmanager
def _stage_workflow_transcripts(native_dir: Path):
    """Temporarily stage Workflow subagent transcripts where Harbor 0.26.0 discovers them."""
    projects = Path(native_dir) / "sessions" / "projects"
    with ExitStack() as cleanup:
        if projects.is_dir():
            for source in sorted(projects.rglob("agent-*.jsonl")):
                relative = source.relative_to(projects)
                if (
                    len(relative.parts) < 6
                    or relative.parts[2:4] != ("subagents", "workflows")
                    or source.is_symlink()
                    or not source.is_file()
                ):
                    continue
                stem = "agent-tg2e-workflow-" + sha256(os.fsencode(relative)).hexdigest()
                target_dir = projects.joinpath(*relative.parts[:3])
                index = 0
                while True:
                    target = target_dir / (f"{stem}-{index}.jsonl" if index else f"{stem}.jsonl")
                    try:
                        stream = target.open("xb")
                    except FileExistsError:
                        index += 1
                        continue
                    cleanup.callback(target.unlink, missing_ok=True)
                    with stream, source.open("rb") as original:
                        copyfileobj(original, stream)
                    break
        yield


def _coerce_tool_arguments(raw_args: Any) -> dict[str, Any]:
    if isinstance(raw_args, dict):
        return _redact_obj(raw_args)
    if isinstance(raw_args, str):
        stripped = raw_args.strip()
        if stripped.startswith("{"):
            try:
                parsed = json.loads(stripped)
                if isinstance(parsed, dict):
                    return _redact_obj(parsed)
            except ValueError:
                pass
        return {"raw": _redact_text_and_env(raw_args)[:4000]}
    return {}


def _extract_content_text(val: Any) -> str:
    if isinstance(val, str):
        return _redact_text_and_env(val)[:4000]
    if isinstance(val, list):
        parts: list[str] = []
        for item in val:
            if isinstance(item, dict) and item.get("type") == "text":
                parts.append(str(item.get("text", "")))
            elif isinstance(item, str):
                parts.append(item)
        return _redact_text_and_env("\n".join(p for p in parts if p))[:4000]
    if val is None:
        return ""
    return _redact_text_and_env(str(val))[:4000]


def _parse_stream_json_to_steps(raw_stream: str, *, max_steps: int = 300) -> list[dict[str, Any]]:
    """Parse stream-json into Harbor-valid ATIF steps (tool results nested as observations)."""
    steps: list[dict[str, Any]] = []
    if not raw_stream:
        return steps

    call_step_idx: dict[str, int] = {}
    last_tool_step_idx: int | None = None
    call_seq = 0

    def _next_step_id() -> int:
        return len(steps) + 1

    for raw_line in raw_stream.splitlines():
        if len(steps) >= max_steps:
            break
        line = raw_line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if not isinstance(obj, dict):
            continue
        ev_type = obj.get("type")
        if ev_type == "assistant":
            msg = obj.get("message")
            content = msg.get("content") if isinstance(msg, dict) else obj.get("content")
            if isinstance(content, list):
                text_parts: list[str] = []
                tool_calls: list[dict[str, Any]] = []
                for block in content:
                    if not isinstance(block, dict):
                        continue
                    btype = block.get("type")
                    if btype == "text":
                        txt = _redact_text_and_env(str(block.get("text", "")))[:4000]
                        if txt:
                            text_parts.append(txt)
                    elif btype == "tool_use":
                        call_seq += 1
                        call_id = str(block.get("id") or f"call_{call_seq}")
                        tool_name = str(block.get("name") or "tool")
                        args_dict = _coerce_tool_arguments(block.get("input"))
                        tool_calls.append({
                            "tool_call_id": call_id,
                            "function_name": tool_name,
                            "arguments": args_dict,
                        })
                if text_parts or tool_calls:
                    step: dict[str, Any] = {
                        "step_id": _next_step_id(),
                        "source": "agent",
                        "message": "\n".join(text_parts),
                    }
                    if tool_calls:
                        step["tool_calls"] = tool_calls
                        idx = len(steps)
                        last_tool_step_idx = idx
                        for tc in tool_calls:
                            call_step_idx[tc["tool_call_id"]] = idx
                    steps.append(step)
            elif isinstance(content, str) and content.strip():
                steps.append({
                    "step_id": _next_step_id(),
                    "source": "agent",
                    "message": _redact_text_and_env(content)[:4000],
                })
        elif ev_type == "user":
            msg = obj.get("message")
            content = msg.get("content") if isinstance(msg, dict) else obj.get("content")
            if isinstance(content, list):
                user_texts: list[str] = []
                for block in content:
                    if not isinstance(block, dict):
                        continue
                    btype = block.get("type")
                    if btype == "tool_result":
                        src_id = block.get("tool_use_id")
                        out = _extract_content_text(block.get("content", ""))
                        obs_entry: dict[str, Any] = {"content": out}
                        if isinstance(src_id, str) and src_id:
                            obs_entry["source_call_id"] = src_id
                        target_idx = (
                            call_step_idx.get(src_id)
                            if isinstance(src_id, str)
                            else None
                        )
                        if target_idx is None:
                            target_idx = last_tool_step_idx
                        if target_idx is not None and 0 <= target_idx < len(steps):
                            obs = steps[target_idx].setdefault("observation", {"results": []})
                            obs["results"].append(obs_entry)
                        else:
                            steps.append({
                                "step_id": _next_step_id(),
                                "source": "agent",
                                "message": "",
                                "observation": {"results": [obs_entry]},
                            })
                    elif btype == "text":
                        txt = _redact_text_and_env(str(block.get("text", "")))[:4000]
                        if txt:
                            user_texts.append(txt)
                if user_texts:
                    steps.append({
                        "step_id": _next_step_id(),
                        "source": "user",
                        "message": "\n".join(user_texts),
                    })
            elif isinstance(content, str) and content.strip():
                steps.append({
                    "step_id": _next_step_id(),
                    "source": "user",
                    "message": _redact_text_and_env(content)[:4000],
                })
        elif ev_type == "result":
            res_text = _redact_text_and_env(str(obj.get("result", "")))[:4000]
            if res_text:
                steps.append({
                    "step_id": _next_step_id(),
                    "source": "system",
                    "message": res_text,
                })
    return steps


def _convert_native_claude_trajectory(
    native_logs_dir: Path,
    *,
    model: str,
    run_id: str,
    execution_id: str,
    prompt_tokens: int,
    completion_tokens: int,
    cached_tokens: int,
    cost_usd: float,
) -> dict[str, Any] | None:
    """Use Harbor's ClaudeCode.convert_trajectory when native session JSONLs and harbor exist."""
    if not (native_logs_dir / "sessions" / "projects").is_dir():
        return None
    try:
        os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
        from harbor.agents.installed.claude_code import ClaudeCode
    except ImportError:
        return None
    try:
        agent = ClaudeCode(logs_dir=native_logs_dir, model_name=model or None, skip_install=True)
        with _stage_workflow_transcripts(native_logs_dir):
            trajectory = agent.convert_trajectory(native_logs_dir)
    except Exception:
        return None
    if trajectory is None or not getattr(trajectory, "steps", None):
        return None
    if trajectory.final_metrics is not None:
        if prompt_tokens:
            trajectory.final_metrics.total_prompt_tokens = int(prompt_tokens)
        if completion_tokens:
            trajectory.final_metrics.total_completion_tokens = int(completion_tokens)
        if cached_tokens:
            trajectory.final_metrics.total_cached_tokens = int(cached_tokens)
        if cost_usd:
            trajectory.final_metrics.total_cost_usd = round(float(cost_usd), 8)
    data = trajectory.to_json_dict()
    if isinstance(data, dict):
        data.setdefault("session_id", f"{run_id}:{execution_id}")
    return _redact_obj(data)


def _harbor_agent_config_dict(model: str) -> dict[str, Any]:
    return {
        "name": "claude-code",
        "import_path": None,
        "model_name": model or None,
        "base_url": None,
        "model_api_key_name": None,
        "model_api_format": None,
        "skip_model_parsing": False,
        "n_concurrent": None,
        "concurrency_group": None,
        "skills": [],
        "override_timeout_sec": None,
        "override_setup_timeout_sec": None,
        "max_timeout_sec": None,
        "resume_trajectory": False,
        "load_trajectory": None,
        "extra_allowed_hosts": [],
        "kwargs": {},
        "mcp_servers": [],
    }


def _harbor_env_config_dict(sandbox_type: str = "e2b") -> dict[str, Any]:
    return {
        "type": sandbox_type,
        "import_path": None,
        "force_build": False,
        "delete": True,
        "stream": False,
        "cpu_enforcement_policy": "auto",
        "memory_enforcement_policy": "auto",
        "override_cpus": None,
        "override_memory_mb": None,
        "override_storage_mb": None,
        "override_gpus": None,
        "override_tpu": None,
        "mounts": None,
        "extra_docker_compose": [],
        "kwargs": {},
        "extra_allowed_hosts": [],
    }


def _harbor_trial_config_dict(
    *,
    execution_id: str,
    stage: str,
    model: str,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "task": {
            "path": stage or "stage",
            "git_url": None,
            "git_commit_id": None,
            "name": None,
            "ref": None,
            "overwrite": False,
            "download_dir": None,
            "source": "typedgraph2env",
        },
        "trial_name": execution_id,
        "trials_dir": "trials",
        "install_only": False,
        "timeout_multiplier": 1.0,
        "agent_timeout_multiplier": None,
        "verifier_timeout_multiplier": None,
        "agent_setup_timeout_multiplier": None,
        "environment_build_timeout_multiplier": None,
        "agent": _harbor_agent_config_dict(model),
        "user_agent": None,
        "environment": _harbor_env_config_dict(),
        "verifier": {"override_timeout_sec": None, "max_timeout_sec": None, "disable": False},
        "override_error_policy": {},
        "artifacts": [],
        "extra_instruction_paths": [],
        "extra_instructions": [],
        "job_id": None,
        "source_trial": None,
    }


def _harbor_trial_result_dict(
    *,
    run_id: str,
    execution_id: str,
    trial_dir: Path,
    trial_config: dict[str, Any],
    stage: str,
    model: str,
    agent_version: str,
    started_at: str,
    finished_at: str,
    status: str,
    prompt_tokens: int,
    completion_tokens: int,
    cached_tokens: int,
    cost_usd: float,
    error_message: str,
    task_checksum: str = "",
) -> dict[str, Any]:
    checksum = task_checksum or sha256(f"{run_id}:{execution_id}:{stage}".encode("utf-8")).hexdigest()
    errored = status.lower() in {"failed", "error", "errored"} or bool(error_message)
    exception_info = (
        {
            "exception_type": "StageExecutionError",
            "exception_message": _redact_text_and_env(error_message)[:1000]
            or f"Stage {stage} finished with status={status}",
            "exception_traceback": "",
            "occurred_at": finished_at,
        }
        if errored
        else None
    )
    return {
        "schema_version": 1,
        "id": _trial_uuid_str(run_id, execution_id),
        "task_name": stage or "stage",
        "trial_name": execution_id,
        "trial_uri": trial_dir.resolve().as_uri(),
        "task_id": {"path": stage or "stage"},
        "source": "typedgraph2env",
        "task_checksum": checksum,
        "config": trial_config,
        "agent_info": {
            "name": "claude-code",
            "version": agent_version or "unknown",
            "model_info": {"name": model or "unknown", "provider": None},
        },
        "agent_result": {
            "n_input_tokens": int(prompt_tokens),
            "n_cache_tokens": int(cached_tokens),
            "n_output_tokens": int(completion_tokens),
            "cost_usd": round(float(cost_usd), 8),
            "model_usage": None,
            "rollout_details": None,
            "metadata": None,
        },
        "verifier_result": None,
        "verifier_environment_mode": None,
        "exception_info": exception_info,
        "started_at": started_at,
        "finished_at": finished_at,
        "environment_setup": None,
        "agent_setup": None,
        "agent_execution": {"started_at": started_at, "finished_at": finished_at},
        "verifier": None,
        "step_results": None,
        "reward_valid": False,
    }


def _harbor_job_config_dict(run_id: str, model: str) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "job_name": run_id,
        "jobs_dir": "jobs",
        "n_attempts": 1,
        "install_only": False,
        "skip_credential_checks": False,
        "timeout_multiplier": 1.0,
        "agent_timeout_multiplier": None,
        "verifier_timeout_multiplier": None,
        "agent_setup_timeout_multiplier": None,
        "environment_build_timeout_multiplier": None,
        "debug": False,
        "n_concurrent_trials": 4,
        "quiet": False,
        "retry": {
            "max_retries": 0,
            "include_exceptions": None,
            "exclude_exceptions": list(_RETRY_EXCLUDE_EXCEPTIONS),
            "wait_multiplier": 1.0,
            "min_wait_sec": 1.0,
            "max_wait_sec": 60.0,
        },
        "override_error_policy": {},
        "environment": _harbor_env_config_dict(),
        "verifier": {"override_timeout_sec": None, "max_timeout_sec": None, "disable": False},
        "metrics": [],
        "agents": [_harbor_agent_config_dict(model)],
        "user_agent": None,
        "datasets": [],
        "tasks": [],
        "artifacts": [],
        "extra_instruction_paths": [],
        "extra_instructions": [],
        "source_jobs": [],
    }


def _build_harbor_job_result_dict(job_dir: Path, run_id: str, updated_at: str) -> dict[str, Any]:
    trial_results: list[dict[str, Any]] = []
    for p in sorted(job_dir.iterdir()):
        if not p.is_dir() or p.is_symlink():
            continue
        res_path = p / "result.json"
        if not res_path.is_file():
            continue
        try:
            obj = json.loads(res_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(obj, dict) and obj.get("schema_version") == 1 and "agent_info" in obj:
            trial_results.append(obj)

    started_candidates = [t["started_at"] for t in trial_results if isinstance(t.get("started_at"), str)]
    finished_candidates = [t["finished_at"] for t in trial_results if isinstance(t.get("finished_at"), str)]
    job_started = min(started_candidates) if started_candidates else updated_at
    job_finished = max(finished_candidates) if finished_candidates else updated_at

    n_errored = sum(1 for t in trial_results if t.get("exception_info") is not None)
    n_completed = len(trial_results) - n_errored
    total_in = sum(int((t.get("agent_result") or {}).get("n_input_tokens") or 0) for t in trial_results)
    total_ca = sum(int((t.get("agent_result") or {}).get("n_cache_tokens") or 0) for t in trial_results)
    total_out = sum(int((t.get("agent_result") or {}).get("n_output_tokens") or 0) for t in trial_results)
    total_cost = round(sum(float((t.get("agent_result") or {}).get("cost_usd") or 0.0) for t in trial_results), 8)

    return {
        "schema_version": 1,
        "id": _job_uuid_str(run_id),
        "started_at": job_started,
        "updated_at": updated_at,
        "finished_at": job_finished,
        "n_total_trials": len(trial_results),
        "stats": {
            "n_completed_trials": n_completed,
            "n_errored_trials": n_errored,
            "n_running_trials": 0,
            "n_pending_trials": 0,
            "n_cancelled_trials": 0,
            "n_retries": 0,
            "evals": {},
            "n_input_tokens": total_in,
            "n_cache_tokens": total_ca,
            "n_output_tokens": total_out,
            "cost_usd": total_cost,
        },
        "trial_results": [],
    }


def _legacy_steps_to_harbor_steps(legacy_steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert pre-Harbor tg2e steps (e.g. `name`/`arguments` string, `source: observation`) to valid ATIF."""
    out: list[dict[str, Any]] = []
    call_seq = 0
    last_tool_idx: int | None = None
    for item in legacy_steps:
        if not isinstance(item, dict):
            continue
        raw_src = str(item.get("source") or "system")
        if raw_src == "observation":
            obs_text = _redact_text_and_env(str(item.get("message") or ""))
            obs_entry: dict[str, Any] = {"content": obs_text}
            if last_tool_idx is not None and out[last_tool_idx].get("tool_calls"):
                tc = out[last_tool_idx]["tool_calls"][-1]
                obs_entry["source_call_id"] = tc["tool_call_id"]
                obs = out[last_tool_idx].setdefault("observation", {"results": []})
                obs["results"].append(obs_entry)
            else:
                out.append({
                    "step_id": len(out) + 1,
                    "source": "agent",
                    "message": "",
                    "observation": {"results": [obs_entry]},
                })
            continue

        source = raw_src if raw_src in {"system", "user", "agent"} else "system"
        message = _redact_text_and_env(str(item.get("message") or ""))
        step: dict[str, Any] = {
            "step_id": len(out) + 1,
            "source": source,
            "message": message,
        }
        raw_tcs = item.get("tool_calls")
        if isinstance(raw_tcs, list) and raw_tcs:
            valid_tcs: list[dict[str, Any]] = []
            for tc in raw_tcs:
                if not isinstance(tc, dict):
                    continue
                if "tool_call_id" in tc and "function_name" in tc:
                    valid_tcs.append({
                        "tool_call_id": str(tc["tool_call_id"]),
                        "function_name": str(tc["function_name"]),
                        "arguments": _coerce_tool_arguments(tc.get("arguments")),
                    })
                else:
                    call_seq += 1
                    valid_tcs.append({
                        "tool_call_id": f"call_{call_seq}",
                        "function_name": str(tc.get("function_name") or tc.get("name") or "tool"),
                        "arguments": _coerce_tool_arguments(tc.get("arguments")),
                    })
            if valid_tcs:
                step["tool_calls"] = valid_tcs
                last_tool_idx = len(out)
        if isinstance(item.get("observation"), dict):
            step["observation"] = _redact_obj(item["observation"])
        if isinstance(item.get("timestamp"), str):
            step["timestamp"] = item["timestamp"]
        if isinstance(item.get("metrics"), dict):
            step["metrics"] = item["metrics"]
        if isinstance(item.get("extra"), dict):
            step["extra"] = item["extra"]
        out.append(step)
    return out


def normalize_job_dir_for_harbor(job_dir: Path) -> bool:
    """Upgrade legacy non-Harbor trial/job metadata and trajectories in-place to valid Harbor schemas."""
    job_dir = Path(job_dir)
    if not job_dir.is_dir() or job_dir.is_symlink():
        return False
    run_id = job_dir.name
    changed = False
    latest_ts = utc_now_iso()
    first_model = "unknown"

    for trial_dir in sorted(job_dir.iterdir()):
        if not trial_dir.is_dir() or trial_dir.is_symlink():
            continue
        cfg_path = trial_dir / "config.json"
        res_path = trial_dir / "result.json"
        traj_path = trial_dir / "agent" / "trajectory.json"
        if not (cfg_path.is_file() or res_path.is_file() or traj_path.is_file()):
            continue

        raw_cfg = _read_dict_safe(cfg_path) or {}
        raw_res = _read_dict_safe(res_path) or {}
        raw_traj = _read_dict_safe(traj_path) or {}

        model = (
            str(raw_cfg.get("model_name") or "")
            or str(((raw_cfg.get("agent") or {}).get("model_name") if isinstance(raw_cfg.get("agent"), dict) else "") or "")
            or str(((raw_traj.get("agent") or {}).get("model_name") if isinstance(raw_traj.get("agent"), dict) else "") or "")
            or "unknown"
        )
        if first_model == "unknown" and model != "unknown":
            first_model = model
        stage = (
            str(raw_res.get("stage") or raw_res.get("task_name") or raw_cfg.get("stage") or trial_dir.name)
        )
        started_at = str(raw_res.get("started_at") or latest_ts)
        finished_at = str(raw_res.get("finished_at") or started_at)
        latest_ts = max(latest_ts, finished_at)

        if traj_path.is_file() and raw_traj:
            agent_obj = raw_traj.get("agent") if isinstance(raw_traj.get("agent"), dict) else {}
            raw_steps = raw_traj.get("steps") if isinstance(raw_traj.get("steps"), list) else []
            needs_traj_fix = (
                "version" not in agent_obj
                or any(
                    isinstance(s, dict)
                    and (
                        s.get("source") == "observation"
                        or "message" not in s
                        or any(
                            isinstance(tc, dict)
                            and ("tool_call_id" not in tc or "function_name" not in tc or not isinstance(tc.get("arguments"), dict))
                            for tc in (s.get("tool_calls") or [])
                        )
                    )
                    for s in raw_steps
                )
            )
            if needs_traj_fix:
                new_agent = dict(agent_obj)
                new_agent.setdefault("name", "claude-code")
                new_agent.setdefault("version", "unknown")
                new_agent.setdefault("model_name", model)
                raw_traj["agent"] = new_agent
                raw_traj["steps"] = _legacy_steps_to_harbor_steps(raw_steps)
                atomic_write_json(traj_path, raw_traj, mode=0o600)
                changed = True

        if not (raw_cfg.get("schema_version") == 1 and isinstance(raw_cfg.get("task"), dict)):
            trial_cfg = _harbor_trial_config_dict(
                execution_id=trial_dir.name,
                stage=stage,
                model=model,
            )
            atomic_write_json(cfg_path, trial_cfg, mode=0o600)
            raw_cfg = trial_cfg
            changed = True

        if not (raw_res.get("schema_version") == 1 and isinstance(raw_res.get("agent_info"), dict)):
            toks = raw_res.get("tokens") if isinstance(raw_res.get("tokens"), dict) else {}
            fin = raw_traj.get("final_metrics") if isinstance(raw_traj.get("final_metrics"), dict) else {}
            agent_ver = str((raw_traj.get("agent") or {}).get("version") or "unknown") if isinstance(raw_traj.get("agent"), dict) else "unknown"
            trial_res = _harbor_trial_result_dict(
                run_id=run_id,
                execution_id=trial_dir.name,
                trial_dir=trial_dir,
                trial_config=raw_cfg,
                stage=stage,
                model=model,
                agent_version=agent_ver,
                started_at=started_at,
                finished_at=finished_at,
                status=str(raw_res.get("status") or "completed"),
                prompt_tokens=int(toks.get("prompt_tokens") or fin.get("total_prompt_tokens") or 0),
                completion_tokens=int(toks.get("completion_tokens") or fin.get("total_completion_tokens") or 0),
                cached_tokens=int(toks.get("cached_tokens") or fin.get("total_cached_tokens") or 0),
                cost_usd=float(raw_res.get("cost_usd") or fin.get("total_cost_usd") or 0.0),
                error_message=str(raw_res.get("error_message") or ""),
            )
            atomic_write_json(res_path, trial_res, mode=0o600)
            changed = True

    job_cfg_path = job_dir / "config.json"
    raw_job_cfg = _read_dict_safe(job_cfg_path) or {}
    if not (raw_job_cfg.get("schema_version") == 1 and isinstance(raw_job_cfg.get("agents"), list)):
        atomic_write_json(job_cfg_path, _harbor_job_config_dict(run_id, first_model), mode=0o600)
        changed = True

    job_res_path = job_dir / "result.json"
    raw_job_res = _read_dict_safe(job_res_path) or {}
    if changed or not (raw_job_res.get("schema_version") == 1 and isinstance(raw_job_res.get("stats"), dict)):
        atomic_write_json(job_res_path, _build_harbor_job_result_dict(job_dir, run_id, latest_ts), mode=0o600)
        changed = True

    return changed


def normalize_jobs_root_for_harbor(jobs_dir: Path) -> int:
    """Upgrade every legacy job under `jobs_dir` to Harbor schemas; returns number modified."""
    jobs_dir = Path(jobs_dir)
    if not jobs_dir.is_dir():
        return 0
    count = 0
    for child in sorted(jobs_dir.iterdir()):
        if child.is_dir() and not child.is_symlink():
            if normalize_job_dir_for_harbor(child):
                count += 1
    return count


def _read_dict_safe(path: Path) -> dict[str, Any] | None:
    if not path.is_file() or path.is_symlink():
        return None
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else None
    except (OSError, ValueError):
        return None


def archive_execution_trace(
    obs_root: Path,
    *,
    run_id: str,
    execution_id: str,
    seed_id: str,
    pillar: str,
    ablation_mode: str,
    stage: str,
    model: str = "",
    started_at: str = "",
    finished_at: str = "",
    duration_sec: float = 0.0,
    status: str = "completed",
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    cached_tokens: int = 0,
    cost_usd: float = 0.0,
    error_message: str = "",
    raw_stream_tail: str = "",
    summary_steps: list[dict[str, Any]] | None = None,
    native_logs_dir: str | Path | None = None,
) -> bool:
    """Persist Harbor-compliant ATIF trajectory, config, and result under `<obs_root>/jobs/<run_id>/<execution_id>/`."""
    try:
        jobs_dir = _ensure_private_dir(Path(obs_root) / "jobs")
        job_dir = _ensure_private_dir(jobs_dir / run_id)
        trial_dir = _ensure_private_dir(job_dir / execution_id)
        agent_dir = _ensure_private_dir(trial_dir / "agent")

        now_iso = utc_now_iso()
        s_at = started_at or now_iso
        f_at = finished_at or now_iso
        eff_model = model or "unknown"

        trajectory: dict[str, Any] | None = None
        if native_logs_dir:
            trajectory = _convert_native_claude_trajectory(
                Path(native_logs_dir),
                model=model,
                run_id=run_id,
                execution_id=execution_id,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                cached_tokens=cached_tokens,
                cost_usd=cost_usd,
            )

        if trajectory is None:
            steps = _parse_stream_json_to_steps(raw_stream_tail)
            if not steps and summary_steps:
                raw_summary: list[dict[str, Any]] = []
                for idx, item in enumerate(summary_steps, 1):
                    entry: dict[str, Any] = {
                        "step_id": idx,
                        "source": str(item.get("source", "system")),
                        "message": _redact_text_and_env(str(item.get("message", "")))[:4000],
                    }
                    if item.get("tool_calls"):
                        entry["tool_calls"] = item["tool_calls"]
                    raw_summary.append(entry)
                steps = _legacy_steps_to_harbor_steps(raw_summary)
            if not steps:
                steps = [{
                    "step_id": 1,
                    "source": "system",
                    "message": _redact_text_and_env(
                        f"Stage={stage} seed={seed_id} pillar={pillar} ablation={ablation_mode} "
                        f"status={status} duration={duration_sec:.2f}s"
                        + (f" error={error_message}" if error_message else "")
                    )[:4000],
                }]
            trajectory = {
                "schema_version": "ATIF-v1.8",
                "session_id": f"{run_id}:{execution_id}",
                "agent": {
                    "name": "claude-code",
                    "version": "unknown",
                    "model_name": eff_model,
                },
                "steps": steps,
                "final_metrics": {
                    "total_prompt_tokens": int(prompt_tokens),
                    "total_cached_tokens": int(cached_tokens),
                    "total_completion_tokens": int(completion_tokens),
                    "total_cost_usd": round(float(cost_usd), 8),
                },
            }

        agent_ver = (
            str((trajectory.get("agent") or {}).get("version") or "unknown")
            if isinstance(trajectory.get("agent"), dict)
            else "unknown"
        )
        trial_config = _harbor_trial_config_dict(
            execution_id=execution_id,
            stage=stage,
            model=eff_model,
        )
        trial_result = _harbor_trial_result_dict(
            run_id=run_id,
            execution_id=execution_id,
            trial_dir=trial_dir,
            trial_config=trial_config,
            stage=stage,
            model=eff_model,
            agent_version=agent_ver,
            started_at=s_at,
            finished_at=f_at,
            status=status,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cached_tokens=cached_tokens,
            cost_usd=cost_usd,
            error_message=error_message,
        )

        atomic_write_json(agent_dir / "trajectory.json", trajectory, mode=0o600)
        atomic_write_json(trial_dir / "config.json", trial_config, mode=0o600)
        atomic_write_json(trial_dir / "result.json", trial_result, mode=0o600)

        job_cfg_path = job_dir / "config.json"
        if not job_cfg_path.is_file():
            atomic_write_json(job_cfg_path, _harbor_job_config_dict(run_id, eff_model), mode=0o600)

        atomic_write_json(job_dir / "result.json", _build_harbor_job_result_dict(job_dir, run_id, f_at), mode=0o600)
        return True
    except OSError:
        return False
