"""Export agent executions in Harbor Viewer's on-disk job/trial format."""

import json
import os
from contextlib import ExitStack, contextmanager
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from shutil import copyfileobj
from uuid import UUID

from .observe import write_atomic


@contextmanager
def _stage_workflow_transcripts(native_dir):
    # Claude Code writes Workflow traces under <session>/subagents/workflows/
    # <workflow-id>/. Harbor 0.26.0 only looks for direct subagents/*.jsonl.
    # Stage copies in the temporary conversion tree, not in the raw checkpoint.
    projects = native_dir / "sessions/projects"
    with ExitStack() as cleanup:
        for source in sorted(projects.rglob("agent-*.jsonl")):
            relative = source.relative_to(projects)
            if (relative.parts[2:4] != ("subagents", "workflows")
                    or len(relative.parts) < 6 or source.is_symlink() or not source.is_file()):
                continue
            # Do not collide with ordinary subagents or agents from other
            # workflows. The unmodified events contain the actual identities.
            stem = "agent-x5-workflow-" + sha256(os.fsencode(relative)).hexdigest()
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


def archive(observer, execution, agent, context, native_dir, error_type, *, update=False):
    from harbor.models.job.config import JobConfig
    from harbor.models.job.result import JobResult, JobStats
    from harbor.models.trial.config import AgentConfig, EnvironmentConfig, TaskConfig, TrialConfig
    from harbor.models.trial.result import AgentInfo, ExceptionInfo, ModelInfo, TimingInfo, TrialResult
    from harbor.viewer.scanner import JobScanner

    with _stage_workflow_transcripts(native_dir):
        trajectory = agent.convert_trajectory(native_dir)
    if trajectory is None or not trajectory.steps:
        return False
    jobs = observer.root / "jobs"
    jobs.mkdir(mode=0o700, exist_ok=True)
    job = jobs / observer.id
    job.mkdir(mode=0o700, exist_ok=True)
    trial = job / execution["id"]
    trial.mkdir(mode=0o700, exist_ok=update)
    (trial / "agent").mkdir(mode=0o700, exist_ok=update)

    # Viewer metadata only. These are not Harbor benchmark trials or replayable
    # inputs. Do not serialize the live agent config, credentials, or paper path.
    task = TaskConfig(path=Path(execution["stage"]), source="x5-pipeline")
    agent_config = AgentConfig(
        name="claude-code", model_name=agent.model_name,
        skills=execution.get("skills", []),
    )
    environment = EnvironmentConfig(type="e2b")
    config = TrialConfig(task=task, trial_name=trial.name, agent=agent_config, environment=environment)
    model = trajectory.agent.model_name
    begin, end = (datetime.fromisoformat(execution[key]) for key in ("started_at", "finished_at"))
    agent_begin = datetime.fromisoformat(execution.get("agent_started_at", execution["started_at"]))
    agent_end = datetime.fromisoformat(execution.get("agent_finished_at", execution["finished_at"]))
    metrics = trajectory.final_metrics
    if metrics:
        context.n_input_tokens = metrics.total_prompt_tokens
        context.n_cache_tokens = metrics.total_cached_tokens
        context.n_output_tokens = metrics.total_completion_tokens
        context.cost_usd = metrics.total_cost_usd
    result = TrialResult(
        task_name=execution["stage"], trial_name=trial.name, trial_uri=trial.as_uri(),
        task_id=task.get_task_id(), task_checksum=execution["input_sha256"],
        config=config, agent_info=AgentInfo(
            name="claude-code", version=trajectory.agent.version,
            model_info=ModelInfo(name=model) if model else None,
        ),
        agent_result=context, started_at=begin, finished_at=end,
        agent_execution=TimingInfo(started_at=agent_begin, finished_at=agent_end),
        exception_info=ExceptionInfo(
            exception_type=error_type, exception_message="X5 execution did not complete normally",
            exception_traceback="", occurred_at=end,
        ) if error_type else None,
    )
    write_atomic(trial / "agent/trajectory.json", _atif_json(trajectory))
    write_atomic(trial / "result.json", result.model_dump_json())
    write_atomic(trial / "config.json", config.model_dump_json())
    if not (job / "config.json").exists():
        write_atomic(job / "config.json", JobConfig(
            job_name=job.name, agents=[agent_config], environment=environment,
        ).model_dump_json())
    scanner = JobScanner(jobs)
    trials = [
        value for name in scanner.list_trials(job.name)
        if (value := scanner.get_trial_result(job.name, name)) is not None
    ]
    write_atomic(job / "result.json", JobResult(
        id=UUID(hex=observer.id), started_at=datetime.fromisoformat(observer.state["started_at"]),
        updated_at=end, finished_at=end, n_total_trials=len(trials),
        stats=JobStats.from_trial_results(trials),
    ).model_dump_json())
    return True


def _atif_json(trajectory):
    data = json.dumps(trajectory.to_json_dict(), ensure_ascii=False, allow_nan=False)
    # The trace is still private. Strip exact copies of injected credentials as
    # a last line of defense, not as a guarantee of safe redistribution.
    for key in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "E2B_API_KEY"):
        value = os.environ.get(key)
        if value and len(value) >= 8:
            data = data.replace(json.dumps(value, ensure_ascii=False)[1:-1], "[REDACTED]")
    return data
