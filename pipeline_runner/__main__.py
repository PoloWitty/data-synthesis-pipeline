"""Run a single authorized paper × capability through the synthesis pipeline."""

import argparse
import asyncio
import json
import os
import re
import shutil
import signal
import sys
from functools import partial
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from tempfile import TemporaryDirectory

from .packaging.artifacts import ArtifactError
from .packaging.lint import harbor_lint
from .backends.e2b import E2BBackend, VerifierModel
from .backends.egress import DEFAULT_MODEL_URL, ModelEndpoint
from .backends.handoff_nfs import NFSHandoff, mounted_root
from .backends.rollout import RolloutCalibrator
from .backends.paper_ingest import PaperIngest
from .backends.paper_nfs import (
    PaperNFS, read_paper_reference, standalone_paper_reference,
)
from .backends.scratch_nfs import MountedScratchNFS, ScratchNFS, require_nfs_config, validate_batch
from .observability.observe import DEFAULT_ROOT
from .runtime import MAX_STAGE_TIMEOUT
from .runtime.env_file import load_env_file
from .runtime.failures import InfrastructureFailure
from .runtime.pipeline import CAPABILITIES, Pipeline, skills_directory, validate_skills
from .runtime.release_gate import gate, validate_handoff
from .runtime.references import REFERENCE_ROOT, ReferenceCorpus
from .runtime.workspace import Workspace, safe_name


def load_references(capability, case_ids=None, *, root=REFERENCE_ROOT):
    """Load an explicit approved subset or the capability's default case set."""
    if case_ids is None:
        if not root.exists() and not root.is_symlink():
            return None
        case_ids = ReferenceCorpus.discover(capability, root=root)
    return ReferenceCorpus.load(case_ids, capability=capability, approved=True, root=root)


async def run_until_interrupted(runner, **options):
    """Let a batch driver's SIGTERM unwind the stage and attempt a scratch save."""
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    terminated = False

    def stop():
        nonlocal terminated
        if not terminated:
            terminated = True
            task.cancel()

    loop.add_signal_handler(signal.SIGTERM, stop)
    try:
        return await runner.run(**options)
    except asyncio.CancelledError:
        if terminated:
            raise SystemExit(128 + signal.SIGTERM) from None
        raise
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


async def gate_on_local_disk(candidate, response, work_dir, *, previous):
    """Keep executable verifier scratch off the controller's noexec NFS mount."""
    with TemporaryDirectory(prefix="x5-regression-", dir="/tmp") as tmp:
        local = Path(tmp) / "regression"
        report = await gate(candidate, response, local, previous=previous, samples_only=True)
        # Verifier-written logs are untrusted (they can even be special files).
        # Keep the report, fixture manifest and controller-captured diagnostics.
        work_dir.mkdir(mode=0o700, parents=True)
        for name in ("report.json", "fixtures.json"):
            shutil.copyfile(local / name, work_dir / name)
        cases = work_dir / "cases"
        cases.mkdir(mode=0o700)
        for case in (local / "cases").iterdir():
            target = cases / case.name
            target.mkdir(mode=0o700)
            for name in ("stdout.txt", "stderr.txt", "exit-code.txt"):
                source = case / name
                if not source.is_symlink() and source.is_file():
                    shutil.copyfile(source, target / name)
        return report


def checkpoint_clean(argv, *, prog="python -m pipeline_runner checkpoint-clean"):
    parser = argparse.ArgumentParser(
        prog=prog,
        description="Preview or remove NFS checkpoints for one retired X5 batch",
    )
    parser.add_argument("--batch", required=True)
    parser.add_argument("--pool", choices=["pilot", "production"], default="pilot")
    parser.add_argument("--template", default=os.environ.get("X5_E2B_TEMPLATE_ID"))
    parser.add_argument("--handoff-nfs-root", type=Path,
                        help="Preview or clean checkpoints written by a controller on this NFS mount")
    parser.add_argument("--apply", action="store_true",
                        help="Delete checkpoints; use only after confirming the batch is stopped and no longer needed")
    args = parser.parse_args(argv)
    if args.handoff_nfs_root is None and (not args.template or not os.environ.get("E2B_API_KEY")):
        parser.error("Set --template (or X5_E2B_TEMPLATE_ID) and E2B_API_KEY")
    try:
        if args.handoff_nfs_root is None:
            require_nfs_config()
        store = (
            ScratchNFS(args.template, args.pool, args.batch) if args.handoff_nfs_root is None
            else MountedScratchNFS(mounted_root(args.handoff_nfs_root), args.batch)
        )
        result = asyncio.run(store.clean(apply=args.apply))
    except (InfrastructureFailure, ValueError) as exc:
        parser.error(str(exc))
    except (ArtifactError, OSError) as exc:
        parser.error(f"Checkpoint cleanup did not complete ({type(exc).__name__})")
    print(json.dumps({"batch": args.batch, "apply": args.apply, "result": result}, ensure_ascii=False))
    return 0


def scratch_clean(argv):
    """Deprecated alias for :func:`checkpoint_clean`."""
    return checkpoint_clean(argv, prog="python -m pipeline_runner scratch-clean")


def prepare_batch(argv):
    from .runtime.batch_cleanup import prepare_batch_cleanup

    parser = argparse.ArgumentParser(
        prog="python -m pipeline_runner prepare-batch",
        description="Generate a local cleanup script for one batch without running it",
    )
    parser.add_argument("--workspace", required=True, type=Path)
    parser.add_argument("--batch", required=True)
    args = parser.parse_args(argv)
    try:
        script = prepare_batch_cleanup(args.workspace, args.batch)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(script)
    return 0


def ingest_paper(argv):
    """Upload one approved local paper tree to the project NFS, file by file."""
    parser = argparse.ArgumentParser(
        prog="python -m pipeline_runner ingest-paper",
        description="Stage an approved paper/attachments on E2B NFS once and print its reference",
    )
    parser.add_argument("--paper-dir", required=True, type=Path)
    parser.add_argument("--paper-id", required=True)
    parser.add_argument("--pool", choices=["pilot", "production"], default="pilot")
    parser.add_argument("--template", default=os.environ.get("X5_E2B_TEMPLATE_ID"))
    parser.add_argument("--approved-input", action="store_true",
                        help="Confirm prior human authorization and safety screening")
    args = parser.parse_args(argv)
    if not args.approved_input:
        parser.error("Screen and authorize inputs before running, then pass --approved-input")
    if not args.template:
        parser.error("Set --template (or X5_E2B_TEMPLATE_ID)")
    if not os.environ.get("E2B_API_KEY"):
        parser.error("Configure E2B_API_KEY in the controller's environment")
    try:
        require_nfs_config()
        reference = asyncio.run(
            PaperIngest(args.template, args.pool).store(args.paper_dir, args.paper_id)
        )
    except (ArtifactError, InfrastructureFailure, OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps({
        "paper_id": reference.paper_id,
        "paper_nfs": reference.path,
        "paper_nfs_sha256": reference.digest,
        "verify_contents": reference.verify,
    }, ensure_ascii=False))
    return 0


def cli():
    if len(sys.argv) > 1 and sys.argv[1] == "prepare-batch":
        return prepare_batch(sys.argv[2:])
    if len(sys.argv) > 1 and sys.argv[1] == "ingest-paper":
        load_env_file(Path.cwd() / ".env", override=True)
        return ingest_paper(sys.argv[2:])
    if len(sys.argv) > 1 and sys.argv[1] == "observe":
        from .observability.dashboard import cli as dashboard_cli

        return dashboard_cli(sys.argv[2:])
    if len(sys.argv) > 1 and sys.argv[1] in ("checkpoint-clean", "scratch-clean"):
        return checkpoint_clean(sys.argv[2:], prog=f"python -m pipeline_runner {sys.argv[1]}")
    # LLM API settings are read from .env in the current directory. The batch
    # driver runs the child from the project root, so it finds the same file as
    # a manual invocation there.
    load_env_file(Path.cwd() / ".env", override=True)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.epilog = (
        "Subcommands: ingest-paper (upload approved files to NFS), prepare-batch "
        "(local cleanup script), observe (live overview), checkpoint-clean (NFS)"
    )
    parser.add_argument("--capability", required=True, choices=CAPABILITIES)
    parser.add_argument("--skills-dir", type=Path,
                        help="Private skills directory (default: X5_PIPELINE_SKILLS_DIR or repository pipeline-skills/)")
    paper_input = parser.add_mutually_exclusive_group(required=True)
    paper_input.add_argument(
        "--paper-dir", type=Path,
        help="Approved local paper directory staged once to E2B NFS by default",
    )
    paper_input.add_argument(
        "--paper-nfs", metavar="PATH",
        help="Existing paper/attachment directory on the assigned E2B NFS export, "
             "relative to it or as its full server:/path form. External paths are "
             "assumed immutable; add --paper-nfs-verify to hash-check one",
    )
    parser.add_argument("--paper-id", required=True)
    parser.add_argument(
        "--paper-nfs-sha256", default=None,
        help="Content SHA-256 when the final NFS path component is not the digest",
    )
    parser.add_argument(
        "--paper-nfs-verify", action="store_true",
        help="Hash-check an external NFS paper tree against --paper-nfs-sha256",
    )
    parser.add_argument(
        "--paper-local", action="store_true",
        help="Keep a --paper-dir archive local instead of staging it on NFS",
    )
    parser.add_argument("--run-dir", type=Path, help="Standalone run directory (without --workspace)")
    parser.add_argument("--workspace", type=Path, help="Local agent_workspace root for managed batches")
    parser.add_argument("--batch", help="Local batch name in --workspace")
    parser.add_argument("--run-id", help="Unique run name within the local --batch")
    parser.add_argument("--resume", action="store_true",
                        help="Continue an interrupted run in its existing run-dir from committed handoffs")
    parser.add_argument("--checkpoint-batch", default=None, metavar="BATCH",
                        help="Enable NFS checkpoints of authoring agent_workspace for this batch (or set X5_CHECKPOINT_BATCH)")
    parser.add_argument("--scratch-batch", default=None, metavar="BATCH",
                        help="Deprecated alias for --checkpoint-batch (or set X5_SCRATCH_BATCH)")
    parser.add_argument("--template", default=os.environ.get("X5_E2B_TEMPLATE_ID"))
    parser.add_argument("--pool", choices=["pilot", "production"], default="pilot")
    parser.add_argument("--model", default=os.environ.get("X5_CLAUDE_MODEL"),
                        help="Model for qualification, construction, verifier authoring and hackCheck (or X5_CLAUDE_MODEL)")
    parser.add_argument("--rollout-base-template", default=os.environ.get("X5_ROLLOUT_BASE_TEMPLATE"),
                        help="E2B base for audited task images and difficulty calibration")
    parser.add_argument("--rollout-model", default=os.environ.get("X5_ROLLOUT_MODEL"),
                        help="Model for difficulty calibration (default: the authoring model)")
    parser.add_argument("--sandbox-user", default="user")
    parser.add_argument(
        "--handoff-nfs-root", type=Path, default=os.environ.get("X5_HANDOFF_NFS_ROOT"),
        help="Use the mounted project NFS export for stage transfers (or X5_HANDOFF_NFS_ROOT)",
    )
    parser.add_argument("--stage-timeout", type=int, default=MAX_STAGE_TIMEOUT,
                        help=f"Per-authoring-stage deadline in seconds (60..{MAX_STAGE_TIMEOUT})")
    parser.add_argument("--run-timeout", type=int, default=21600, help="Hard timeout for this paper × capability in seconds")
    parser.add_argument("--agent-idle-sec", type=int, default=180, help="Warn after this many seconds without agent events")
    parser.add_argument("--observability-dir", type=Path)
    parser.add_argument("--max-turns", type=int, default=0,
                        help="Optional maximum agent turns; 0 (default) means no turn cap")
    parser.add_argument("--approved-input", action="store_true",
                        help="Confirm prior human authorization and safety screening of paper files")
    parser.add_argument("--reference-case", action="append", default=None, metavar="ID",
                        help="Stage specific original benchmark instruction.md files read-only for construction and "
                             "verification style alignment; repeatable and must match --capability (for example "
                             "x5-1-01). Default: every case of --capability")
    parser.add_argument("--no-reference-cases", action="store_true",
                        help="Do not stage original benchmark instruction.md files (staging is enabled by default)")
    parser.add_argument("--approved-reference-cases", action="store_true",
                        help="Confirm explicitly selected --reference-case files were manually safety-screened as "
                             "harmless and approved for model exposure; the default capability set does not need it")
    args = parser.parse_args()
    checkpoint_batch = (
        args.checkpoint_batch if args.checkpoint_batch is not None else args.scratch_batch
    )
    if checkpoint_batch is None:
        checkpoint_batch = os.environ.get("X5_CHECKPOINT_BATCH")
    if checkpoint_batch is None:
        checkpoint_batch = os.environ.get("X5_SCRATCH_BATCH")
    if (
        args.checkpoint_batch is not None and args.scratch_batch is not None
        and args.checkpoint_batch != args.scratch_batch
    ):
        parser.error("--checkpoint-batch and --scratch-batch disagree")
    workspace = None
    if args.workspace is not None:
        if not args.batch or not args.run_id or args.run_dir is not None:
            parser.error("--workspace requires --batch and --run-id instead of --run-dir")
        if args.observability_dir is not None:
            parser.error("Managed batch observability is stored under its intermediates directory")
        try:
            workspace = Workspace(args.workspace, args.batch, args.run_id)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
    elif args.run_dir is None or args.batch is not None or args.run_id is not None:
        parser.error("Use --run-dir or --workspace with --batch and --run-id")
    if args.paper_local and (args.paper_nfs is not None or args.paper_nfs_sha256 is not None
                             or args.paper_nfs_verify):
        parser.error("--paper-local cannot be combined with an NFS paper option")
    if args.paper_nfs_sha256 is not None and args.paper_nfs is None:
        parser.error("--paper-nfs-sha256 requires --paper-nfs")
    if args.paper_nfs_verify and args.paper_nfs is None:
        parser.error("--paper-nfs-verify requires --paper-nfs")
    if not args.approved_input:
        parser.error("Screen and authorize inputs before running, then pass --approved-input")
    if not safe_name(args.paper_id):
        parser.error("Paper ID must be a safe directory name")
    if args.no_reference_cases and args.reference_case:
        parser.error("--no-reference-cases cannot be combined with --reference-case")
    if args.no_reference_cases and args.approved_reference_cases:
        parser.error("--approved-reference-cases cannot be combined with --no-reference-cases")
    if args.reference_case and not args.approved_reference_cases:
        parser.error("Screen every reference case's instruction.md as harmless, then pass "
                     "--approved-reference-cases")
    if not args.template:
        parser.error("Set --template (or X5_E2B_TEMPLATE_ID)")
    if not args.rollout_base_template or not args.rollout_base_template.strip():
        parser.error("Set --rollout-base-template (or X5_ROLLOUT_BASE_TEMPLATE)")
    if not args.model or not args.model.strip():
        parser.error("Set --model (or X5_CLAUDE_MODEL)")
    if "/" in args.model and not args.model.startswith("anthropic/"):
        parser.error("Use an Anthropic model ID; for Messages gateways use ANTHROPIC_BASE_URL")
    rollout_model = (args.rollout_model or args.model).strip()
    if not rollout_model or ("/" in rollout_model and not rollout_model.startswith("anthropic/")):
        parser.error("Set --rollout-model (or X5_ROLLOUT_MODEL) to an Anthropic model ID")
    if not 60 <= args.stage_timeout <= MAX_STAGE_TIMEOUT or args.max_turns < 0:
        parser.error(f"stage-timeout must be 60..{MAX_STAGE_TIMEOUT} and max-turns must be 0 or positive")
    if args.run_timeout < 1 or args.agent_idle_sec < 1:
        parser.error("run-timeout and agent-idle-sec must be positive")
    if not re.fullmatch(r"[a-z_][a-z0-9_-]*", args.sandbox_user) or args.sandbox_user == "root":
        parser.error("Specify a non-root sandbox username")
    try:
        skills_dir = args.skills_dir.expanduser().resolve() if args.skills_dir else skills_directory()
        validate_skills(args.capability, skills_dir)
    except (ArtifactError, OSError, RuntimeError) as exc:
        parser.error(str(exc))
    if checkpoint_batch is not None:
        try:
            validate_batch(checkpoint_batch)
            if args.handoff_nfs_root is None:
                require_nfs_config()
        except ValueError as exc:
            parser.error(str(exc))
    handoff = None
    if args.handoff_nfs_root is not None:
        try:
            handoff = NFSHandoff(args.handoff_nfs_root)
            work_root = workspace.root if workspace else args.run_dir.resolve()
            if work_root == handoff.root or not work_root.is_relative_to(handoff.root):
                parser.error("Place the managed workspace or run directory under the NFS mount for recovery")
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
    if not os.environ.get("E2B_API_KEY"):
        parser.error("Configure E2B_API_KEY in the controller's environment")
    if not any(os.environ.get(key) for key in (
        "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN",
    )):
        parser.error("Configure a scoped Claude credential in the controller's environment")
    # Keep the dedicated token out of Harbor child processes and candidate
    # verifier.env placeholder resolution. Only the verification stages get it.
    verifier_base = os.environ.get("X5_VERIFIER_BASE_URL", "").strip()
    verifier_uses_primary = not verifier_base or verifier_base == "primary"
    verifier_token = os.environ.pop("X5_VERIFIER_AUTH_TOKEN", "").strip()
    if not verifier_uses_primary and not verifier_token:
        parser.error("Set X5_VERIFIER_AUTH_TOKEN in .env for the verifier authoring gateway")
    try:
        endpoint = ModelEndpoint.parse(os.environ.get("ANTHROPIC_BASE_URL") or DEFAULT_MODEL_URL)
        verifier_endpoint = (
            endpoint if verifier_uses_primary else
            ModelEndpoint.parse(verifier_base, variable="X5_VERIFIER_BASE_URL")
        )
    except ValueError as exc:
        parser.error(str(exc))
    verifier_model_id = os.environ.get("X5_VERIFIER_MODEL", "").strip() or args.model
    verifier = VerifierModel(
        verifier_model_id,
        verifier_endpoint, None if verifier_uses_primary else verifier_token,
    )
    for dependency, expected in {"harbor": "0.26.0", "e2b": "2.64.0"}.items():
        try:
            installed = version(dependency)
        except PackageNotFoundError:
            installed = None
        if installed != expected:
            parser.error(f"Install {dependency}=={expected} from pipeline_runner/requirements.txt")

    reference = None
    stored = None
    paper = args.paper_dir
    if args.resume:
        if workspace is not None:
            candidate = workspace.root / "papers" / args.paper_id
            if candidate.is_dir() and not candidate.is_symlink():
                stored = candidate
        elif args.run_dir is not None:
            candidate = args.run_dir.parent / f".{args.run_dir.name}.paper" / args.paper_id
            if candidate.is_dir() and not candidate.is_symlink():
                stored = candidate
    if stored is not None:
        try:
            reference = read_paper_reference(stored)
        except ArtifactError as exc:
            parser.error(str(exc))
        if reference is None:
            paper = stored
    if reference is None and stored is None:
        if args.paper_nfs is not None:
            try:
                require_nfs_config()
                reference = PaperNFS.parse(
                    args.paper_nfs, args.paper_id, args.paper_nfs_sha256,
                    verify=True if (
                        args.paper_nfs_verify or args.paper_nfs_sha256 is not None
                    ) else None,
                )
            except ValueError as exc:
                parser.error(str(exc))
        elif not args.paper_local:
            try:
                reference = read_paper_reference(args.paper_dir)
            except ArtifactError as exc:
                parser.error(str(exc))
            if reference is None:
                # Production default: stage the approved tree on NFS once, file
                # by file, instead of putting a controller-side archive in each
                # stage.
                try:
                    require_nfs_config()
                    reference = asyncio.run(
                        PaperIngest(args.template, args.pool).store(args.paper_dir, args.paper_id)
                    )
                except (ArtifactError, InfrastructureFailure, OSError, ValueError) as exc:
                    parser.error(f"Paper NFS ingest failed: {exc}")
    if reference is not None:
        try:
            require_nfs_config()
        except ValueError as exc:
            parser.error(str(exc))
        if workspace is not None:
            paper = reference
        else:
            try:
                paper = standalone_paper_reference(args.run_dir, reference)
            except (ArtifactError, OSError) as exc:
                parser.error(str(exc))

    references = None
    if not args.no_reference_cases:
        try:
            references = load_references(args.capability, args.reference_case)
        except (ArtifactError, OSError) as exc:
            parser.error(str(exc))

    backend = E2BBackend(
        template=args.template, pool=args.pool, model=args.model, timeout=args.stage_timeout,
        claude_user=args.sandbox_user, model_endpoint=endpoint,
        max_turns=args.max_turns or None, idle_sec=args.agent_idle_sec,
        paper_nfs=reference is not None,
        # Qualification and hackCheck use the authoring model; calibration uses
        # the configured rollout model.
        sage_model=args.model, verifier=verifier,
        handoff=handoff,
        batch=workspace.batch if workspace is not None else None,
        run_id=workspace.run_id if workspace is not None else None,
    )
    # Harbor's ATIF converter can price tokens using LiteLLM's local cost map.
    # Do not let loading that optional map make an outbound request by default.
    os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    try:
        scratch = None
        if checkpoint_batch:
            if handoff is None:
                scratch = ScratchNFS(args.template, args.pool, checkpoint_batch)
            else:
                scratch = MountedScratchNFS(handoff.root, checkpoint_batch)
        runner = Pipeline(backend, harbor_lint,
                          observability=workspace.observability if workspace else args.observability_dir or DEFAULT_ROOT,
                          run_timeout=args.run_timeout, scratch_store=scratch,
                          reference_cases=references, workspace=workspace, skills_dir=skills_dir,
                          regression=gate_on_local_disk if handoff else partial(gate, samples_only=True),
                          validate_regression=partial(validate_handoff, samples_only=True), calibrate=RolloutCalibrator(
                              model=rollout_model,
                              base_template=args.rollout_base_template, pool=args.pool, model_endpoint=endpoint,
                          ))
        result = asyncio.run(run_until_interrupted(
            runner,
            capability=args.capability, paper=paper, paper_id=args.paper_id,
            run_dir=workspace.run_dir if workspace else args.run_dir, resume=args.resume,
        ))
    except KeyboardInterrupt:
        return 130
    except (ArtifactError, OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))
    return {"passed": 0, "failed": 1, "error": 2}[result["status"]]


if __name__ == "__main__":
    raise SystemExit(cli())
