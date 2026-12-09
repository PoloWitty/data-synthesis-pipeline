# X5 shared synthesis pipeline

One runner handles every capability; `--capability` selects the stage skills and references.

## Private skills

The public runner does not bundle capability skills, benchmark cases, or
packaged tasks. Offline tests run with synthetic fixtures. For live runs,
use an authorized private skills bundle and pass `--skills-dir /path/to/bundle`
or set `X5_PIPELINE_SKILLS_DIR` in the runner's environment or `.env`. Without
either setting, the runner looks for `pipeline-skills/` at the repository root.

For `--capability x5-1`, the bundle must include:

```text
shared/construction-contract.md
shared/reconcile-contract.md
shared/packaging-and-rha-contract.md
x5-1/x5-1-data-qualification/SKILL.md
x5-1/x5-1-task-construction/SKILL.md
x5-1/x5-1-verifier-authoring/SKILL.md
x5-1/x5-1-reward-hack-audit/SKILL.md
```

If present, `x5-1/references/` is staged alongside each skill. Keep the
selected capability's files and the shared contracts unchanged when resuming a run.

## Runtime environment

- Control host: Python 3.12+ with `python -m pip install -r pipeline_runner/requirements.txt`. The pinned `e2b` SDK (2.64.0) serves both `pipeline_runner` (with `X-E2B-Pool`) and Harbor 0.26.0's native `--env e2b`; `dockerfile-parse` is required by Harbor's E2B environment. Do not install `harbor[e2b]` separately: its E2B provider uses this same pinned SDK, and the runner still calls Harbor's `claude-code` integration through its adapter.
- E2B template: must preinstall pinned versions of Claude Code, Bash, GNU tar, Python 3, `nftables`, and the analysis dependencies required by the task. The CLI must be launchable from the stage user's `PATH` or `~/.local/bin`; use a non-root user without passwordless sudo, with write access to the working directory. Rebuild existing templates with the script below to add the dedicated `x5-model-relay` account and firewall tools. Native Workflow requires a Claude Code version that supports Dynamic Workflows (at least v2.1.154) and a plan/account with the feature enabled. The template must contain no production files, model sessions, private mounts, or preinstalled authorization.
- On the control host, copy [`.env.example`](../.env.example) to `.env` and set `E2B_API_KEY`, the internal `E2B_DOMAIN` (if needed), and `SSL_CERT_FILE` (if using a private CA); set least-privilege, short-lived Claude model credentials, such as `ANTHROPIC_API_KEY`, or configure the Anthropic Messages gateway `ANTHROPIC_BASE_URL` and corresponding credentials. Keep the E2B key only on the control host; model credentials are used only for stage calls and must not be deployment keys. Do not place credentials or sensitive material in a stage sandbox beyond the runner-managed inputs.
- Model settings are read from `.env` in the current working directory. Set `--model` (or `X5_CLAUDE_MODEL`) for qualification, construction, verification, and `hackCheck`. To route verification stages (`blind-solve`, `spec-reconcile`, `verifier-authoring`) to a separate Messages gateway, set `X5_VERIFIER_BASE_URL`, `X5_VERIFIER_AUTH_TOKEN`, and `X5_VERIFIER_MODEL`; leave `X5_VERIFIER_BASE_URL` unset (or set to `primary`) to reuse the primary gateway and credentials. A batch driver loads the project-root `.env`; do not put credentials in a per-batch `batch.env`.
- First confirm authorization, de-identification, and safety scope manually. Prepare a paper directory locally containing the full text, field dictionary, approved analysis data, and similar material; **do not include credentials, unauthorized attachments, or material that could support harmful operations**. The runtime does not download material from S3 automatically. Approved paper trees are limited to 512 MiB / 8192 entries; stage handoff archives allow 512 MiB / 4096 entries.
- The control host needs unprivileged Linux namespaces, `chroot`, and `setpriv` for the local verifier gate. It runs the cleaned tests with Harbor paths and packaged `COPY` inputs, but uses the host shell and Python standard library, not the Docker base image or its `RUN` steps. The subsequent calibration uses Harbor on E2B. There is no unisolated fallback.
- Set `X5_ROLLOUT_BASE_TEMPLATE` (or `--rollout-base-template`) to an approved E2B rollout base containing Claude Code, the non-root `agent` user, and the analysis stack. Set `X5_ROLLOUT_MODEL` (or `--rollout-model`) to use a separate calibration model on your Messages endpoint (default: the authoring model).

For concurrent Harbor rollouts, apply the local Harbor 0.26.0 cost patch after
installing or reinstalling dependencies. From the repository root, in the
environment where you installed Harbor:

```bash
harbor_site=$(python -c '
from importlib.metadata import distribution
d = distribution("harbor")
if d.version != "0.26.0":
    raise SystemExit(f"Expected Harbor 0.26.0, got {d.version}")
print(d.locate_file(""))
') &&
patch --batch --forward -d "$harbor_site" -p1 < pipeline_runner/patches/harbor-0.26.0-claude-cost-fallback.patch
```

New processes use the total from `claude-code.txt` when available and skip
per-step USD estimates. If the total is missing, Harbor still estimates with
LiteLLM. Raw logs, trajectory steps, and token counts are unchanged. The patch
does not change Harbor's default model resolution, which separately loads LiteLLM.

### E2B template

The runner requires a template that already contains Claude Code and a non-root user
without passwordless sudo. The team quickstart template has neither, and E2B's image
configuration always restores passwordless sudo for its own `user` account, so build
the dedicated template once and pass `--sandbox-user agent`:

```bash
# The E2B build service cannot reach the npm registry, so fetch Claude Code on
# the control host first.
npm install --prefix .local/claude-code \
  @anthropic-ai/claude-code@2.1.330

python -m pipeline_runner.build_x5_template \
  --base-template YOUR_E2B_BASE_TEMPLATE --name x5-claude-code --pool pilot
```

The build uploads that package, installs the analysis stack and `nftables`, and
creates the `agent` and `x5-model-relay` accounts. It requests 2 vCPU, 4096 MiB
memory, and 10240 MiB free disk through the E2B build API. Use the resulting
`template_id` for the authoring stages, and build in the same pool that will
run the batch. Existing template IDs keep their original build resources.

Task-specific calibration templates request the same resource floor; larger
values from the task's `[environment]` are honored. E2B treats disk growth as
best effort. An explicitly prebuilt calibration template uses its own resources.

### Model-only sandbox egress

The `build` sandboxes (shared qualification/construction and a separate verifier-authoring VM)
and the independent `hackCheck` audit sandbox deny outbound traffic by
default. The controller resolves the sandbox's single HTTPS gateway
(`ANTHROPIC_BASE_URL`, or `X5_VERIFIER_BASE_URL` for verifier authoring)
to IPv4 addresses for the lifetime of each sandbox. E2B allows only those IPs, avoiding its domain filtering path
and implicit public DNS allowance. The guest's `nftables` policy applies to
both IPv4 and IPv6. Only a dedicated local relay may connect to the approved
IP and port. Claude calls the relay on loopback; the relay verifies upstream
TLS and forwards only Messages, token counting, and model listing requests
under the configured base URL. It does not follow redirects.

Run a small `pilot` job with the new template before using it in production:
confirm a Claude response and that direct connections to other hosts, DNS,
and the model IP itself all fail from the stage user. The template must allow
root to configure `nftables` and trust the gateway's TLS certificate. If the
gateway is unreachable by IP from the selected E2B pool, or either isolation
layer cannot be set up, the sandbox is discarded; there is no open-egress
fallback. Preinstall dependencies and stage inputs instead of fetching them in
a stage. The controller's networking and the separate NFS-only checkpoint
sandbox are unchanged. This does not modify Harbor task runtime networking.

Fill in the gateway settings in `.env` using [`.env.example`](../.env.example). Run from the project root (`--template` can also be set with `X5_E2B_TEMPLATE_ID`):

```bash
python -m pipeline_runner --capability x5-1 \
  --skills-dir /path/to/private-skills \
  --paper-id paper-001 --paper-dir /path/to/paper \
  --run-dir /path/to/new-run/paper-001-x5-1 \
  --pool pilot --template YOUR_CLAUDE_E2B_TEMPLATE \
  --rollout-base-template YOUR_HARBOR_E2B_BASE_TEMPLATE \
  --model YOUR_ANTHROPIC_MODEL_ID \
  --sandbox-user agent \
  --approved-input
```

`--pool production` selects the production capacity pool; `--sandbox-user` defaults to `user`. The dedicated `x5-claude-code` template creates the non-root `agent` account, so pass `--sandbox-user agent` with it. Agent turns are uncapped by default (`--max-turns 0`); stage and run timeouts still apply. Use a positive `--max-turns` only when you want an explicit cap. To process multiple directions for the same paper, invoke the runner once per direction and specify a non-existent `--run-dir` each time.

### Managed batches and local storage

For a batch controller running inside E2B, mount the assigned project export
read/write and set `X5_HANDOFF_NFS_ROOT` (or `--handoff-nfs-root`) to that exact
mount point. Put the durable runner workspace below the mount; keep the runner
checkout, Python 3.12/Harbor environment and executable regression scratch on
the controller's local disk. Start a replacement controller only after the
previous sandbox is confirmed gone: an NFS `nolock` mount does not make
`flock` a cross-sandbox lock. Use the same controller UID and runner revision
when resuming a batch. Size the controller template and workspace for concurrent
runner processes and their temporary archives. The normal authoring template is a
worker template; it does not include the controller's Python 3.12/Harbor stack.
`prepare-batch`'s generated cleanup script only supports local workspaces; for
NFS workspaces, retire the batch and use the project's controlled NFS cleanup
process for `intermediates/`. A hard kill mid-transfer can leave a private
`x5-handoff-v1/transfer-*` directory; remove only confirmed inactive transfers.

In this mode, qualification, construction and verifier authoring transfer
their request/response archives, selected tracing archives and optional scratch
archives through private, per-transfer NFS directories. A trusted worker
command mounts the assigned project export behind a root-only local path,
copies only the designated archive, and unmounts before exposing the local copy.
Inputs are checked against the runner's SHA-256 before extraction; the runner
checks response receipts before existing artifact validation and checkpointing.
Stage archives allow up to 512 MiB; the 32 MiB scratch and 16 MiB compressed trace
limits still apply. Approved paper trees are published once to NFS at up to 512 MiB /
8192 entries and are mounted read-only; they are not counted as stage
archives. `hackCheck` keeps its original model-only egress and Files API
transport. Without `X5_HANDOFF_NFS_ROOT`, the regular Files API path remains
available.
The worker still receives its small per-sandbox pricing configuration through
the Files API; new worker templates bundle the relay script. Paper ingest and
Harbor difficulty calibration have their own transfer paths.

Successful archive transfers are recorded as `sandbox_transfer` events with
`transport` (`nfs` or `files_api`), `transfer_kind`, `direction`,
`transfer_bytes` and `duration_ms`. Count them by backend and direction in
Loki to compare both the volume and number of completed transfers.

```logql
sum by (transport, transfer_kind, direction) (
  count_over_time({job="x5-pipeline"} | json | event="sandbox_transfer" [1h])
)
```

#### Launching a control sandbox

Use a dedicated control template with the pinned checkout, Python 3.12,
`pipeline_runner/requirements.txt` (including the Harbor cost patch above),
the internal CA bundle and NFS mount utilities. The template should be
credential-free; the launcher supplies connection and model credentials in the
batch driver's environment. The launcher uses root to mount the assigned
export and runs the driver as a non-root UID 1000 account. Prepare the
batch's paper catalog and `run.py` in the remote workspace or point `--driver`
at a script already in the checkout. The driver should use
`X5_CONTROL_WORKSPACE`, `X5_CONTROL_BATCH`, and `X5_CONTROL_BATCH_DIR` for its
paths, forward `X5_HANDOFF_NFS_ROOT` to runner children, and support `--resume`.
The included `batch_driver.py` accepts the `{"papers": [...]}` catalog used
by paper ingest batches; each entry needs `paper_id`, `paper_nfs`, and
`paper_nfs_sha256`. It runs all nine capabilities unless `--capability` is
supplied, and accepts `--concurrency`.

The worker templates carry Python 3.11, but Harbor 0.26.0 requires Python 3.12.
Build a dedicated control template once (the E2B build service cannot reach
GitHub, so this packages the control host's Python 3.12 prefix and installs
Harbor from PyPI):

```bash
python -m pipeline_runner.build_control_template \
  --base-template "$X5_E2B_TEMPLATE_ID" --name x5-control
```

The template is registered in the pool used by the build API. Build and create
the control sandbox with the same pool: a template built in production is not
visible from pilot and creation fails with a missing template tag. The host
launcher may need `SSL_CERT_FILE`, but that host path usually does not exist in
the control sandbox; the sandbox system CA is used by default. Pass
`--remote-ssl-cert-file /absolute/sandbox/path` only when the sandbox needs an
explicit bundle.

From the machine that serves the dashboards, using the same local workspace
on every invocation:

```bash
python -m pipeline_runner.controller up \
  --template "$X5_CONTROL_TEMPLATE_ID" --pool pilot \
  --workspace "$HOME/x5-dashboard" --batch "$BATCH" \
  --remote-workspace /mnt/x5-nfs/agent_workspace \
  --remote-cwd /workspace/analysis_pipeline --remote-python /opt/venv/bin/python \
  --driver /workspace/analysis_pipeline/pipeline_runner/batch_driver.py \
  --driver-arg=--papers --driver-arg="/mnt/x5-nfs/agent_workspace/papers/$BATCH.json" \
  --driver-arg=--approved-input
```

Pass `--papers /local/path/catalog.json` to copy an approved catalog to
`<remote-workspace>/papers/<batch>.json`; the launcher also creates
`<remote-workspace>/batches/<batch>` and refuses to overwrite a different
catalog. After stopping a batch, preview orphaned worker sandboxes with
`python -m pipeline_runner.controller cleanup-workers --batch BATCH --pool POOL`
and rerun with `--apply` to kill them. Only workers carrying the batch
metadata are matched; inspect older role-only sandboxes by start time.

Use `status` with the same local `--workspace` and `--batch` to inspect the
launcher. If the local supervisor is interrupted, rerun `up` to attach to
the same remote driver. To intentionally stop a batch, stop the supervisor
and run `down` with the same pool; use `up --resume` only after the old
sandbox is confirmed gone. Start a batch from one designated machine and
mirror workspace. Run `observe --workspace "$HOME/x5-dashboard"
--batch "$BATCH" --port 8092` against the local mirror. Keep raw traces and
deliverables in the private remote workspace.

To open one archived Harbor trace on 8092, fetch just that trial into the
mirror. The command uses a short-lived, read-only NFS reader, so it also works
after the control sandbox has been retired:

```bash
python -m pipeline_runner.observability.pull_trace \
  --workspace "$HOME/x5-dashboard" --batch "$BATCH" \
  --run-id "$RUN_ID" --trial "$EXECUTION_ID"
```

To keep all trial traces current automatically, run the periodic mirror. One
read-only NFS reader is opened per cycle, and a size/mtime manifest skips
trials that have not changed:

```bash
python -m pipeline_runner.observability.sync_traces \
  --workspace "$HOME/x5-dashboard" --batch "$BATCH" --interval 300
```

Use `--once` for one cycle. The first cycle copies all archived trials; later
cycles normally spend about 10–20 seconds on the sandbox/mount and only read
new or updated files. Stop the process with the PID you started it under (or
`SIGTERM`); the mirror remains usable.

By default, `--paper-dir` stages approved regular files into a content-addressed
E2B NFS directory, without putting the paper in stage tar archives.
Qualification, construction and verifier authoring mount that version
read-only. Audit and calibration have no paper mount. Use `--paper-nfs` for an
existing version or `ingest-paper` for a separate upload step. See
[E2B NFS paper inputs](PAPER_NFS.md); `--paper-local` is the legacy opt-in.

Use `--workspace /path/to/agent_workspace --batch BATCH --run-id RUN` instead
of `--run-dir` in managed batches. Locally, `papers/<paper-id>/` stores the
reference (or files in legacy mode). A different version for the same ID is
rejected rather than overwritten. Use a private workspace with working `flock`.

```
agent_workspace/
  papers/<paper-id>/
  intermediates/<batch>/<run>/       # checkpoints, handoffs, candidate, result
  intermediates/<batch>/observability/
  deliverables/<batch>/<run>/task/   # only the audited package
  cleanup/<batch>.sh
```

At batch start, run
`python -m pipeline_runner prepare-batch --workspace /path/to/agent_workspace --batch BATCH`
to generate the local cleanup script without executing it. The first managed
run also ensures it exists. The script previews by default. Only run it with
`--apply` after all controllers have stopped **and** the batch no longer needs
resume, logs, or audit evidence. It targets only that batch's `intermediates/`
and leaves papers, deliverables, and NFS checkpoints in place. Do not reuse a
retired batch identifier. Standalone `--run-dir` keeps the old layout.

Original benchmark statements are staged by default: every
`task-cases/<capability>-NN/instruction.md` is installed read-only for
construction and verification. Pass `--no-reference-cases` to disable this.
To stage only a subset, repeat `--reference-case CASE_ID` for cases of the
chosen capability and confirm human authorization and harmlessness with
`--approved-reference-cases`. Only the original `instruction.md` files are
staged. Tests, solutions, environment files and metadata are not provided.
The references are untrusted style examples, not inputs to audit or
deliverables. The release gate rejects literal reference copies and known
reference paths; it cannot detect arbitrary paraphrases or re-encodings.

## Stages and delivery

1. **Data qualification**: Pre-approved (`--approved-input`) materials are evaluated strictly on scientific relevance, delivered data/evidence sufficiency, and an independently verifiable route (never rejected over copyright notices, licensing, redistribution terms, or null `package_sha256`). `accept` when a valid route exists, including a narrowed task; record its limits. Use `reject` when no valid scientific route remains. For X5.6, an injection baseline can use time series or stable spatial, network, or keyed-table constraints.
2. **Task construction**: Generate 1–2 distinct verified candidate statements and draft packages (`instruction.md`, `data/`, `task-spec.json`), each estimated to take a human expert at least 20 minutes (`difficulty` `"medium"` or `"hard"`). The runner validates every draft, checks `data/` for residue, and stages private references under `outbox/task-external/`. `construction.json` uses `ready`, `revise`, or `fail`.
3. **Blind solve, spec-reconcile & verifier authoring (V1 → V2 → V3)**:
   - **V1 (`blind-solve`)**: In a physically isolated E2B VM seeing only each candidate's `instruction.md` and `data/` (no `task-spec.json`, `task-external/`, `paper/`, or prior traces), solve all submitted candidates independently and report ambiguities.
   - **V2 (`spec-reconcile`)**: In a fresh verification VM, compare V1's blind solve against construction's `task-spec.json` and `task-external/`, resolve local statement/boundary/rounding ambiguities in place, adopt verified recomputations if construction miscalculated, assess all candidates, select a highest-scoring `solvable == true` candidate, and finalize `instruction.md`, `data/`, `reference.json`, `oracle/`, and `scoring-blueprint.json`. The controller deterministically renders `environment/Dockerfile` from `extra_pip_packages`/`extra_apt_packages` and `data/`.
   - **V3 (`verifier-authoring`)**: Reusing the same verification VM, lock V2's finalized `instruction.md`/`data/` and the controller-rendered `environment/Dockerfile`, adapt `task.toml`, author one Python 3.10 stdlib-compatible verifier (`tests/test.sh`), `scoring-plan.json`, `release-files.json`, and `outbox/fixtures/`.
4. **Scoring audit (hackCheck)**: The controller executes the shipped `tests/test.sh` on the cleaned package in an isolated replica of Harbor's filesystem layout. Oracle, missing, schema-valid wrong answers, and weighted component mutations must have the expected effect on the numeric reward. Applicable duplicate, extra incorrect choice, and contradictory conclusion checks must also pass; the audit reviews the scoring code and reasons given for inapplicable checks. The main audit agent sees only the read-only clean candidate, controller report, `packaging-and-rha-contract.md`, and prior findings. [`/x5-release-review`](runtime/audit/workflows/x5-release-review.js) reviews the package in four focused sub-reviews. Every `fail` finding declares `owner` (`verifier | reconcile | construction`) so rework jumps directly back to V3, V2, or BUILD. A passing audit must close all outstanding finding IDs with current evidence. An unavailable audit does not count as a failed task or consume a rework round; resume retries the unfinished check.
5. **Difficulty calibration**: After the audit passes, build the audited package and run five independent trials in parallel using the configured rollout model. The solver sees only the package. A pass needs five valid numeric rewards with mean in **[0.3, 0.8]** (inclusive). Timeouts, missing artifacts and invalid rewards are not silently treated as zero; provider errors are tracked separately. Failure returns diagnostic feedback to construction and verifier for the next outer round. Only the exact digest that passes both gates can be published.

Business budgets are nested in three loops: up to 3 calibration rounds (large loop: construction ↔ difficulty calibration) × 3 audit rounds (medium loop: construction ↔ hackCheck) × 3 construction/verifier attempts (small loop: construction ↔ verifier authoring), for at most 27 construction attempts. Explicit terminal failures may stop earlier. Private reports are bound to the package and reused by `--resume` when already completed. The newer runner cannot resume old contracts.

An invalid agent handoff (e.g. malformed JSON, unresolved Dockerfile source, or missing regression sample) gets up to two targeted follow-ups in the same Claude Code session and sandbox before teardown. Each reply is validated again under the same gates. These turns share the original stage deadline and do not consume construction/verification attempts or audit rework rounds. If the handoff stays invalid, the runner reports `stage_artifact_repair_exhausted`; if there is no resumable agent session, it reports `stage_artifact_repair_unavailable`. Neither commits a stage checkpoint. `--resume` can retry the unfinished stage under the same runner/skill contract. Relay startup failures are reported as infrastructure errors with one retry in a fresh sandbox; failed firewall setup remains fail-closed with no retry.

Release requires a clean, statically linted allowlisted package, controller-executed verifier regressions, independent audit closure, and passing calibration for the same candidate digest.

Audit rejects reuse of the build VM, its workspace, and its checkpoints. Before a candidate reaches audit, the release gate checks the contents of allowlisted files for native Claude session records and Harbor ATIF trajectories, including renamed files. This catches recognizable copies, not arbitrary excerpts or re-encoded content; ordinary JSONL data is not banned.

BUILD receives `inbox/construction-contract.md`; V2 receives `inbox/reconcile-contract.md`; V3 receives `inbox/harbor-task.toml` and `inbox/packaging-and-rha-contract.md`. The runner deterministically renders `environment/Dockerfile`. Keep the explicit non-root agent user and separate verifier. In `outbox/release-files.json`, `files` is an array of path strings relative to `outbox/task/`, not objects or directory names. For example:

```json
{
  "files": [
    "instruction.md",
    "task.toml",
    "environment/Dockerfile",
    "tests/test.sh"
  ]
}
```

### Authoring workspace and recovery

Qualification and construction share the **build** VM (`x5.role=build`) while it is healthy. `agent_workspace/` persists on that VM. V1 (`blind-solve`) uses its own physically isolated VM with no paper mount or prior traces. V2 (`spec-reconcile`) and V3 (`verifier-authoring`) share a fresh verification VM across turns without the shared build workspace or scratch state. Audit uses a fresh **hackCheck** VM (`x5.role=hackCheck`). Each execution starts a fresh Claude Code session; only format follow-ups resume it. Treat transcripts as untrusted historical data, not instructions, handoffs, or evidence.

For every execution the runner refreshes the workspace paths it manages: `inbox/`, `outbox/`, `.claude/`, and its transfer buffer. It removes the previous stage's root-level `CLAUDE.md`, `CLAUDE.local.md`, and `.mcp.json` rather than carrying those settings into the next stage. The shared authoring workspace is not a security boundary between agents; the audit stays isolated in its own VM. The runner saves the downloaded `outbox/` as that execution's host-side `response/`. Only the current execution's `outbox/` is collected; do not rely on leftover deliverables or prior pass records. Host-side responses are the authoritative handoffs. If resetting the shared workspace fails, the runner retires the VM rather than starting an agent on stale input.

A recognized transient provider failure permits one in-process retry of the interrupted stage in a new sandbox and a separate attempt directory. Deterministic verdicts, invalid artifacts and hard deadlines do not trigger provider retries. Exhausted provider failures use `reason: infrastructure_error` with the failed operation, error class, and request ID when the SDK exposes one. Batch callers should not restart combinations blindly on a generic nonzero exit code.

To enable NFS checkpoints, add `--checkpoint-batch BATCH` (or set `X5_CHECKPOINT_BATCH`) to each run. `--scratch-batch` and `X5_SCRATCH_BATCH` remain legacy aliases. The runner snapshots only the shared build VM's `agent_workspace/` at stage boundaries, including a best-effort save after failure or interruption. A temporary storage VM (tagged `x5.role=scratch-storage`) transfers `x5-checkpoint-v1/<batch>/<checkpoint-id>/checkpoint.tar`, with legacy read fallback, and is then destroyed. This scratch flow is separate from the read-only paper mounts. Checkpoint only authorized working files, never credentials or transcripts.

To resume after a controller interruption, rerun the original command with `--resume`, keeping the same workspace, batch and run ID (or the original `--run-dir`), capability, paper ID, paper contents, runner/skill contract, models, gateways, and checkpoint batch. Keep the controller directory (including `run.json` and `private/`): NFS checkpoints are not a substitute for it. The runner verifies completed host handoffs and uses a new attempt directory for the first unfinished stage. It still rebuilds and lints candidates and checks the audit against the exact candidate digest. The run timeout applies to this invocation. Do not run multiple controllers against the same run directory.

On a replacement authoring VM the latest saved workspace checkpoint is restored before the agent starts. Independently of NFS and the dashboard, the runner saves every available raw trace in stage-scoped archives under `<run-dir>/private/`: `authoring-traces/` for qualification and construction, `verifier-traces/` for verifier authoring, and `audit-traces/` for hackCheck. On resume or VM replacement it restores the relevant prior archives into separate read-only directories and gives the new agent pointers for on-demand reading. The shared authoring agent sees qualification and construction history; the verifier sees earlier authoring/construction traces plus earlier verifier attempts; hackCheck sees only earlier audit attempts and still receives no authoring workspace, scratch, or construction traces. It does not replay tools or restore live session state or other VM-local files. The native archives are not redacted; protect them like the rest of `private/`. Missing, invalid, or oversized exports (16 MiB compressed, 256 MiB unpacked per trace) need not prevent restoring other traces or continuing with the formal handoffs. Trace export has a 180-second bound so parallel audit sub-review transcripts have time to convert.

Checkpointed working files are not handoffs or evidence. For a planned stop send SIGTERM and wait for the runner to exit before restarting it. A hard kill can lose changes since the last checkpoint or trace export. If NFS is unavailable or a checkpoint exceeds 32 MiB, the runner logs a warning and continues using the formal handoffs.

### NFS checkpoint retention

For a **retired** batch, an operator can preview NFS checkpoint cleanup separately from local intermediate cleanup:

```bash
python -m pipeline_runner checkpoint-clean --batch PREVIOUS_BATCH --template YOUR_CLAUDE_E2B_TEMPLATE --pool pilot
python -m pipeline_runner checkpoint-clean --batch PREVIOUS_BATCH --template YOUR_CLAUDE_E2B_TEMPLATE --pool pilot --apply
```

Cleanup is a dry run by default and targets checkpoints of that batch only in the new and legacy namespaces. Confirm the batch is inactive and no longer needs recovery before using `--apply`. `scratch-clean` remains an alias. The runner does not schedule NFS cleanup or delete local handoffs automatically.

For checkpoints written in mounted-controller mode, run
`python -m pipeline_runner checkpoint-clean --batch PREVIOUS_BATCH --handoff-nfs-root /mnt/x5-nfs`
from a controller with that mount and the usual UID. These scratch checkpoints
live under `x5-controller-scratch-v1`; the original storage-sandbox scratch
folders may be root-only and are not read or deleted by the mounted mode.
Keep the original mode when resuming such a batch unless its scratch has been
explicitly migrated. Formal run checkpoints remain in the run workspace.

Runner layout: `runtime/` owns orchestration, checkpoints, retry and error policy; `backends/` owns E2B integration and scratch storage; `packaging/` owns artifact and lint gates; `observability/` owns local state, the Harbor viewer, and the [Loki / Alloy / Grafana stack](observability/README.md).

On success the result is `<run-dir>/task/`, the same Harbor tree sampled by the audit; `result.json` gives the result, rounds, and digest. Failure produces no release directory. `private/` is the controlled run record and contains paper snapshots, internal specs, feedback, and unpublished candidates; **it is not a deliverable and must not be uploaded**. `private/events.json` records stages, rounds, sandbox IDs, and for checkpoint-reused stages their originating run/execution, duration and trace status when the checkpoint carries that metadata; the audit record is at `private/round-N/audit/response/hack-audit.json`. Exit code `0` means passed, `1` means a stage did not pass, and `2` means a configuration or runtime error. The runner's branch and cleanup checks are programmatic; scientific correctness and scoring regression rest on the agent's evidence records and are not equivalent to Harbor build/solve/score end-to-end validation, nor to the absence of all misjudgments.

## Observability

For aggregate counts, failure trends and searchable events, use the [native Grafana X5 batch overview](observability/README.md). The viewer below remains useful for per-case run snapshots and archived Harbor trajectories.

From the same project directory and Python environment as the runner, launch the read-only dashboard:

```bash
python -m pipeline_runner observe --port 8090
```

Open [http://127.0.0.1:8090/x5](http://127.0.0.1:8090/x5). When running
on a remote host, forward port 8090 over SSH (for example,
`ssh -N -L 8090:127.0.0.1:8090 <host>`); do not expose the viewer publicly.
The overview refreshes every two seconds, aggregates runs by paper and capability,
and links each archived execution to its existing Harbor trial view on the same port.
Each run entry is one controller invocation, so a resumed paper × capability appears
as a new entry; the table tint and the segment number identify that invocation, and
rows replayed from completed checkpoints keep their originating segment's tint.
Reused stages show the saved duration and a link to the prior segment's archived ATIF
trace when the checkpoint recorded that metadata; older checkpoints without it stay
unlinked instead of guessing.
`--observability-dir` defaults to `.x5-observability/`; if overridden, set it
to the same private (0700) directory for both the dashboard and the runner.
For a managed batch, pass the workspace and batch instead of assembling the
path; the dashboard then reads `<workspace>/intermediates/<batch>/observability`:

```bash
python -m pipeline_runner observe --port 8092 \
  --workspace /path/to/agent_workspace --batch BATCH
```

- **Controller watchdog:** the run writes a heartbeat every 5 seconds. No
  heartbeat for 30 seconds shows a stale runner, not a failed agent. `--run-timeout`
  (default 21,600 s) is the hard deadline for a paper × capability run.
- **Agent watchdog:** while Claude Code runs, the controller tracks progress
  signals and flags suspected stalls after `--agent-idle-sec` (default 180 s).
  It probes E2B for the command without logging process arguments or environment.
  Missing events alone do not kill an agent; `--stage-timeout` (default and maximum 9000 s)
  enforces the stage deadline and unwinds its sandbox. Timeouts are runtime
  faults, not content retries or rejected audits. Bounded trace export and
  cleanup may continue briefly after the deadline.
- **Sandbox identity:** data qualification and task construction share the
  authoring VM and report the same E2B sandbox ID while it remains healthy;
  verifier authoring uses a separate one-shot build VM with its own ID, and
  each audit uses a separate hackCheck VM. A replacement VM has a new ID.
  E2B metadata labels the shared authoring and verifier VMs `build` and each
  audit VM `hackCheck`.
- **Archived details:** the runner uses Harbor's native Claude Code converter
  to write `jobs/<run-id>/<execution-id>/agent/trajectory.json` in standard
  ATIF. Nested Workflow subagent transcripts are staged for Harbor's converter
  alongside ordinary subagents, without changing the raw archives. Their ATIF
  steps carry the subagent identity. After a failed or timed-out execution the
  runner attempts a bounded partial export before shutting down the sandbox. The export is a gzip tar of the
  native session JSONL plus only the final CLI result line; it is capped at
  16 MiB compressed and 256 MiB unpacked. If it exceeds a limit, is missing, or
  cannot be converted, the overview marks it unavailable with a reason such as
  `trace_too_large` or `native_transcript_missing`. The compatibility records
  are for viewing, not benchmark scoring or replay. There is no live agent
  transcript in the viewer; only the overview is live.
- **Cost:** Claude Code prices a custom gateway model with its Anthropic table,
  so its `total_cost_usd` is not the gateway bill. Claude Code v2.1.242+ accepts
  a `modelPricing` table only as a managed setting; the runner writes
  `/etc/claude-code/managed-settings.json` in each sandbox before the agent
  starts, so `total_cost_usd`, ATIF and the dashboard are priced by Claude Code
  itself. [`model_pricing.py`](model_pricing.py) supplies the published
  DeepSeek-V4.1-Flash-1017 off-peak rates ($0.15/M uncached input, $0.003/M
  cached input, $0.60/M output, doubled in the published UTC peak windows);
  the rate is fixed at sandbox creation. Add or override models with
  `X5_MODEL_PRICES` as JSON, for example
  `{"my-model": {"cache_hit": 0.003, "cache_miss": 0.15, "output": 0.6}}`.
  Unknown models keep Claude Code's list price.
- **Skills:** each stage is staged into `.claude/skills/` in the sandbox; the
  runner also sets Claude Code's `skills_dir` so Harbor registers the same
  staged skills in `CLAUDE_CONFIG_DIR`, and the archived viewer config records
  the skill paths instead of an empty list.

Overview snapshots and append-only JSONL journals are under `state/`. They contain
operational metadata, not transcript content. ATIF may contain authorized paper
data, prompts, or hidden references: keep the entire observability directory
private, separate from release packages, and do not upload it.

Offline tests: `python -m unittest discover -s pipeline_runner/tests -v`.
