# Analysis Pipeline Runner

> (Work in Progress) A general data synthesis pipeline that turns approved research papers into RL Harbor task packages.

The pipeline converts approved scientific papers (full text, tables, datasets, and optional author code) into verified, difficulty-calibrated Harbor task packages across nine capabilities (`x5-1`–`x5-9`). Every package must pass deterministic clean-room regression, an isolated reward-hack audit, and multi-trial blind difficulty calibration before delivery.

![Pipeline overview](pipeline_runner/docs/pipeline-overview.png)

- [Runner setup, templates, and operations](pipeline_runner/README.md)
- [Paper staging on E2B NFS](pipeline_runner/PAPER_NFS.md)
- [Observability (Alloy / Loki / Grafana)](pipeline_runner/observability/README.md)
- [`typedgraph2env`: graph-first Harbor 1.4 synthesis pipeline (with bundled skills)](typedgraph2env/README.md)

## Included Pipelines

This repository hosts two standalone RL task synthesis pipelines targeting Harbor 0.26.0 on E2B:

| Pipeline | Scope | Skills |
| :--- | :--- | :--- |
| [`pipeline_runner/`](pipeline_runner/README.md) | Capability-scoped paper-to-Harbor pipeline (`x5-1`–`x5-9`) with V1/V2/V3 verifier split and 5-trial difficulty calibration | Supplied externally via `--skills-dir` / `X5_PIPELINE_SKILLS_DIR` |
| [`typedgraph2env/`](typedgraph2env/README.md) | Graph-first lock-key hypergraph pipeline for raw SE Q&A and paper bundles with pre-build `G1`–`G2`/`B1`–`B4` checks, `(S+K, D_min, T)` coverage sampling, and 3-tier `hackCheck` | Bundled in [`typedgraph2env/skills/`](typedgraph2env/skills/) |

## Architecture

### Execution topology: E2B sandbox as `pipeline-controller`

For managed batches, the pipeline runs the **pipeline-controller inside a dedicated E2B control sandbox** rather than on a local workstation:

```text
Host Launcher (controller.py) ── supervises / mirrors state & logs ──▶ Local Dashboard (observe / Grafana)
        │
        ▼ (E2B API + runtime env)
┌────────────────────────────────────────────────────────────────────────────┐
│  Control Sandbox (x5.role=control, Python 3.12 + Harbor 0.26.0)            │
│  batch_driver.py ──▶ pipeline_runner (orchestration, lint, clean-room gate)│
│  • Mounts project NFS (rw) for durable workspace, handoffs & checkpoints   │
│  • Keeps code, Python/Harbor env, and clean-room regression on local disk  │
└──────────────┬─────────────────────────────────────────┬───────────────────┘
               │ spawns role-isolated worker sandboxes   │ read-only / private
               ▼ (model-only egress via nftables+relay)  ▼ NFS transfers
  ┌──────────────────────────┬──────────────────────┬────────────────────┐
  │ Authoring & Verification │ Independent Audit    │ Calibration        │
  │ • build VM (Q + BUILD)   │ • hackCheck VM       │ • 5x parallel      │
  │ • blind-solve VM (V1)    │   (clean package &   │   Harbor E2B       │
  │ • verify VM (V2 → V3)    │    report only)      │   rollouts         │
  └──────────────────────────┴──────────────────────┴────────────────────┘
```

- **Control plane (`pipeline_runner/controller.py`, `batch_driver.py`)**: A prebuilt, credential-free control template (`build_control_template.py`) carries the pinned checkout, Python 3.12, and Harbor. On startup, the host launcher mounts the project NFS export inside the control sandbox, injects credentials only via environment variables, and runs `batch_driver.py` as non-root UID 1000. Live E2B metadata (not local heartbeats) governs attach/resume/takeover, while the host only mirrors lightweight observability snapshots.
- **Worker isolation (`pipeline_runner/backends/`)**: Authoring and audit workers run in role-scoped E2B VMs with default-deny outbound networking (`nftables` + local loopback relay restricted to the configured model gateway). Papers are staged once into content-addressed NFS trees (`x5-papers-v1/`) and bind-mounted read-only only where permitted; stage archives transfer over private per-transfer NFS paths (with Files API fallback).
- **Deterministic boundaries**: The controller—not the agent—owns stage transitions, retry budgets, `environment/Dockerfile` rendering, clean-room verifier regression, and package publishing.

### Synthesis & gating stages

1. **Data Qualification (`data-qualification`)**: Evaluates pre-approved materials strictly on scientific relevance, data sufficiency, and an independently verifiable route.
2. **Task Construction (`task-construction`)**: Shares the `build` VM with qualification; authors 1–2 distinct, verified lightweight candidates (`instruction.md`, `data/`, `task-spec.json`; `>= 20` expert minutes, `medium`/`hard`) plus private references (`task-external/`).
3. **Blind Solve (`blind-solve`, V1)**: Runs in a physically isolated VM seeing only each candidate's `instruction.md` and `data/` (no paper, spec, private references, or history) to verify solvability and surface ambiguities.
4. **Spec Reconciliation (`spec-reconcile`, V2)**: Runs in a fresh verification VM to reconcile V1's blind solve against construction's spec/references, resolve ambiguities, select the highest-scoring `solvable == true` candidate, and finalize the statement, data, oracle, and scoring blueprint. The controller then deterministically renders `environment/Dockerfile`.
5. **Verifier Authoring (`verifier-authoring`, V3)**: Reuses the verification VM with V2's locked statement/data and rendered Dockerfile to author `task.toml`, Python 3.10 stdlib-compatible `tests/test.sh`, `scoring-plan.json`, `release-files.json`, and regression fixtures.
6. **Clean-Room Gate & Independent Audit (`reward-hack-audit`)**: The controller executes `tests/test.sh` against the cleaned package in an isolated namespace/chroot replica of Harbor's layout. A fresh `hackCheck` VM then statically audits the clean package and regression report (with parallel sub-reviews) and routes any `fail` finding directly to its `owner` (`verifier`, `reconcile`, or `construction`).
7. **Difficulty Calibration (`difficulty-calibration`)**: Builds the audited package and runs 5 parallel blind Harbor trials using the configured rollout model. Release requires 5 valid numeric rewards with mean in **[0.3, 0.8]** for the exact audited digest.

## Repository layout

```text
pipeline_runner/
  controller.py          # Host launcher/supervisor for the E2B control sandbox
  batch_driver.py        # Multi-paper/capability driver executed inside the control sandbox
  build_control_template.py # Builds the Python 3.12 + Harbor control sandbox template
  build_x5_template.py   # Builds the isolated Claude Code worker sandbox template
  runtime/               # Orchestration, checkpoints, candidate validation, clean-room gate, audit assets
  backends/              # E2B workers, model-only egress relay, NFS paper/handoff/scratch, rollout
  packaging/             # Deterministic Dockerfile rendering, Harbor lint, artifact sanitization
  observability/         # Local Harbor/X5 viewer, trace sync, Alloy/Loki/Grafana stack
  tests/                 # Offline unit tests using synthetic fixtures
```

## Local setup

From the repository root, use Python 3.12 or newer:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r pipeline_runner/requirements.txt
python -m unittest discover -s pipeline_runner/tests
python -m pipeline_runner --help
```

This source snapshot includes the runner, its audit helpers, and offline tests. The tests use synthetic fixtures and do not need private skills or credentials.

A live run needs a separately supplied private skills bundle and your own deployment configuration. Set `--skills-dir` (or `X5_PIPELINE_SKILLS_DIR` in `.env`) to the bundle's local path and fill in the deployment values from [`.env.example`](.env.example). The runner loads `.env` from the current working directory. See the [runner setup](pipeline_runner/README.md#private-skills) for the required layout, template builds, Harbor 0.26.0 cost patch, and control-sandbox launch commands. Use `--paper-local` if you do not have an E2B NFS export.

## Paper inputs

The runner does not fetch from object storage. Use your own storage client and local credential configuration to download material you are authorized to use. A typical input directory contains:

```text
paper-001/
  metadata.json
  content_list.json
  markdown.md
  images/
  data/          # optional
  code/          # optional
```

Keep credentials out of the input tree and record provenance, hashes, and omitted material in `metadata.json`. The runner accepts regular files and directories only (no symlinks); approved paper trees are limited to **512 MiB / 8,192 entries**, and stage handoff archives to **512 MiB / 4,096 entries**. Keep inputs unchanged when resuming a run.

## Acknowledgments

We thank the authors of the following works for inspiring the design of this pipeline for agent task synthesis and evaluation:

- Y. Zhao (2026, November 26). [从 TB2 到 TB4 / Science：在 StepFun 做了一年 Agent 合成数据后的复盘](https://zhuanlan.zhihu.com/p/2109390633525945498). Zhihu.
- Xiaomi LLM-Core Team (2026). [MiMo-V2.6: Scaling Reinforcement Learning Towards Self-Improvement](https://arxiv.org/abs/2610.11959).
- DeepSeek-AI (2025). [DeepSeek-V3.2: Pushing the Frontier of Open Large Language Models](https://doi.org/10.48550/arXiv.2512.02556).
- GLM-5 Team (2026). [GLM-5: from Vibe Coding to Agentic Engineering](https://arxiv.org/abs/2602.15763).
- A.-L. Chen et al. (2026). [The MiniMax-M2 Series: Mini Activations Unleashing Max Real-World Intelligence](https://doi.org/10.48550/arXiv.2605.26494).
