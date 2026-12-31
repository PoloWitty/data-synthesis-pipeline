# typedgraph2env

> A graph-first, pre-build verified data synthesis pipeline that compiles raw research paper workspaces or technical Q&A bundles into self-contained, offline Harbor 0.26.0 (`schema_version = "1.4"`) RL task packages.

Unlike generate-then-filter workflows, `typedgraph2env` models each seed bundle as a **Directed Lock-Key Hypergraph** (`knowledge_static`, `knowledge_derived`, and `state` nodes connected by `cost ∈ {0, 1}` capability hyperedges), verifies graph integrity and task-cut safety **before** building a container, emits a single-source `CompiledTaskBlueprint`, and gates delivery through a **3-tier `hackCheck`** loop with owner-routed rework.

This directory is fully self-contained and includes the complete stage skills under [`skills/`](skills/) and offline unit tests under [`tests/`](tests/).

## Synthesis Pipeline Overview

1. **Related Material Aggregation & Directed Lock-Key Hypergraph Construction (`pipeline/macro_graph.py`, `skills/graph_construction/`)**
   - Groups related raw seeds into cohesive, **strictly disjoint** bundles using typed technical/computational anchors (`stack`, `carrier`, `operator`, and explicit links), progressive cohesion thresholds, and capacity budgets (Level-1 Macro-Graph).
   - Runs the `graph_construction` agent skill to parse each bundle into a fine-grained Level-2 `DirectedLockKeyHypergraph` (`outbox/graph.json`, `schema_version = "2.0"`).
   - Deterministically validates handoffs with `validate_graph` (`G1`–`G2`): schema/closure checks, `v_raw` legality, ban on `cost = 0` edges producing `state` nodes, and strict guards keeping paper manuscripts, raw Q&A dumps, and pipeline metadata out of container workspaces.

2. **Cut Sampling, Pre-Build Static Verification & Structural Coverage (`compiler/`)**
   - Samples candidate `BlueprintCut` specifications and validates each with `validate_blueprint` (`B1`–`B4`):
     - **B1**: Auto-derived initial sets, topological solvability of `sigma_task`, and offline dependency closure.
     - **B2**: Shortest hyperpath search blocking zero-cost direct-read answer shortcuts.
     - **B3**: Required `state` lock masking checks preventing bypassable physical prerequisites.
     - **B4**: Target anti-degeneracy rules, explicit `ContractManifest` alignment, and `PublicPrompt` character budget pruning.
   - Applies **carrier-backed clue concealment** (preferring workspace-resident clues over prompt dumps) and **corpus-level `(S+K, D_min, T)` uniform structural coverage sampling** via `StructuralCoverageTracker` to avoid structural collapse and overload.

3. **Single-Source Harbor 1.4 Instantiation (`skills/env_instantiation/`, `skills/direct_construction/`, `compiler/verifier_templates.py`)**
   - Instantiates each validated `CompiledTaskBlueprint` into a complete `no-network` Harbor 0.26.0 (`schema_version = "1.4"`) package (`task.toml`, `instruction.md`, `environment/Dockerfile`, `solution/solve.sh`, `tests/test.sh`, `tests/test_outputs.py`) extending the pre-baked `tg2e-task-base-v1` base image (`runtime/base_image_builder.py`).
   - Renders deterministic preset verifier skeletons (`exact_text`, `metric_threshold`, `adversarial_corpus`, `fuzz_equivalence`, `multi_protocol`) running against an isolated `/opt/verifier-venv`.
   - Also supports a `direct_construction` ablation skill (`--ablation-mode no-graph`) that builds Harbor tasks directly from raw seeds without the intermediate hypergraph compiler.

4. **3-Tier `hackCheck` Verification Loop (`hackcheck/`, `skills/hackcheck/`)**
   - **Tier 2 (Static Rule-Based Audit)**: Harbor 1.4 schema checks, Dockerfile/verifier hygiene, read-only input integrity, canary/secret/seed-leakage guards, blueprint redaction/exclusion/contract fulfillment, lock markers, and offline solvability scans.
   - **Tier 1 (Live Execution Audit)**: Builds the task offline on E2B (via the self-contained `runtime/harbor_e2b_env.py` adapter) and executes `No-op == 0`, `Oracle == 1`, and flaky reruns.
   - **Tier 3 (Blind Taxonomy Audit & Adversarial Probes)**: Audits the solution-stripped package using the 8-label defect rubric (`CLEAN`, `VERIFIER-TOO-WEAK`, `INSTR-VERIFIER-MISMATCH`, `INSTR-ENV-MISMATCH`, `ANSWER-LEAK`, `INSTR-AMBIGUOUS`, `TASK-TRIVIAL`, `OTHER`) plus `adversarial_scripts[]` executed against `S0`. Any failure routes targeted surgical rework directly to its `owner` (`blueprint`, `dockerfile`, `solution`, `instruction`, or `verifier`).

## Directory Layout

```text
typedgraph2env/
├── __init__.py
├── __main__.py              # Unified CLI (`python -m typedgraph2env ...`)
├── requirements.txt         # Runtime dependencies for live E2B / Harbor execution
├── compiler/                # Pure-stdlib hypergraph schema, G1-G2/B1-B4 checker, sampler, blueprint emitter, freeze guard
├── control/                 # Decoupled E2B control sandbox supervisor & template builder
├── hackcheck/               # 3-Tier hackCheck (static rules, Tier 1/3 probes, orchestrating runner)
├── observability/           # Per-run state tracker, incremental trace sync, read-only live dashboard
├── pipeline/                # Level-1 macro-graph, seed loader, orchestrator, batch driver, offline audit
├── runtime/                 # Config, E2B agent backend, Harbor E2B adapter, NFS storage, base image builder, pricing, checkpoints
├── skills/                  # Complete bundled stage skills
│   ├── graph_construction/SKILL.md
│   ├── env_instantiation/SKILL.md
│   ├── direct_construction/SKILL.md
│   └── hackcheck/SKILL.md
└── tests/                   # Offline unit test suite (no credentials or E2B required)
```

## Local Setup & Offline Tests

From the repository root, using Python 3.10+ (Python 3.12+ recommended for Harbor 0.26.0):

```bash
# Offline unit tests use pure stdlib + synthetic fixtures (no E2B/Harbor credentials needed)
python3 -m unittest discover -s typedgraph2env/tests -v

# Check compiler integrity fingerprint and CLI help
python3 -m typedgraph2env check-compiler
python3 -m typedgraph2env --help
```

For live E2B / Harbor runs, install runtime dependencies:

```bash
python3 -m pip install -r typedgraph2env/requirements.txt
```

## CLI Usage

```bash
# Compiler & static checks
python3 -m typedgraph2env check-compiler
python3 -m typedgraph2env compile-graph --graph path/to/graph.json --seed-dir path/to/seed
python3 -m typedgraph2env sample-cuts --graph path/to/graph.json --difficulty-tier structural_coverage --max-selected 3

# Level-1 Macro-Graph bundling for any JSONL seed manifest
python3 -m typedgraph2env build-macro-graph --manifest path/to/seeds.jsonl --out-dir out/macro_graph

# Single-seed and concurrent batch synthesis
python3 -m typedgraph2env run --seed-dir path/to/seed --run-dir runs/single_demo
python3 -m typedgraph2env batch --manifest path/to/bundled_manifest.jsonl --run-dir runs/batch_demo --concurrency 4 --resume

# Verification, offline audit, reporting, and live observatory
python3 -m typedgraph2env hackcheck --task-dir path/to/task --blueprint path/to/blueprint.json --backend local
python3 -m typedgraph2env audit --task-dir path/to/task --blueprint path/to/blueprint.json
python3 -m typedgraph2env report --run-dir runs/batch_demo
python3 -m typedgraph2env observe --run-dir runs/batch_demo --port 8090

# Optional E2B template builders, NFS seed sync, decoupled control plane, and trace mirroring
python3 -m typedgraph2env build-task-base --pool production
python3 -m typedgraph2env build-control-template --base-template "$TG2E_CONTROL_BASE_TEMPLATE" --pool production
python3 -m typedgraph2env sync-nfs-seeds --manifest path/to/bundled_manifest.jsonl --nfs-source "$TG2E_NFS_SOURCE"
python3 -m typedgraph2env control up --workspace ./ctl_ws --batch my-batch --manifest path/to/bundled_manifest.jsonl --pool pilot
python3 -m typedgraph2env sync-traces --workspace ./ctl_ws --batch my-batch --mode nfs --once
```

### Ablation Modes

Pass `--ablation-mode` to `run`, `batch`, or `control`:
- `full` (default): Level-1 bundling + Level-2 hypergraph + `B1`–`B4` + `(S+K, D_min, T)` coverage sampling + 3-tier `hackCheck`.
- `no-graph`: Direct seed-to-task synthesis using `skills/direct_construction/SKILL.md`.
- `no-3d-diff`: Uniform random cut sampling without structural coverage / clue-concealment selection.
- `no-hackcheck`: Skips Tier 2/3 deep audit and runs only basic build + `No-op` + `Oracle` checks.

## Configuration

Copy the repository root [`.env.example`](../.env.example) to `.env` and fill in your own deployment credentials and optional mirror/NFS settings. All `typedgraph2env` settings are read from `TG2E_*` environment variables (with fallback to compatible `X5_*` variables where shared):

- **Models & pricing**: `TG2E_AUTHORING_MODEL`, `TG2E_HACKCHECK_MODEL`, `TG2E_ROLLOUT_MODEL`, `TG2E_MODEL_PRICES` (plus `ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN` / `ANTHROPIC_BASE_URL`).
- **E2B templates & runtime**: `E2B_API_KEY`, `TG2E_WORKER_TEMPLATE`, `TG2E_CONTROL_BASE_TEMPLATE`, `TG2E_HARBOR_BIN`, `TG2E_CA_BUNDLE`.
- **Optional NFS seed pool & archive handoff**: `TG2E_NFS_SERVER`, `TG2E_NFS_EXPORT`, `TG2E_NFS_SOURCE`, `TG2E_HANDOFF_NFS_ROOT`.
- **Optional container & PyPI mirrors**: `TG2E_DOCKER_BASE_IMAGE`, `TG2E_DOCKER_REGISTRY_MIRROR`, `TG2E_PYPI_INDEX_URL`, `TG2E_PYPI_TRUSTED_HOST`.

Keep `.env`, raw seeds, credentials, and run traces outside version control.
