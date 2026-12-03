# Analysis Pipeline Runner

> (Work in Process) This is a general data sysnthesis pipeline which turn research paper into RL harbor task package.

The pipeline turns approved research inputs into Harbor task packages. It
qualifies the inputs, builds and verifies a candidate, runs an independent audit,
and calibrates the accepted package before delivery.

![Pipeline overview: input qualification, ten candidates, independent selection, regression and audit, difficulty calibration, and delivery](pipeline_runner/docs/pipeline-overview.png)

- [Runner setup and usage](pipeline_runner/README.md)
- [Paper staging on NFS](pipeline_runner/PAPER_NFS.md)
- [Local observability](pipeline_runner/observability/README.md)

## Local setup

From the repository root, use Python 3.12 or newer. If `python3` points to an
older version, substitute the executable for your installed Python 3.12+.

```bash
python3 --version
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r pipeline_runner/requirements.txt
python -m unittest discover -s pipeline_runner/tests
python -m pipeline_runner --help
```

This source snapshot includes the runner, its audit helpers, and offline tests.
The tests use synthetic fixtures and do not need private skills or credentials.

A live run needs a separately supplied private skills bundle and your own
deployment configuration. Set `--skills-dir` (or `X5_PIPELINE_SKILLS_DIR` in
`.env`) to the bundle's local path and fill in the deployment values from
[`.env.example`](.env.example). The runner loads `.env` from the current working
directory. See the [runner setup](pipeline_runner/README.md#private-skills) for
the required layout. Use `--paper-local` if you do not have an E2B NFS export.

## Paper inputs

The runner does not fetch from object storage. Use your own storage client and
local credential configuration to download material you are authorized to use.
For MinerU exports, select a completed parse and keep the document and any
referenced images together. A typical input directory contains:

```text
paper-001/
  metadata.json
  content_list.json
  markdown.md
  images/
  data/          # optional
  code/          # optional
```

Keep credentials out of the input tree. Record attachment provenance, hashes
and any omitted material in `metadata.json`. The runner accepts regular files
and directories only (no symlinks), with a limit of 128 MiB and 4,096 entries.
Keep the inputs unchanged when resuming a run.

## Acknowledgments

We thank the authors of the following works for inspiring the design of this
pipeline for agent task synthesis and evaluation:

- Y. Zhao (2026, November 26). [从 TB2 到 TB4 / Science：在 StepFun 做了一年 Agent 合成数据后的复盘](https://zhuanlan.zhihu.com/p/2109390633525945498). Zhihu.
- Xiaomi LLM-Core Team (2026). [MiMo-V2.6: Scaling Reinforcement Learning Towards Self-Improvement](https://arxiv.org/abs/2610.11959).
- DeepSeek-AI (2025). [DeepSeek-V3.2: Pushing the Frontier of Open Large Language Models](https://doi.org/10.48550/arXiv.2512.02556).
- GLM-5 Team (2026). [GLM-5: from Vibe Coding to Agentic Engineering](https://arxiv.org/abs/2602.15763).
- A.-L. Chen et al. (2026). [The MiniMax-M2 Series: Mini Activations Unleashing Max Real-World Intelligence](https://doi.org/10.48550/arXiv.2605.26494).
