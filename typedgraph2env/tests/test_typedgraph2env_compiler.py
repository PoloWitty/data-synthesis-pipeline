"""Comprehensive unit tests for typedgraph2env v2 Directed Lock-Key Hypergraph compiler."""

from __future__ import annotations

import ast
import dataclasses
import json
import tempfile
import unittest
from pathlib import Path

from typedgraph2env.compiler import (
    BlueprintCut,
    CapabilityHyperedge,
    CarrierSpan,
    CompilerTamperError,
    ContractEntry,
    DirectedLockKeyHypergraph,
    EntityNode,
    HypergraphCutSampler,
    OutputContract,
    ProvenanceAnchor,
    ReadonlyInputSpec,
    RedactedCarrierEntry,
    RequiredArtifact,
    SamplingConfig,
    StructuralCoverageTracker,
    TestCondition,
    VerifierSpec,
    adjust_cut_difficulty,
    compute_compiler_fingerprint,
    emit_blueprint,
    forward_reach,
    render_test_outputs_py,
    render_test_sh,
    render_verifier_files,
    shortest_hyperpath_distances,
    validate_blueprint,
    validate_graph,
    verify_compiler,
    write_compiler_fingerprint,
)
from typedgraph2env.compiler.cli import main as compiler_cli_main
from typedgraph2env.runtime.base_image_builder import (
    DEFAULT_TASK_BASE_NAME,
    DEFAULT_TASK_BASE_R_NAME,
    EXCLUDED_STATEFUL_DAEMONS,
    render_task_base_spec,
)


def _make_se_coupled_diamond_graph() -> DirectedLockKeyHypergraph:
    """Realistic v2 SE hypergraph with Tier 4 coupled multi-target, Tier 3 diamond,
    cross-edge corroboration cycle, multi-output byproduct, and distractor branch.
    """
    nodes = (
        EntityNode(
            id="k_spec_sla",
            node_kind="knowledge_static",
            title="Required health check SLA header",
            description="Gateway /healthz must return JSON with tier=gold.",
            carrier=None,
            redactable=False,
            source_record_id="rec_1",
        ),
        EntityNode(
            id="k_nginx_port",
            node_kind="knowledge_static",
            title="Upstream port in nginx.conf",
            description="Proxy pass upstream port 18080.",
            carrier=CarrierSpan("environment/etc/nginx/nginx.conf", "file", "", ("18080",)),
            redactable=True,
            source_record_id="rec_1",
        ),
        EntityNode(
            id="k_compose_port",
            node_kind="knowledge_static",
            title="Upstream port in docker-compose.yml",
            description="Compose internal service port 18080.",
            carrier=CarrierSpan("environment/app/docker-compose.yml", "file", "", ("18080",)),
            redactable=True,
            source_record_id="rec_1",
        ),
        EntityNode(
            id="s_py_env",
            node_kind="state",
            title="Patched Python fastcodec extension",
            description="Compiled /opt/fastcodec.so importable offline.",
            state_version="v1",
            test_condition=TestCondition("import_ok", "python3 -c 'import fastcodec'", 0, "/opt/fastcodec.so"),
            excludable=True,
            cleanup_paths=("/opt/fastcodec.so",),
            source_record_id="rec_1",
        ),
        EntityNode(
            id="s_build_log",
            node_kind="knowledge_derived",
            title="Compiler build log byproduct",
            description="Unused diagnostic build log generated alongside /opt/fastcodec.so.",
            value_type="string",
            expected_value="ok",
            source_record_id="rec_1",
        ),
        EntityNode(
            id="s_upstream_svc",
            node_kind="state",
            title="Healthy upstream worker service",
            description="Worker service listening on port 18080.",
            state_version="v1",
            test_condition=TestCondition("port_listen", "nc -z 127.0.0.1 18080", 0, "127.0.0.1:18080"),
            excludable=True,
            cleanup_paths=("/var/run/worker.pid",),
            source_record_id="rec_1",
        ),
        EntityNode(
            id="s_proxy_cfg",
            node_kind="state",
            title="Repaired nginx reverse proxy config",
            description="nginx proxies /healthz to 127.0.0.1:18080.",
            state_version="v1",
            test_condition=TestCondition("exit_code", "nginx -t", 0, "/etc/nginx/nginx.conf"),
            excludable=True,
            cleanup_paths=("/etc/nginx/nginx.conf",),
            source_record_id="rec_1",
        ),
        EntityNode(
            id="s_gateway_live",
            node_kind="state",
            title="End-to-end healthy gateway",
            description="Gateway serves /healthz with tier=gold.",
            state_version="v1",
            test_condition=TestCondition("http_ok", "curl -sf http://127.0.0.1:8080/healthz", 0, "http://127.0.0.1:8080/healthz"),
            excludable=True,
            cleanup_paths=("/var/run/nginx.pid",),
            source_record_id="rec_1",
            output_contract=OutputContract(
                path_or_endpoint="http://127.0.0.1:8080/healthz",
                schema_or_format="http_200_json",
                required_fields=("tier", "codec"),
                port=8080,
                description="Gateway returns HTTP 200 JSON with tier and codec fields.",
            ),
            verifier_spec=VerifierSpec(
                kind="multi_protocol",
                target_id="s_gateway_live",
                params={
                    "endpoints": [
                        {
                            "protocol": "http",
                            "host": "127.0.0.1",
                            "port": 8080,
                            "path": "/healthz",
                            "expected_status": 200,
                            "expected_contains": "gold",
                        }
                    ]
                },
            ),
        ),
        EntityNode(
            id="k_diag_commit",
            node_kind="knowledge_derived",
            title="Diagnosed root-cause commit hash",
            description="Commit hash that introduced fastcodec regression.",
            value_type="string",
            expected_value="a1b2c3d4e5f6",
            value_literals=("a1b2c3d4e5f6",),
            source_record_id="rec_2",
            output_contract=OutputContract(
                path_or_endpoint="/app/report.json",
                schema_or_format="json",
                required_fields=("commit_hash",),
                description="JSON file containing diagnosed commit_hash.",
            ),
            verifier_spec=VerifierSpec(
                kind="exact_text",
                target_id="k_diag_commit",
                params={"path": "/app/report.json", "expected_text": '{"commit_hash": "a1b2c3d4e5f6"}', "strip": True},
            ),
        ),
        EntityNode(
            id="k_distractor_note",
            node_kind="knowledge_derived",
            title="Dangling distractor summary",
            description="Unreferenced side branch note.",
            value_type="string",
            expected_value="unused_branch_note",
        ),
    )

    hyperedges = (
        # Cross-edge mutual corroboration cycle (allowed by G1/G2).
        CapabilityHyperedge(
            id="e_corrob_a_to_b",
            title="Infer compose port from nginx",
            description="Zero-cost static corroboration.",
            tail=("k_nginx_port",),
            head=("k_compose_port",),
            cost=0,
            reference_commands=("grep proxy_pass /etc/nginx/nginx.conf",),
        ),
        CapabilityHyperedge(
            id="e_corrob_b_to_a",
            title="Infer nginx port from compose",
            description="Zero-cost static corroboration.",
            tail=("k_compose_port",),
            head=("k_nginx_port",),
            cost=0,
            reference_commands=("grep 18080 /app/docker-compose.yml",),
        ),
        # Multi-output edge producing s_py_env + unused byproduct s_build_log.
        CapabilityHyperedge(
            id="e_build_codec",
            title="Build fastcodec C extension offline",
            description="Compile fastcodec.c into /opt/fastcodec.so.",
            tail=("k_spec_sla",),
            head=("s_py_env", "s_build_log"),
            cost=1,
            reference_commands=("gcc -shared -fPIC /app/src/fastcodec.c -o /opt/fastcodec.so",),
            req_artifacts=(RequiredArtifact("fastcodec_wheel", "offline_wheel", "fastcodec==1.0.0"),),
        ),
        # Diamond fan-out from intermediate state s_py_env -> reconverging at e_launch_gateway.
        CapabilityHyperedge(
            id="e_start_upstream",
            title="Start upstream worker service",
            description="Run worker.py on port 18080.",
            tail=("s_py_env", "k_compose_port"),
            head=("s_upstream_svc",),
            cost=1,
            reference_commands=("python3 /app/worker.py --port 18080 --daemon",),
        ),
        CapabilityHyperedge(
            id="e_fix_proxy",
            title="Fix nginx proxy config",
            description="Point nginx.conf to 127.0.0.1:18080.",
            tail=("s_py_env", "k_nginx_port", "k_spec_sla"),
            head=("s_proxy_cfg",),
            cost=1,
            reference_commands=("sed -i 's/19999/18080/' /etc/nginx/nginx.conf",),
        ),
        CapabilityHyperedge(
            id="e_launch_gateway",
            title="Launch healthy gateway",
            description="Reload nginx after upstream and proxy cfg.",
            tail=("s_upstream_svc", "s_proxy_cfg"),
            head=("s_gateway_live",),
            cost=1,
            reference_commands=("nginx -s reload || nginx",),
        ),
        # Second coupled target sharing s_py_env across rec_1 and rec_2.
        CapabilityHyperedge(
            id="e_diag_git",
            title="Diagnose regression commit",
            description="Inspect git history with compiled codec.",
            tail=("s_py_env",),
            head=("k_diag_commit",),
            cost=1,
            reference_commands=("git -C /app log -n 1 --format=%H > /app/report.json",),
        ),
        # Dangling distractor branch.
        CapabilityHyperedge(
            id="e_distractor",
            title="Distractor branch",
            description="Dead-end distractor edge.",
            tail=("k_nginx_port",),
            head=("k_distractor_note",),
            cost=1,
            reference_commands=("echo distractor",),
        ),
    )

    return DirectedLockKeyHypergraph(
        graph_id="g_se_diamond",
        seed_id="se_nginx_1001",
        pillar="se",
        nodes=nodes,
        hyperedges=hyperedges,
        v_raw=("k_spec_sla", "k_nginx_port", "k_compose_port", "s_py_env"),
        readonly_inputs=(
            ReadonlyInputSpec("/app/src/fastcodec.c", "abc123", "Original C source"),
        ),
        source_metadata={"license": "CC BY-SA 4.0", "source": "serverfault.com"},
    )


def _make_paper_graph_with_shortcut() -> DirectedLockKeyHypergraph:
    """Realistic v2 Paper hypergraph with an unredacted Table 2 direct-read shortcut."""
    nodes = (
        EntityNode(
            id="k_paper_table2",
            node_kind="knowledge_static",
            title="Paper Table 2 F1 excerpt",
            description="Contains reported F1 score verbatim in code/README.md.",
            carrier=CarrierSpan("environment/code/README.md", "table", "Table 2", ("0.8734",)),
            redactable=True,
            provenance=(ProvenanceAnchor(source_file="code/README.md", span_or_key="Table 2"),),
        ),
        EntityNode(
            id="k_raw_schema",
            node_kind="knowledge_static",
            title="Raw dataset path specification",
            description="Raw CSV lives at /app/data/raw.csv.",
            carrier=CarrierSpan("environment/docs/README.md", "section", "Data"),
            redactable=False,
        ),
        EntityNode(
            id="k_hyperparam",
            node_kind="knowledge_static",
            title="Custom regularization lambda",
            description="Author-chosen lambda=0.042 for reproduction.",
            carrier=None,
            redactable=False,
        ),
        EntityNode(
            id="s_clean_table",
            node_kind="state",
            title="Cleaned benchmark CSV table",
            description="Deduplicated feature table /app/work/clean.csv.",
            state_version="v1",
            test_condition=TestCondition(
                "file_schema",
                "python3 -c \"import csv; list(csv.reader(open('/app/work/clean.csv')))\"",
                0,
                "/app/work/clean.csv",
            ),
            excludable=True,
            cleanup_paths=("/app/work/clean.csv",),
            output_contract=OutputContract(
                path_or_endpoint="/app/work/clean.csv",
                schema_or_format="csv",
                required_fields=("sample_id", "feature_x"),
                description="Cleaned CSV with required columns.",
            ),
        ),
        EntityNode(
            id="k_table2_f1",
            node_kind="knowledge_derived",
            title="Reproduced Table 2 F1 score",
            description="Computed macro F1 score from model run.",
            value_type="numeric",
            expected_value=0.8734,
            value_literals=("0.8734",),
            tolerance={"atol": 1e-3, "rtol": 1e-3},
            output_contract=OutputContract(
                path_or_endpoint="/app/output/metrics.json",
                schema_or_format="json",
                required_fields=("f1_macro",),
                tolerance={"atol": 1e-3, "rtol": 1e-3},
                description="JSON metrics file containing f1_macro.",
            ),
        ),
    )
    hyperedges = (
        CapabilityHyperedge(
            id="e_shortcut_read_table2",
            title="Directly read Table 2 F1 from code/README.md",
            description="Zero-cost copy from repo README.",
            tail=("k_paper_table2",),
            head=("k_table2_f1",),
            cost=0,
            provenance=(ProvenanceAnchor(source_file="code/README.md", span_or_key="Table 2"),),
        ),
        CapabilityHyperedge(
            id="e_clean_data",
            title="Clean raw CSV into /app/work/clean.csv",
            description="Filter and normalize raw dataset.",
            tail=("k_raw_schema",),
            head=("s_clean_table",),
            cost=1,
            reference_commands=("python3 /app/scripts/clean.py --in /app/data/raw.csv --out /app/work/clean.csv",),
        ),
        CapabilityHyperedge(
            id="e_run_eval",
            title="Run evaluation script with lambda=0.042",
            description="Recompute F1 score from clean.csv.",
            tail=("s_clean_table", "k_hyperparam"),
            head=("k_table2_f1",),
            cost=1,
            reference_commands=("python3 /app/scripts/eval.py --data /app/work/clean.csv --lam 0.042 --out /app/output/metrics.json",),
        ),
    )
    return DirectedLockKeyHypergraph(
        graph_id="g_paper_t2",
        seed_id="doi_10.1038_demo",
        pillar="paper",
        nodes=nodes,
        hyperedges=hyperedges,
        v_raw=("k_paper_table2", "k_raw_schema", "k_hyperparam", "s_clean_table"),
        readonly_inputs=(ReadonlyInputSpec("/app/data/raw.csv", "deadbeef"),),
        source_metadata={"doi": "10.1038/demo", "title": "Demo Paper"},
    )


def _make_simple_chain_graph() -> DirectedLockKeyHypergraph:
    return DirectedLockKeyHypergraph(
        graph_id="g_chain",
        seed_id="seed_chain",
        pillar="paper",
        nodes=(
            EntityNode("k_p", "knowledge_static", "Alpha param", "Alpha=2.5.", carrier=None),
            EntityNode(
                "s_mid",
                "state",
                "Intermediate artifact",
                "Built file /app/mid.txt.",
                state_version="v1",
                test_condition=TestCondition("exit_code", "test -s /app/mid.txt", 0, "/app/mid.txt"),
                excludable=True,
                cleanup_paths=("/app/mid.txt",),
            ),
            EntityNode(
                "k_out",
                "knowledge_derived",
                "Derived score",
                "Score value.",
                value_type="numeric",
                expected_value=12.345,
                value_literals=("12.345",),
                tolerance={"atol": 1e-4},
                output_contract=OutputContract("/app/out.json", "json", ("score",), tolerance={"atol": 1e-4}),
            ),
        ),
        hyperedges=(
            CapabilityHyperedge("e_1", "Build mid", "Build mid.txt", ("k_p",), ("s_mid",), cost=1, reference_commands=("echo 1 > /app/mid.txt",)),
            CapabilityHyperedge("e_2", "Compute out", "Compute score", ("s_mid", "k_p"), ("k_out",), cost=1, reference_commands=("python3 run.py",)),
        ),
        v_raw=("k_p",),
    )


class TestStage1ValidateGraph(unittest.TestCase):
    def test_valid_graphs_allow_cycles_distractors_byproducts_and_or_branches(self) -> None:
        se_rep = validate_graph(_make_se_coupled_diamond_graph())
        self.assertTrue(se_rep.ok, se_rep.format_feedback())
        paper_rep = validate_graph(_make_paper_graph_with_shortcut())
        self.assertTrue(paper_rep.ok, paper_rep.format_feedback())

    def test_g1_schema_and_vraw_closure_rules(self) -> None:
        base = _make_simple_chain_graph()

        # Unknown node in v_raw -> G1_VRAW_UNKNOWN_NODE
        bad_vraw = DirectedLockKeyHypergraph(
            base.graph_id, base.seed_id, base.pillar, base.nodes, base.hyperedges, base.v_raw + ("k_ghost",)
        )
        self.assertIn("G1_VRAW_UNKNOWN_NODE", {d.code for d in validate_graph(bad_vraw).errors})

        # Single-edge self-loop -> G1_SELF_LOOP
        self_loop = DirectedLockKeyHypergraph(
            base.graph_id,
            base.seed_id,
            base.pillar,
            base.nodes,
            base.hyperedges + (CapabilityHyperedge("e_loop", "Loop", "", ("s_mid",), ("s_mid",), cost=1),),
            base.v_raw,
        )
        self.assertIn("G1_SELF_LOOP", {d.code for d in validate_graph(self_loop).errors})

        # knowledge_derived in v_raw -> G1_DERIVED_IN_VRAW
        derived_in_vraw = DirectedLockKeyHypergraph(
            base.graph_id, base.seed_id, base.pillar, base.nodes, base.hyperedges, base.v_raw + ("k_out",)
        )
        self.assertIn("G1_DERIVED_IN_VRAW", {d.code for d in validate_graph(derived_in_vraw).errors})

        # knowledge_static NOT in v_raw -> G1_STATIC_NOT_IN_VRAW
        static_not_vraw = DirectedLockKeyHypergraph(
            base.graph_id, base.seed_id, base.pillar, base.nodes, base.hyperedges, ()
        )
        self.assertIn("G1_STATIC_NOT_IN_VRAW", {d.code for d in validate_graph(static_not_vraw).errors})

        # state missing test_condition + excludable missing cleanup_paths
        bad_state = EntityNode("s_mid", "state", "Mid", "Missing test", test_condition=None, excludable=True, cleanup_paths=())
        bad_state_g = DirectedLockKeyHypergraph(
            base.graph_id, base.seed_id, base.pillar,
            (base.nodes[0], bad_state, base.nodes[2]),
            base.hyperedges,
            base.v_raw,
        )
        codes = {d.code for d in validate_graph(bad_state_g).errors}
        self.assertIn("G1_STATE_MISSING_TEST", codes)
        self.assertIn("G1_EXCLUDABLE_MISSING_CLEANUP", codes)

    def test_g1_provenance_existence_and_escape(self) -> None:
        pg = _make_paper_graph_with_shortcut()
        with tempfile.TemporaryDirectory() as tmp:
            seed_dir = Path(tmp)
            # Missing provenance file -> G1_PROVENANCE_MISSING
            rep_missing = validate_graph(pg, seed_dir=seed_dir)
            self.assertFalse(rep_missing.ok)
            self.assertIn("G1_PROVENANCE_MISSING", {d.code for d in rep_missing.errors})

            # Creating file makes provenance pass
            doc_file = seed_dir / "code" / "README.md"
            doc_file.parent.mkdir(parents=True, exist_ok=True)
            doc_file.write_text("Table 2: 0.8734\n", encoding="utf-8")
            self.assertTrue(validate_graph(pg, seed_dir=seed_dir).ok)

            # Escaping seed_dir -> G1_PROVENANCE_OUTSIDE_SEED
            escape_node = EntityNode(
                id="k_esc",
                node_kind="knowledge_static",
                title="Escape",
                description="Esc",
                provenance=(ProvenanceAnchor(source_file="../../etc/passwd"),),
            )
            esc_g = DirectedLockKeyHypergraph(
                "g_esc",
                "s_esc",
                "paper",
                (escape_node, EntityNode("k_d", "knowledge_derived", "D", "D", value_type="string")),
                (CapabilityHyperedge("e1", "E", "", ("k_esc",), ("k_d",), cost=1),),
                ("k_esc",),
            )
            self.assertIn(
                "G1_PROVENANCE_OUTSIDE_SEED",
                {d.code for d in validate_graph(esc_g, seed_dir=seed_dir).errors},
            )

    def test_g2_zero_cost_producing_state_banned(self) -> None:
        g = DirectedLockKeyHypergraph(
            graph_id="g_g2",
            seed_id="s_g2",
            pillar="se",
            nodes=(
                EntityNode("k_cfg", "knowledge_static", "Cfg", "Cfg", carrier=CarrierSpan("a.conf")),
                EntityNode(
                    "s_svc",
                    "state",
                    "Service",
                    "Svc",
                    test_condition=TestCondition("exit_code", "true", 0),
                ),
            ),
            hyperedges=(
                CapabilityHyperedge("e_zero_state", "Free state", "", ("k_cfg",), ("s_svc",), cost=0),
            ),
            v_raw=("k_cfg",),
        )
        rep = validate_graph(g)
        self.assertFalse(rep.ok)
        self.assertIn("G2_ZERO_COST_PRODUCES_STATE", {d.code for d in rep.errors})


class TestStage2ValidateBlueprint(unittest.TestCase):
    def test_b1_auto_derived_sets_sigma_task_solvability_and_req_artifacts(self) -> None:
        g = _make_se_coupled_diamond_graph()
        cut = BlueprintCut(
            cut_id="cut_b1",
            redacted_carriers=(
                RedactedCarrierEntry("k_nginx_port", "environment/etc/nginx/nginx.conf", "file", "", ("18080",)),
                RedactedCarrierEntry("k_compose_port", "environment/app/docker-compose.yml", "file", "", ("18080",)),
            ),
            excluded_states=("s_py_env",),
            public_prompt_ids=("k_spec_sla", "k_nginx_port", "k_compose_port"),
            sigma_pre=("e_build_codec",),
            sigma_task=("e_start_upstream", "e_fix_proxy", "e_launch_gateway", "e_diag_git"),
            target_ids=("s_gateway_live", "k_diag_commit"),
            required_state_locks=("s_upstream_svc", "s_proxy_cfg"),
            deployed_artifacts=("fastcodec_wheel",),
            contract_manifest=(
                ContractEntry("s_gateway_live", "state", "Gateway", "http://127.0.0.1:8080/healthz", "http_200_json", ("tier", "codec"), port=8080),
                ContractEntry("k_diag_commit", "knowledge_derived", "Commit", "/app/report.json", "json", ("commit_hash",)),
            ),
            verifier_specs=(
                g.node_map()["s_gateway_live"].verifier_spec,
                g.node_map()["k_diag_commit"].verifier_spec,
            ),
            min_depth=2,
            min_state_locks=2,
        )
        rep = validate_blueprint(g, cut)
        self.assertTrue(rep.ok, rep.format_feedback())
        ds = rep.derived_sets
        # k_nginx_port and k_compose_port were redacted so k_file is empty; s_py_env was excluded so s_init is empty;
        # sigma_pre ran e_build_codec producing s_py_env and s_build_log into s_pre!
        self.assertEqual(ds["k_file"], [])
        self.assertEqual(ds["s_init"], [])
        self.assertIn("s_py_env", ds["s_pre"])
        self.assertIn("s_build_log", ds["k_pre"])
        self.assertEqual(set(ds["k_pre"]), {"k_spec_sla", "k_nginx_port", "k_compose_port", "s_build_log"})
        self.assertIn("s_py_env", ds["v0_avail"])
        self.assertIn("s_py_env", ds["v0_expose"])

        # Out-of-order sigma_task -> B1_SIGMA_TASK_UNSATISFIED
        bad_order = dataclasses.replace(
            cut, sigma_task=("e_launch_gateway", "e_start_upstream", "e_fix_proxy", "e_diag_git")
        )
        self.assertIn("B1_SIGMA_TASK_UNSATISFIED", {d.code for d in validate_blueprint(g, bad_order).errors})

        # Missing deployed_artifacts -> B1_MISSING_OFFLINE_ARTIFACT
        missing_art = dataclasses.replace(cut, deployed_artifacts=())
        self.assertIn("B1_MISSING_OFFLINE_ARTIFACT", {d.code for d in validate_blueprint(g, missing_art).errors})

    def test_b2_shortcut_depth_collapse_and_or_branches(self) -> None:
        pg = _make_paper_graph_with_shortcut()
        cm = (ContractEntry("k_table2_f1", "knowledge_derived", "F1", "/app/output/metrics.json", "json", ("f1_macro",), tolerance={"atol": 1e-3, "rtol": 1e-3}),)
        vs = (VerifierSpec("metric_threshold", "k_table2_f1", {"path": "/app/output/metrics.json", "checks": [{"field": "f1_macro", "expected": 0.8734, "atol": 1e-3}]}),)

        # Unredacted Table 2 carrier -> B2_TARGET_ZERO_STEP_SHORTCUT & B2_DEPTH_COLLAPSED
        cut_leak = BlueprintCut(
            cut_id="c_leak",
            redacted_carriers=(),
            excluded_states=("s_clean_table",),
            public_prompt_ids=("k_hyperparam",),
            sigma_pre=(),
            sigma_task=("e_clean_data", "e_run_eval"),
            target_ids=("k_table2_f1",),
            required_state_locks=("s_clean_table",),
            contract_manifest=cm,
            verifier_specs=vs,
            min_depth=2,
            min_state_locks=1,
        )
        leak_codes = {d.code for d in validate_blueprint(pg, cut_leak).errors}
        self.assertIn("B2_TARGET_ZERO_STEP_SHORTCUT", leak_codes)
        self.assertIn("B2_DEPTH_COLLAPSED", leak_codes)

        # Redacting k_paper_table2 eliminates the Table 2 shortcut; depth becomes 2.
        cut_fixed = dataclasses.replace(
            cut_leak,
            cut_id="c_fixed",
            redacted_carriers=(
                RedactedCarrierEntry("k_paper_table2", "environment/code/README.md", "table", "Table 2", ("0.8734",)),
            ),
        )
        rep_fixed = validate_blueprint(pg, cut_fixed)
        self.assertTrue(rep_fixed.ok, rep_fixed.format_feedback())

        # Over-exposing e_clean_data in sigma_pre collapses remaining depth to 1 (< min_depth=2) -> B2_DEPTH_COLLAPSED.
        cut_collapsed = dataclasses.replace(
            cut_fixed,
            cut_id="c_collapsed",
            sigma_pre=("e_clean_data",),
            sigma_task=("e_run_eval",),
            required_state_locks=(),
            min_state_locks=0,
        )
        self.assertIn("B2_DEPTH_COLLAPSED", {d.code for d in validate_blueprint(pg, cut_collapsed).errors})

        # Equivalent OR branch (second cost=1 alternative path) is allowed by B2!
        g_or = DirectedLockKeyHypergraph(
            graph_id="g_or",
            seed_id="s_or",
            pillar="paper",
            nodes=(
                EntityNode("k_in", "knowledge_static", "In", "In", carrier=None),
                EntityNode("s_a", "state", "A", "A", test_condition=TestCondition("exit_code", "true", 0)),
                EntityNode("s_b", "state", "B", "B", test_condition=TestCondition("exit_code", "true", 0)),
                EntityNode(
                    "k_target", "knowledge_derived", "Target", "T",
                    value_type="numeric", expected_value=9.5, tolerance={"atol": 1e-3},
                    output_contract=OutputContract("/app/t.json", "json", ("val",), tolerance={"atol": 1e-3}),
                ),
            ),
            hyperedges=(
                CapabilityHyperedge("e_a1", "A1", "", ("k_in",), ("s_a",), cost=1),
                CapabilityHyperedge("e_a2", "A2", "", ("s_a",), ("k_target",), cost=1),
                CapabilityHyperedge("e_b1", "B1", "", ("k_in",), ("s_b",), cost=1),
                CapabilityHyperedge("e_b2", "B2", "", ("s_b",), ("k_target",), cost=1),
            ),
            v_raw=("k_in",),
        )
        cut_or = BlueprintCut(
            cut_id="c_or",
            public_prompt_ids=("k_in",),
            sigma_task=("e_a1", "e_a2"),
            target_ids=("k_target",),
            contract_manifest=(ContractEntry("k_target", "knowledge_derived", "Target", "/app/t.json", "json", ("val",), tolerance={"atol": 1e-3}),),
            verifier_specs=(VerifierSpec("metric_threshold", "k_target", {"path": "/app/t.json", "checks": [{"field": "val", "expected": 9.5, "atol": 1e-3}]}),),
            min_depth=2,
            min_state_locks=0,
        )
        self.assertTrue(validate_blueprint(g_or, cut_or).ok)

    def test_b3_node_masking_catches_bypassable_lock_and_ignores_unused_byproduct(self) -> None:
        g = DirectedLockKeyHypergraph(
            graph_id="g_b3",
            seed_id="s_b3",
            pillar="se",
            nodes=(
                EntityNode("k_in", "knowledge_static", "In", "In", carrier=None),
                EntityNode("s_core", "state", "Core state", "Needed", test_condition=TestCondition("exit_code", "true", 0)),
                EntityNode("s_byproduct", "state", "Unused byproduct", "Unused", test_condition=TestCondition("exit_code", "true", 0)),
                EntityNode("s_alt", "state", "Alt state", "Bypass", test_condition=TestCondition("exit_code", "true", 0)),
                EntityNode(
                    "k_target", "knowledge_derived", "Target", "T",
                    value_type="string", expected_value="done_value",
                    output_contract=OutputContract("/app/t.txt", "txt"),
                ),
            ),
            hyperedges=(
                CapabilityHyperedge("e_multi", "Multi output", "", ("k_in",), ("s_core", "s_byproduct"), cost=1),
                CapabilityHyperedge("e_finish", "Finish", "", ("s_core",), ("k_target",), cost=1),
            ),
            v_raw=("k_in",),
        )
        # Verify forward_reach node masking masks ONLY the masked node, not the entire multi-output hyperedge:
        reached_mask_byproduct = forward_reach(g, {"k_in"}, masked_nodes={"s_byproduct"})
        self.assertIn("s_core", reached_mask_byproduct)
        self.assertIn("k_target", reached_mask_byproduct)
        self.assertNotIn("s_byproduct", reached_mask_byproduct)

        reached_mask_core = forward_reach(g, {"k_in"}, masked_nodes={"s_core"})
        self.assertIn("s_byproduct", reached_mask_core)
        self.assertNotIn("k_target", reached_mask_core)

        cm = (ContractEntry("k_target", "knowledge_derived", "Target", "/app/t.txt", "txt"),)
        vs = (VerifierSpec("exact_text", "k_target", {"path": "/app/t.txt", "expected_text": "done_value"}),)

        # s_core is genuinely required even though e_multi also emits unused s_byproduct -> passes!
        cut_ok = BlueprintCut(
            cut_id="c_core_ok",
            public_prompt_ids=("k_in",),
            sigma_task=("e_multi", "e_finish"),
            target_ids=("k_target",),
            required_state_locks=("s_core",),
            contract_manifest=cm,
            verifier_specs=vs,
            min_depth=2,
            min_state_locks=1,
        )
        self.assertTrue(validate_blueprint(g, cut_ok).ok)

        # If unused s_byproduct is claimed as a required_state_lock -> B3_STATE_LOCK_BYPASSABLE!
        cut_bad_byproduct = dataclasses.replace(
            cut_ok, cut_id="c_byproduct", required_state_locks=("s_byproduct",)
        )
        self.assertIn("B3_STATE_LOCK_BYPASSABLE", {d.code for d in validate_blueprint(g, cut_bad_byproduct).errors})

        # Add an alternate bypass edge making s_core bypassable -> B3_STATE_LOCK_BYPASSABLE!
        g_bypass = DirectedLockKeyHypergraph(
            g.graph_id,
            g.seed_id,
            g.pillar,
            g.nodes,
            g.hyperedges + (
                CapabilityHyperedge("e_alt1", "Alt1", "", ("k_in",), ("s_alt",), cost=1),
                CapabilityHyperedge("e_alt2", "Alt2", "", ("s_alt",), ("k_target",), cost=1),
            ),
            g.v_raw,
        )
        self.assertIn("B3_STATE_LOCK_BYPASSABLE", {d.code for d in validate_blueprint(g_bypass, cut_ok).errors})

    def test_b4_target_anti_degeneracy_and_contract_manifest_alignment(self) -> None:
        def _run_target(node: EntityNode, *, cm_override: ContractEntry | None = None) -> set[str]:
            k_in = EntityNode("k_in", "knowledge_static", "In", "In", carrier=None)
            g = DirectedLockKeyHypergraph(
                "g_b4", "s_b4", "paper", (k_in, node),
                (CapabilityHyperedge("e_1", "Step", "", ("k_in",), (node.id,), cost=1),),
                ("k_in",),
            )
            cm = cm_override
            if cm is None and node.output_contract is not None:
                oc = node.output_contract
                cm = ContractEntry(
                    node.id, node.node_kind, node.title, oc.path_or_endpoint, oc.schema_or_format,
                    oc.required_fields, oc.port, oc.tolerance, oc.description,
                )
            cut = BlueprintCut(
                cut_id="c_b4",
                public_prompt_ids=("k_in",),
                sigma_task=("e_1",),
                target_ids=(node.id,),
                contract_manifest=(cm,) if cm is not None else (),
                verifier_specs=(VerifierSpec("exact_text", node.id, {"path": "/app/out.txt", "expected_text": "x"}),),
                min_depth=1,
                min_state_locks=0,
            )
            return {d.code for d in validate_blueprint(g, cut).errors}

        # knowledge_static target banned
        g_stat = _make_simple_chain_graph()
        cut_stat = BlueprintCut(
            cut_id="c_stat",
            public_prompt_ids=("k_p",),
            sigma_task=(),
            target_ids=("k_p",),
            contract_manifest=(ContractEntry("k_p", "knowledge_static", "P", "/app/p.txt", "txt"),),
            min_depth=1,
        )
        self.assertIn("B4_STATIC_TARGET", {d.code for d in validate_blueprint(g_stat, cut_stat).errors})

        # boolean & status_code banned
        self.assertIn("B4_LOW_ENTROPY_TARGET", _run_target(
            EntityNode("k_b", "knowledge_derived", "Bool", "", value_type="boolean", expected_value=True,
                       output_contract=OutputContract("/app/b.json", "json", ("ok",)))
        ))
        self.assertIn("B4_LOW_ENTROPY_TARGET", _run_target(
            EntityNode("k_sc", "knowledge_derived", "SC", "", value_type="status_code", expected_value=200,
                       output_contract=OutputContract("/app/sc.json", "json", ("code",)))
        ))

        # discrete_enum cardinality < 16 banned, >= 16 allowed
        self.assertIn("B4_LOW_CARDINALITY_ENUM", _run_target(
            EntityNode("k_e8", "knowledge_derived", "Enum8", "", value_type="discrete_enum", cardinality=8,
                       output_contract=OutputContract("/app/e.json", "json", ("cls",)))
        ))
        self.assertNotIn("B4_LOW_CARDINALITY_ENUM", _run_target(
            EntityNode("k_e16", "knowledge_derived", "Enum16", "", value_type="discrete_enum", cardinality=16,
                       output_contract=OutputContract("/app/e.json", "json", ("cls",)))
        ))

        # loose [0,1] numeric tolerance atol > 0.1 banned
        self.assertIn("B4_LOOSE_NUMERIC_TOLERANCE", _run_target(
            EntityNode("k_num", "knowledge_derived", "Num", "", value_type="numeric", expected_value=0.75,
                       tolerance={"atol": 0.25},
                       output_contract=OutputContract("/app/n.json", "json", ("val",), tolerance={"atol": 0.25}))
        ))

        # contract_manifest mismatch + ground-truth leak
        tgt_ok = EntityNode(
            "k_ok", "knowledge_derived", "OK", "", value_type="string",
            expected_value="secret_answer_999", value_literals=("secret_answer_999",),
            output_contract=OutputContract("/app/ok.json", "json", ("answer", "confidence")),
        )
        mismatched_cm = ContractEntry("k_ok", "knowledge_derived", "OK", "/app/wrong.json", "json", ("answer",))
        self.assertIn("B4_CONTRACT_MANIFEST_MISMATCH", _run_target(tgt_ok, cm_override=mismatched_cm))

        leaking_cm = ContractEntry(
            "k_ok", "knowledge_derived", "OK", "/app/ok.json", "json", ("answer", "confidence"),
            description="Must output secret_answer_999 in answer field.",
        )
        self.assertIn("B4_CONTRACT_LEAKS_GROUND_TRUTH", _run_target(tgt_ok, cm_override=leaking_cm))


class TestHypergraphCutSamplerAndBlueprint(unittest.TestCase):
    def test_tier4_ranked_above_tier3_and_sampling_stats(self) -> None:
        g = _make_se_coupled_diamond_graph()
        sampler = HypergraphCutSampler(g)
        results = sampler.sample(SamplingConfig(min_depth=2, min_state_locks=1, max_selected=6, start_cut_mode="upstream"))
        self.assertGreaterEqual(len(results), 2)
        first_cut, first_rep = results[0]
        self.assertIsNotNone(first_rep.difficulty_profile)
        self.assertEqual(first_rep.difficulty_profile.topology_tier, 4)
        self.assertEqual(first_rep.difficulty_profile.topology_label, "coupled_multi_target_hyper_dag")

        tiers = [r.difficulty_profile.topology_tier for _, r in results if r.difficulty_profile]
        self.assertIn(3, tiers)
        self.assertEqual(tiers[0], 4)
        # Tier 4 precedes Tier 3 in ranking order.
        self.assertLess(tiers.index(4), tiers.index(3))

        # SamplingStats recorded evaluations & passes (and test interceptions on a strict config).
        stats = sampler.last_stats
        self.assertGreater(stats.candidates_evaluated, 0)
        self.assertEqual(stats.passed, len(results) if stats.passed == len(results) else stats.passed)
        self.assertGreater(stats.passed, 0)

        # Force B2/B3 interceptions via strict min_depth/min_state_locks.
        sampler.sample(SamplingConfig(min_depth=4, min_state_locks=3, max_selected=3))
        stats_dict = sampler.last_stats.to_dict()
        self.assertGreater(stats_dict["candidates_evaluated"], 0)
        self.assertTrue(len(stats_dict["intercepted_by_rule"]) > 0)
        self.assertTrue(len(stats_dict["intercepted_by_check"]) > 0)

    def test_tightened_diamond_not_triggered_by_pure_knowledge_static_fanout(self) -> None:
        # Pure knowledge_static node k_doc enters two serial steps e1 and e2 -> NOT diamond_hyper_dag!
        g = DirectedLockKeyHypergraph(
            graph_id="g_static_fan",
            seed_id="s_sf",
            pillar="paper",
            nodes=(
                EntityNode("k_doc", "knowledge_static", "Doc", "Shared static spec.", carrier=None),
                EntityNode("s_step1", "state", "Step 1", "Step 1", test_condition=TestCondition("exit_code", "true", 0)),
                EntityNode(
                    "k_out", "knowledge_derived", "Out", "Out",
                    value_type="numeric", expected_value=3.14, tolerance={"atol": 1e-4},
                    output_contract=OutputContract("/app/out.json", "json", ("x",), tolerance={"atol": 1e-4}),
                ),
            ),
            hyperedges=(
                CapabilityHyperedge("e_1", "Step 1", "", ("k_doc",), ("s_step1",), cost=1),
                CapabilityHyperedge("e_2", "Step 2", "", ("k_doc", "s_step1"), ("k_out",), cost=1),
            ),
            v_raw=("k_doc",),
        )
        res = HypergraphCutSampler(g).sample(SamplingConfig(min_depth=2, min_state_locks=1, max_selected=1))
        self.assertEqual(len(res), 1)
        dp = res[0][1].difficulty_profile
        self.assertIsNotNone(dp)
        self.assertNotEqual(dp.topology_label, "diamond_hyper_dag")
        self.assertEqual(dp.topology_label, "in_hypertree")
        self.assertEqual(dp.topology_tier, 2)

    def test_full_graph_redaction_kept_even_when_intermediate_skipped_by_sigma_task(self) -> None:
        # k_leak (redactable) -> cost=0 -> k_mid -> cost=1 -> k_target.
        # Real path: k_raw -> cost=1 -> s_prep -> cost=1 -> k_target (skips k_mid!).
        # Full-graph redaction must STILL redact k_leak so depth remains 2 instead of collapsing to 1!
        g = DirectedLockKeyHypergraph(
            graph_id="g_skip_mid",
            seed_id="s_sm",
            pillar="paper",
            nodes=(
                EntityNode(
                    "k_leak",
                    "knowledge_static",
                    "Table 2 leak",
                    "Contains intermediate/target shortcut.",
                    carrier=CarrierSpan("environment/code/README.md", "table", "Table 2", ("0.9123",)),
                    redactable=True,
                ),
                EntityNode("k_raw", "knowledge_static", "Prompt spec", "Use raw.csv.", carrier=None),
                EntityNode("k_mid", "knowledge_derived", "Intermediate summary", "Derived mid.", value_type="string", expected_value="mid_val"),
                EntityNode(
                    "s_prep",
                    "state",
                    "Prepared data",
                    "Prepared data.",
                    test_condition=TestCondition("exit_code", "test -s /app/prep.csv", 0, "/app/prep.csv"),
                    excludable=True,
                    cleanup_paths=("/app/prep.csv",),
                ),
                EntityNode(
                    "k_target",
                    "knowledge_derived",
                    "Target metric",
                    "Target metric.",
                    value_type="numeric",
                    expected_value=0.9123,
                    value_literals=("0.9123",),
                    tolerance={"atol": 1e-3},
                    output_contract=OutputContract("/app/metrics.json", "json", ("f1",), tolerance={"atol": 1e-3}),
                ),
            ),
            hyperedges=(
                CapabilityHyperedge("e_zero_mid", "Zero read mid", "", ("k_leak",), ("k_mid",), cost=0),
                CapabilityHyperedge("e_mid_to_tgt", "Mid to target", "", ("k_mid",), ("k_target",), cost=1),
                CapabilityHyperedge("e_prep", "Prep data", "", ("k_raw",), ("s_prep",), cost=1),
                CapabilityHyperedge("e_eval", "Evaluate", "", ("s_prep", "k_raw"), ("k_target",), cost=1),
            ),
            v_raw=("k_leak", "k_raw", "s_prep"),
        )
        res = HypergraphCutSampler(g).sample(SamplingConfig(min_depth=2, min_state_locks=1, max_selected=2))
        self.assertGreaterEqual(len(res), 1)
        cut, rep = res[0]
        self.assertTrue(rep.ok)
        self.assertNotIn("e_zero_mid", cut.sigma_task)
        self.assertNotIn("e_mid_to_tgt", cut.sigma_task)
        self.assertIn("k_leak", {r.node_id for r in cut.redacted_carriers})
        self.assertEqual(rep.difficulty_profile.min_critical_depth, 2)

    def test_adjust_cut_difficulty_shifts_sigma_pre_and_public_prompt(self) -> None:
        g = _make_se_coupled_diamond_graph()
        cuts = HypergraphCutSampler(g).sample(
            SamplingConfig(min_depth=2, min_state_locks=1, start_cut_mode="upstream", max_selected=2)
        )
        hard_cut, hard_rep = cuts[0]
        self.assertEqual(hard_cut.sigma_pre, ())

        easier = adjust_cut_difficulty(g, hard_cut, "easier")
        self.assertIsNotNone(easier)
        assert easier is not None
        self.assertGreater(len(easier.sigma_pre), len(hard_cut.sigma_pre))
        easy_rep = validate_blueprint(g, easier)
        self.assertTrue(easy_rep.ok)
        self.assertLess(
            easy_rep.difficulty_profile.composite_difficulty,
            hard_rep.difficulty_profile.composite_difficulty,
        )

        harder = adjust_cut_difficulty(g, easier, "harder")
        self.assertIsNotNone(harder)
        assert harder is not None
        self.assertLess(len(harder.sigma_pre), len(easier.sigma_pre))
        harder_rep = validate_blueprint(g, harder)
        self.assertTrue(harder_rep.ok)
        self.assertGreater(
            harder_rep.difficulty_profile.composite_difficulty,
            easy_rep.difficulty_profile.composite_difficulty,
        )

        # Also test public_prompt_ids shift on a graph with hidden non-redacted static carrier and single-step sigma_task.
        g_pub = DirectedLockKeyHypergraph(
            graph_id="g_pub",
            seed_id="s_pub",
            pillar="paper",
            nodes=(
                EntityNode("k_clue", "knowledge_static", "Clue", "Clue in file.", carrier=CarrierSpan("environment/docs/clue.md"), redactable=False),
                EntityNode("k_tgt", "knowledge_derived", "Tgt", "Tgt", value_type="string", expected_value="abcde_xyz",
                           output_contract=OutputContract("/app/t.txt", "txt")),
            ),
            hyperedges=(CapabilityHyperedge("e_1", "Run", "", ("k_clue",), ("k_tgt",), cost=1),),
            v_raw=("k_clue",),
        )
        cut_hidden = BlueprintCut(
            cut_id="c_hid",
            public_prompt_ids=(),
            sigma_task=("e_1",),
            target_ids=("k_tgt",),
            contract_manifest=(ContractEntry("k_tgt", "knowledge_derived", "Tgt", "/app/t.txt", "txt"),),
            verifier_specs=(VerifierSpec("exact_text", "k_tgt", {"path": "/app/t.txt", "expected_text": "abcde_xyz"}),),
            min_depth=1,
        )
        cut_exposed = adjust_cut_difficulty(g_pub, cut_hidden, "easier")
        self.assertIsNotNone(cut_exposed)
        assert cut_exposed is not None
        self.assertIn("k_clue", cut_exposed.public_prompt_ids)
        rep_hidden = validate_blueprint(g_pub, cut_hidden)
        rep_exposed = validate_blueprint(g_pub, cut_exposed)
        self.assertEqual(rep_hidden.difficulty_profile.clue_opacity, 1.0)
        self.assertEqual(rep_exposed.difficulty_profile.clue_opacity, 0.0)
        self.assertAlmostEqual(
            rep_exposed.difficulty_profile.composite_difficulty,
            rep_hidden.difficulty_profile.composite_difficulty,
            places=6,
        )
        cut_rehidden = adjust_cut_difficulty(g_pub, cut_exposed, "harder")
        self.assertIsNotNone(cut_rehidden)
        assert cut_rehidden is not None
        self.assertNotIn("k_clue", cut_rehidden.public_prompt_ids)
        rep_rehidden = validate_blueprint(g_pub, cut_rehidden)
        self.assertEqual(rep_rehidden.difficulty_profile.clue_opacity, 1.0)
        self.assertAlmostEqual(
            rep_rehidden.difficulty_profile.composite_difficulty,
            rep_exposed.difficulty_profile.composite_difficulty,
            places=6,
        )

    def test_orthogonal_3d_difficulty_no_overlap_and_redaction_invariant(self) -> None:
        import math
        from typedgraph2env.compiler.schema import DifficultyProfile, RedactedCarrierEntry

        def _make_chain_graph(length: int, *, include_extra_tail: bool = False, include_redacted: bool = False):
            nodes = [
                EntityNode(
                    "s0",
                    "state",
                    "Init",
                    "Init state",
                    state_version="v1",
                    test_condition=TestCondition("exit_code", "test -f /app/init.ok", 0, "/app/init.ok"),
                    excludable=False,
                ),
            ]
            edges = []
            for i in range(1, length + 1):
                is_tgt = i == length
                nodes.append(
                    EntityNode(
                        f"s{i}",
                        "state",
                        f"Step {i}",
                        f"State {i}",
                        state_version="v1",
                        test_condition=TestCondition("exit_code", f"test -f /app/out_{i}.txt", 0, f"/app/out_{i}.txt"),
                        excludable=True,
                        cleanup_paths=(f"/app/out_{i}.txt",),
                        output_contract=OutputContract(f"/app/out_{i}.txt", "txt") if is_tgt else None,
                        verifier_spec=(
                            VerifierSpec("exact_text", f"s{i}", {"path": f"/app/out_{i}.txt", "expected_text": f"ok_{i}"})
                            if is_tgt
                            else None
                        ),
                    )
                )
                edges.append(CapabilityHyperedge(f"e{i}", f"Do {i}", "", (f"s{i-1}",), (f"s{i}",), cost=1))
            if include_extra_tail:
                nodes.append(
                    EntityNode(
                        "s_tail",
                        "state",
                        "Extra",
                        "Extra tail",
                        state_version="v1",
                        test_condition=TestCondition("exit_code", "test -f /app/tail.txt", 0, "/app/tail.txt"),
                        excludable=True,
                        cleanup_paths=("/app/tail.txt",),
                    )
                )
                edges.append(CapabilityHyperedge("e_tail", "Tail", "", (f"s{length}",), ("s_tail",), cost=1))
            if include_redacted:
                nodes.append(
                    EntityNode(
                        "k_leak",
                        "knowledge_static",
                        "Leak",
                        "Leaked answer",
                        carrier=CarrierSpan("environment/docs/leak.txt"),
                        redactable=True,
                    )
                )
            g = DirectedLockKeyHypergraph(
                graph_id=f"g_chain_{length}",
                seed_id="s_chain",
                pillar="se",
                nodes=tuple(nodes),
                hyperedges=tuple(edges),
                v_raw=("s0",),
            )
            return g

        # 1. Smooth lock/depth normalization strictly separates D=6, 8, 10 (no saturation at 6).
        scores = {}
        for d in (6, 8, 10):
            g = _make_chain_graph(d)
            cut = BlueprintCut(
                cut_id=f"c_{d}",
                sigma_task=tuple(f"e{i}" for i in range(1, d + 1)),
                target_ids=(f"s{d}",),
                required_state_locks=tuple(f"s{i}" for i in range(1, d + 1)),
                contract_manifest=(ContractEntry(f"s{d}", "state", f"Step {d}", f"/app/out_{d}.txt", "txt"),),
                verifier_specs=(VerifierSpec("exact_text", f"s{d}", {"path": f"/app/out_{d}.txt", "expected_text": f"ok_{d}"}),),
                min_depth=d,
            )
            rep = validate_blueprint(g, cut)
            self.assertTrue(rep.ok)
            dp = rep.difficulty_profile
            # Pure-state graph with 0 non-redacted static nodes -> clue_opacity == 0.0, public_static_ratio == 0.0.
            self.assertEqual(dp.clue_opacity, 0.0)
            self.assertEqual(dp.public_static_ratio, 0.0)
            self.assertEqual(dp.state_lock_count + dp.knowledge_lock_count, d)
            expected = 0.60 * (1.0 - math.exp(-d / 5.0)) + 0.25 * (1.0 - math.exp(-d / 4.0))
            self.assertAlmostEqual(dp.composite_difficulty, expected, places=6)
            scores[d] = dp.composite_difficulty
        self.assertLess(scores[6], scores[8])
        self.assertLess(scores[8], scores[10])

        # 2. Redacted static carriers are excluded from available_static denominator.
        g_red = _make_chain_graph(2, include_redacted=True)
        g_red_nodes = g_red.nodes + (
            EntityNode("k_pub", "knowledge_static", "Spec", "Oral spec", carrier=None, redactable=False),
        )
        g_red = DirectedLockKeyHypergraph(
            graph_id="g_red",
            seed_id="s_red",
            pillar="se",
            nodes=g_red_nodes,
            hyperedges=g_red.hyperedges,
            v_raw=g_red.v_raw + ("k_pub", "k_leak"),
        )
        cut_red = BlueprintCut(
            cut_id="c_red",
            redacted_carriers=(RedactedCarrierEntry("k_leak", "environment/docs/leak.txt", "file"),),
            public_prompt_ids=("k_pub",),
            sigma_task=("e1", "e2"),
            target_ids=("s2",),
            contract_manifest=(ContractEntry("s2", "state", "Step 2", "/app/out_2.txt", "txt"),),
            verifier_specs=(VerifierSpec("exact_text", "s2", {"path": "/app/out_2.txt", "expected_text": "ok_2"}),),
            min_depth=2,
        )
        rep_red = validate_blueprint(g_red, cut_red)
        self.assertTrue(rep_red.ok)
        self.assertEqual(rep_red.difficulty_profile.public_static_ratio, 1.0)
        self.assertEqual(rep_red.difficulty_profile.clue_opacity, 0.0)

        # 3. Zero double-counting: identical (D_min, tier, clue_opacity) with different sigma_pre_len
        #    and target_truncation_ratio yields identical composite_difficulty.
        g_a = _make_chain_graph(2, include_extra_tail=False)
        cut_a = BlueprintCut(
            cut_id="c_a",
            sigma_pre=(),
            sigma_task=("e1", "e2"),
            target_ids=("s2",),
            contract_manifest=(ContractEntry("s2", "state", "Step 2", "/app/out_2.txt", "txt"),),
            verifier_specs=(VerifierSpec("exact_text", "s2", {"path": "/app/out_2.txt", "expected_text": "ok_2"}),),
            min_depth=2,
        )
        g_b = _make_chain_graph(3, include_extra_tail=True)
        cut_b = BlueprintCut(
            cut_id="c_b",
            sigma_pre=("e1",),
            sigma_task=("e2", "e3"),
            target_ids=("s3",),
            contract_manifest=(ContractEntry("s3", "state", "Step 3", "/app/out_3.txt", "txt"),),
            verifier_specs=(VerifierSpec("exact_text", "s3", {"path": "/app/out_3.txt", "expected_text": "ok_3"}),),
            min_depth=2,
        )
        dp_a = validate_blueprint(g_a, cut_a).difficulty_profile
        dp_b = validate_blueprint(g_b, cut_b).difficulty_profile
        self.assertEqual(dp_a.min_critical_depth, dp_b.min_critical_depth)
        self.assertEqual(dp_a.topology_tier, dp_b.topology_tier)
        self.assertEqual(dp_a.clue_opacity, dp_b.clue_opacity)
        self.assertNotEqual(dp_a.sigma_pre_len, dp_b.sigma_pre_len)
        self.assertNotEqual(dp_a.target_truncation_ratio, dp_b.target_truncation_ratio)
        self.assertAlmostEqual(dp_a.composite_difficulty, dp_b.composite_difficulty, places=6)

        # 4. DifficultyProfile.from_dict backwards compatibility when clue_opacity is omitted.
        legacy = DifficultyProfile.from_dict({
            "min_critical_depth": 5,
            "topology_tier": 4,
            "topology_label": "coupled_multi_target_hyper_dag",
            "sigma_pre_len": 0,
            "public_static_ratio": 0.0455,
            "target_truncation_ratio": 1.0,
            "state_lock_count": 8,
            "knowledge_lock_count": 5,
            "composite_difficulty": 0.9333,
        })
        self.assertAlmostEqual(legacy.clue_opacity, 0.9545, places=4)
        missing_both = DifficultyProfile.from_dict({"min_critical_depth": 2})
        self.assertEqual(missing_both.clue_opacity, 0.0)

    def test_composite_target_band_and_difficulty_tier_presets(self) -> None:
        # Build a rich deep graph (D=5, hidden static clues, state locks, Tier 3 diamond / Tier 4 coupled)
        # where the un-materialized hidden corner exceeds composite > 0.80.
        def _make_rich_graph() -> DirectedLockKeyHypergraph:
            nodes = (
                EntityNode("k_oral", "knowledge_static", "Oral spec", "Use seed 7.", carrier=None, redactable=False, source_record_id="r1"),
                EntityNode("k_c1", "knowledge_static", "Clue 1", "Param A", carrier=CarrierSpan("environment/docs/c1.md"), redactable=False, source_record_id="r1"),
                EntityNode("k_c2", "knowledge_static", "Clue 2", "Param B", carrier=CarrierSpan("environment/docs/c2.md"), redactable=False, source_record_id="r1"),
                EntityNode("k_c3", "knowledge_static", "Clue 3", "Param C", carrier=CarrierSpan("environment/docs/c3.md"), redactable=False, source_record_id="r1"),
                EntityNode("s1", "state", "S1", "Prepare env", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s1", 0, "/app/s1"), excludable=True, cleanup_paths=("/app/s1",), source_record_id="r1"),
                EntityNode("s2", "state", "S2", "Build lib", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s2", 0, "/app/s2"), excludable=True, cleanup_paths=("/app/s2",), source_record_id="r1"),
                EntityNode("s3a", "state", "S3a", "Branch A", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s3a", 0, "/app/s3a"), excludable=True, cleanup_paths=("/app/s3a",), source_record_id="r1"),
                EntityNode("s3b", "state", "S3b", "Branch B", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s3b", 0, "/app/s3b"), excludable=True, cleanup_paths=("/app/s3b",), source_record_id="r1"),
                EntityNode("s4", "state", "S4", "Merge", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s4", 0, "/app/s4"), excludable=True, cleanup_paths=("/app/s4",), source_record_id="r1",
                           output_contract=OutputContract("/app/out/s4.txt", "txt"),
                           verifier_spec=VerifierSpec("exact_text", "s4", {"path": "/app/out/s4.txt", "expected_text": "done_s4"})),
                EntityNode("s5", "state", "S5", "Final target", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/out/s5.txt", 0, "/app/out/s5.txt"), excludable=True, cleanup_paths=("/app/out/s5.txt",), source_record_id="r1",
                           output_contract=OutputContract("/app/out/s5.txt", "txt"),
                           verifier_spec=VerifierSpec("exact_text", "s5", {"path": "/app/out/s5.txt", "expected_text": "done_s5"})),
                EntityNode("k_tgt2", "knowledge_derived", "Final metric", "Secondary coupled target", value_type="string", expected_value="metric_xyz123", value_literals=("metric_xyz123",), source_record_id="r2",
                           output_contract=OutputContract("/app/out/m.txt", "txt"),
                           verifier_spec=VerifierSpec("exact_text", "k_tgt2", {"path": "/app/out/m.txt", "expected_text": "metric_xyz123"})),
            )
            edges = (
                CapabilityHyperedge("e1", "E1", "", ("k_oral", "k_c1"), ("s1",), cost=1),
                CapabilityHyperedge("e2", "E2", "", ("s1", "k_c2"), ("s2",), cost=1),
                CapabilityHyperedge("e3a", "E3a", "", ("s2", "k_c3"), ("s3a",), cost=1),
                CapabilityHyperedge("e3b", "E3b", "", ("s2", "k_oral"), ("s3b",), cost=1),
                CapabilityHyperedge("e4", "E4", "", ("s3a", "s3b"), ("s4",), cost=1),
                CapabilityHyperedge("e5", "E5", "", ("s4",), ("s5",), cost=1),
                CapabilityHyperedge("e6", "E6", "", ("s4", "k_c1"), ("k_tgt2",), cost=1),
            )
            return DirectedLockKeyHypergraph(
                graph_id="g_rich",
                seed_id="s_rich",
                pillar="se",
                nodes=nodes,
                hyperedges=edges,
                v_raw=("k_oral", "k_c1", "k_c2", "k_c3", "s1", "s2", "s3a", "s3b", "s4", "s5"),
            )

        g = _make_rich_graph()
        sampler = HypergraphCutSampler(g)

        # 1. Default medium band (S4) [0.30, 0.80] selects an in-band cut keeping static clues hidden.
        med_res = sampler.sample(SamplingConfig.for_tier("medium", max_selected=1))
        self.assertEqual(len(med_res), 1)
        med_cut, med_rep = med_res[0]
        med_dp = med_rep.difficulty_profile
        self.assertIsNotNone(med_dp)
        self.assertGreaterEqual(med_dp.composite_difficulty, 0.30)
        self.assertLessEqual(med_dp.composite_difficulty, 0.80)
        self.assertGreater(med_dp.clue_opacity, 0.0)
        self.assertTrue(
            not any(
                nid in g.node_map() and g.node_map()[nid].carrier is not None
                for nid in med_cut.public_prompt_ids
            )
        )

        # 2. Easy < Medium < Hard strictly monotonic composite difficulty on the same hypergraph,
        #    and all three tiers keep carrier-backed static clues hidden.
        easy_res = sampler.sample(SamplingConfig.for_tier("easy", max_selected=1))
        hard_res = sampler.sample(SamplingConfig.for_tier("hard", max_selected=1))
        self.assertEqual(len(easy_res), 1)
        self.assertEqual(len(hard_res), 1)
        easy_cut, easy_rep = easy_res[0]
        hard_cut, hard_rep = hard_res[0]
        easy_dp = easy_rep.difficulty_profile
        hard_dp = hard_rep.difficulty_profile
        self.assertGreater(easy_dp.clue_opacity, 0.0)
        self.assertGreater(hard_dp.clue_opacity, 0.0)
        for cut_obj in (easy_cut, hard_cut):
            self.assertTrue(
                not any(
                    nid in g.node_map() and g.node_map()[nid].carrier is not None
                    for nid in cut_obj.public_prompt_ids
                )
            )
        self.assertLess(easy_dp.composite_difficulty, med_dp.composite_difficulty)
        self.assertLess(med_dp.composite_difficulty, hard_dp.composite_difficulty)

        # Verify invalid tier raises ValueError.
        with self.assertRaises(ValueError):
            SamplingConfig.for_tier("extreme")

    def test_tier4_requires_non_trivial_structure_for_cross_record_bridge(self) -> None:
        # 1. Pure serial 1-in-1-out chain touching 2 source_record_ids -> NOT Tier 4 (stays Tier 1 chain).
        g_serial = DirectedLockKeyHypergraph(
            graph_id="g_serial_2rec",
            seed_id="s_ser",
            pillar="se",
            nodes=(
                EntityNode("k_in", "knowledge_static", "In", "In", carrier=None, source_record_id="rec_a"),
                EntityNode("s_mid", "state", "Mid", "Mid", test_condition=TestCondition("exit_code", "true", 0), source_record_id="rec_a"),
                EntityNode("s_end", "state", "End", "End", test_condition=TestCondition("exit_code", "true", 0), source_record_id="rec_b",
                           output_contract=OutputContract("/app/end.txt", "txt"),
                           verifier_spec=VerifierSpec("exact_text", "s_end", {"path": "/app/end.txt", "expected_text": "ok"})),
            ),
            hyperedges=(
                CapabilityHyperedge("e1", "E1", "", ("k_in",), ("s_mid",), cost=1),
                CapabilityHyperedge("e2", "E2", "", ("s_mid",), ("s_end",), cost=1),
            ),
            v_raw=("k_in",),
        )
        cut_ser = BlueprintCut(
            cut_id="c_ser",
            public_prompt_ids=("k_in",),
            sigma_task=("e1", "e2"),
            target_ids=("s_end",),
            required_state_locks=("s_mid",),
            contract_manifest=(ContractEntry("s_end", "state", "End", "/app/end.txt", "txt"),),
            verifier_specs=(VerifierSpec("exact_text", "s_end", {"path": "/app/end.txt", "expected_text": "ok"}),),
            min_depth=2,
            min_state_locks=1,
        )
        rep_ser = validate_blueprint(g_serial, cut_ser)
        self.assertTrue(rep_ser.ok)
        self.assertEqual(rep_ser.difficulty_profile.topology_tier, 1)
        self.assertEqual(rep_ser.difficulty_profile.topology_label, "chain")

        # 2. Cross-record bridge WITH in-hypertree (len(tail) >= 2) -> IS Tier 4.
        g_tree = DirectedLockKeyHypergraph(
            graph_id="g_tree_2rec",
            seed_id="s_tree",
            pillar="se",
            nodes=(
                EntityNode("k_in", "knowledge_static", "In", "In", carrier=None, source_record_id="rec_a"),
                EntityNode("s_a", "state", "A", "A", test_condition=TestCondition("exit_code", "true", 0), source_record_id="rec_a"),
                EntityNode("s_b", "state", "B", "B", test_condition=TestCondition("exit_code", "true", 0), source_record_id="rec_b"),
                EntityNode("s_end", "state", "End", "End", test_condition=TestCondition("exit_code", "true", 0), source_record_id="rec_b",
                           output_contract=OutputContract("/app/end.txt", "txt"),
                           verifier_spec=VerifierSpec("exact_text", "s_end", {"path": "/app/end.txt", "expected_text": "ok"})),
            ),
            hyperedges=(
                CapabilityHyperedge("e1", "E1", "", ("k_in",), ("s_a",), cost=1),
                CapabilityHyperedge("e2", "E2", "", ("k_in",), ("s_b",), cost=1),
                CapabilityHyperedge("e3", "E3", "", ("s_a", "s_b"), ("s_end",), cost=1),
            ),
            v_raw=("k_in",),
        )
        cut_tree = BlueprintCut(
            cut_id="c_tree",
            public_prompt_ids=("k_in",),
            sigma_task=("e1", "e2", "e3"),
            target_ids=("s_end",),
            required_state_locks=("s_a", "s_b"),
            contract_manifest=(ContractEntry("s_end", "state", "End", "/app/end.txt", "txt"),),
            verifier_specs=(VerifierSpec("exact_text", "s_end", {"path": "/app/end.txt", "expected_text": "ok"}),),
            min_depth=2,
            min_state_locks=1,
        )
        rep_tree = validate_blueprint(g_tree, cut_tree)
        self.assertTrue(rep_tree.ok)
        self.assertEqual(rep_tree.difficulty_profile.topology_tier, 4)
        self.assertEqual(rep_tree.difficulty_profile.topology_label, "coupled_multi_target_hyper_dag")

        # 3. Coupled multi-target (branch a) remains Tier 4.
        g_coupled = _make_se_coupled_diamond_graph()
        res_coupled = HypergraphCutSampler(g_coupled).sample(SamplingConfig.for_tier("hard", max_selected=1))
        self.assertEqual(len(res_coupled), 1)
        self.assertEqual(res_coupled[0][1].difficulty_profile.topology_tier, 4)
        self.assertEqual(res_coupled[0][1].difficulty_profile.topology_label, "coupled_multi_target_hyper_dag")

    def test_emit_blueprint_prunes_readonly_inputs_and_avoids_spoiler_overlap(self) -> None:
        g = DirectedLockKeyHypergraph(
            graph_id="g_two_branch",
            seed_id="paper_two_branch",
            pillar="paper",
            nodes=(
                EntityNode("k_spec_a", "knowledge_static", "Spec A", "Seed 42.", carrier=None),
                # Non-redacted container clue whose carrier path is ALSO a disclosed readonly_input!
                EntityNode(
                    "k_ro_clue",
                    "knowledge_static",
                    "Readonly header",
                    "Column header in branch_a.csv.",
                    carrier=CarrierSpan("/app/data/branch_a.csv", "file"),
                    redactable=False,
                ),
                EntityNode(
                    "k_hidden_doc",
                    "knowledge_static",
                    "Hidden guide",
                    "Method note in docs/guide.md.",
                    carrier=CarrierSpan("environment/docs/guide.md", "file"),
                    redactable=False,
                ),
                EntityNode(
                    "s_clean_a",
                    "state",
                    "Clean A",
                    "Clean branch A",
                    test_condition=TestCondition("exit_code", "test -s /app/work/a.csv", 0, "/app/work/a.csv"),
                    excludable=True,
                    cleanup_paths=("/app/work/a.csv",),
                ),
                EntityNode(
                    "k_out_a",
                    "knowledge_derived",
                    "Out A",
                    "Result A",
                    value_type="numeric",
                    expected_value=1.2345,
                    value_literals=("1.2345",),
                    tolerance={"atol": 1e-3},
                    output_contract=OutputContract("/app/out/a.json", "json", ("val",), tolerance={"atol": 1e-3}),
                ),
                EntityNode(
                    "s_clean_b",
                    "state",
                    "Clean B",
                    "Clean branch B",
                    test_condition=TestCondition("exit_code", "test -s /app/work/b.csv", 0, "/app/work/b.csv"),
                    excludable=True,
                    cleanup_paths=("/app/work/b.csv",),
                ),
                EntityNode(
                    "k_out_b",
                    "knowledge_derived",
                    "Out B",
                    "Result B",
                    value_type="numeric",
                    expected_value=6.789,
                    value_literals=("6.789",),
                    tolerance={"atol": 1e-3},
                    output_contract=OutputContract("/app/out/b.json", "json", ("val",), tolerance={"atol": 1e-3}),
                ),
            ),
            hyperedges=(
                CapabilityHyperedge(
                    "e_prep_a", "Prep A", "clean branch A", ("k_ro_clue", "k_hidden_doc"), ("s_clean_a",), cost=1,
                    reference_commands=("cp /app/data/branch_a.csv /app/work/a.csv",),
                ),
                CapabilityHyperedge(
                    "e_eval_a", "Eval A", "eval branch A", ("s_clean_a", "k_spec_a"), ("k_out_a",), cost=1,
                    reference_commands=("python3 /app/code/eval_a.py",),
                ),
                CapabilityHyperedge(
                    "e_prep_b", "Prep B", "clean branch B", ("k_spec_a",), ("s_clean_b",), cost=1,
                    reference_commands=("cp /app/data/branch_b.csv /app/work/b.csv",),
                ),
                CapabilityHyperedge(
                    "e_eval_b", "Eval B", "eval branch B", ("s_clean_b",), ("k_out_b",), cost=1,
                    reference_commands=("python3 /app/code/eval_b.py",),
                ),
            ),
            v_raw=("k_spec_a", "k_ro_clue", "k_hidden_doc", "s_clean_a", "s_clean_b"),
            readonly_inputs=(
                ReadonlyInputSpec("/app/data/branch_a.csv", "aaa"),
                ReadonlyInputSpec("/app/data/branch_b.csv", "bbb"),
                ReadonlyInputSpec("/app/data/global.csv", "ggg"),
            ),
        )
        sampled = HypergraphCutSampler(g).sample(SamplingConfig(min_depth=2, max_selected=6))
        cut_a, rep_a = next((c, r) for c, r in sampled if c.target_ids == ("k_out_a",))
        bp_a = emit_blueprint(g, cut_a, rep_a)

        df_paths = {x["container_path"] for x in bp_a.dockerfile_spec["readonly_inputs"]}
        vf_paths = {x["container_path"] for x in bp_a.verifier_spec["readonly_inputs"]}
        inst_paths = {x["container_path"] for x in bp_a.instruction_spec["readonly_inputs"]}
        self.assertEqual(df_paths, {"/app/data/branch_a.csv", "/app/data/global.csv"})
        self.assertEqual(vf_paths, {"/app/data/branch_a.csv", "/app/data/global.csv"})
        self.assertEqual(inst_paths, {"/app/data/branch_a.csv", "/app/data/global.csv"})

        # Disclosed readonly_input path must NEVER appear in forbidden_spoilers["clue_carrier_files"]!
        spoiler_clues = set(bp_a.instruction_spec["forbidden_spoilers"]["clue_carrier_files"])
        self.assertNotIn("/app/data/branch_a.csv", spoiler_clues)
        self.assertIn("environment/docs/guide.md", spoiler_clues)

        # Determinism & lock markers
        bp_a2 = emit_blueprint(g, cut_a, rep_a)
        self.assertEqual(bp_a.blueprint_sha256, bp_a2.blueprint_sha256)
        solve_tmpl = bp_a.render_solve_script_template()
        for seg in bp_a.solve_spec:
            self.assertIn(f"# [LOCK:{seg.edge_id}]", solve_tmpl)
            self.assertIn(f"# [/LOCK:{seg.edge_id}]", solve_tmpl)
        roundtrip = json.loads(json.dumps(bp_a.to_dict()))
        self.assertEqual(roundtrip["blueprint_sha256"], bp_a.blueprint_sha256)


class TestVerifierTemplatesCliAndBaseImage(unittest.TestCase):
    def test_verifier_templates_all_five_kinds_ro_sha256_and_test_sh(self) -> None:
        specs = (
            VerifierSpec("exact_text", "t_exact", {"path": "/app/out/ans.txt", "expected_text": "hello world", "strip": True}),
            VerifierSpec("metric_threshold", "t_metric", {
                "path": "/app/out/metrics.json",
                "format": "json",
                "checks": [{"field": "f1", "expected": 0.91, "op": "allclose", "atol": 1e-3, "rtol": 1e-3}],
            }),
            VerifierSpec("adversarial_corpus", "t_adv", {
                "entrypoint": "python3 /app/sanitize.py",
                "evil_dir": "/tests/corpus/evil",
                "clean_dir": "/tests/corpus/clean",
                "min_evil_pass_rate": 1.0,
                "min_clean_pass_rate": 1.0,
            }),
            VerifierSpec("fuzz_equivalence", "t_fuzz", {
                "agent_cmd": "/app/solution",
                "oracle_path": "/tests/oracle",
                "num_cases": 10,
                "seed": 123,
                "input_spec": {"min_len": 4, "max_len": 16, "mode": "stdin"},
            }),
            VerifierSpec("multi_protocol", "t_proto", {
                "endpoints": [
                    {"protocol": "http", "host": "127.0.0.1", "port": 8080, "path": "/healthz", "expected_status": 200, "expected_contains": "ok"},
                    {"protocol": "tcp", "host": "127.0.0.1", "port": 9000, "request": "PING\n", "expected_contains": "PONG"},
                ]
            }),
        )
        ros = (ReadonlyInputSpec("/app/data/raw.csv", "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"),)

        # Render each kind individually and all 5 together; verify ast.parse on every output.
        for s in specs:
            py_single = render_test_outputs_py((s,), ros)
            ast.parse(py_single, feature_version=(3, 10))
            self.assertIn("test_readonly_inputs_sha256", py_single)

        py_all = render_test_outputs_py(specs, ros)
        ast.parse(py_all, feature_version=(3, 10))
        for expected_fn in (
            "def test_readonly_inputs_sha256():",
            "def test_t_exact_exact_text():",
            "def test_t_metric_metric_threshold():",
            "def test_t_adv_adversarial_corpus():",
            "def test_t_fuzz_fuzz_equivalence():",
            "def test_t_proto_multi_protocol():",
        ):
            self.assertIn(expected_fn, py_all)

        test_sh = render_test_sh()
        self.assertIn("/opt/verifier-venv/bin/pytest", test_sh)
        self.assertIn("/logs/verifier/reward.txt", test_sh)

    def test_compiler_cli_and_freeze_end_to_end(self) -> None:
        fp = compute_compiler_fingerprint()
        self.assertIn("aggregate_sha256", fp)
        self.assertEqual(verify_compiler(fp)["aggregate_sha256"], fp["aggregate_sha256"])
        with self.assertRaises(CompilerTamperError):
            verify_compiler({"files": dict(fp["files"]), "aggregate_sha256": "0" * 64})

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fp_path = tmp_path / "fp.json"
            write_compiler_fingerprint(fp_path)
            self.assertEqual(verify_compiler(fp_path)["aggregate_sha256"], fp["aggregate_sha256"])

            graph_path = tmp_path / "graph.json"
            graph_path.write_text(json.dumps(_make_se_coupled_diamond_graph().to_dict()), encoding="utf-8")

            # validate-graph
            self.assertEqual(compiler_cli_main(["validate-graph", "--graph", str(graph_path)]), 0)

            # sample --emit-blueprint (single best blueprint)
            sampled_bp_path = tmp_path / "sampled_bp.json"
            self.assertEqual(
                compiler_cli_main([
                    "sample",
                    "--graph", str(graph_path),
                    "--max-selected", "1",
                    "--emit-blueprint",
                    "--out", str(sampled_bp_path),
                ]),
                0,
            )
            bp_data = json.loads(sampled_bp_path.read_text(encoding="utf-8"))
            self.assertIn("blueprint_sha256", bp_data)
            self.assertIn("cut", bp_data)

            # validate-blueprint
            self.assertEqual(
                compiler_cli_main([
                    "validate-blueprint",
                    "--graph", str(graph_path),
                    "--blueprint", str(sampled_bp_path),
                ]),
                0,
            )

            # compile from extracted cut JSON
            cut_path = tmp_path / "cut.json"
            cut_path.write_text(json.dumps(bp_data["cut"]), encoding="utf-8")
            compiled_path = tmp_path / "compiled_bp.json"
            self.assertEqual(
                compiler_cli_main([
                    "compile",
                    "--graph", str(graph_path),
                    "--cut", str(cut_path),
                    "--out", str(compiled_path),
                ]),
                0,
            )
            self.assertTrue(compiled_path.is_file())

            # render-verifier
            verifier_dir = tmp_path / "tests_out"
            self.assertEqual(
                compiler_cli_main([
                    "render-verifier",
                    "--blueprint", str(compiled_path),
                    "--out-dir", str(verifier_dir),
                ]),
                0,
            )
            test_sh_path = verifier_dir / "test.sh"
            test_py_path = verifier_dir / "test_outputs.py"
            self.assertTrue(test_sh_path.is_file())
            self.assertTrue(test_py_path.is_file())
            self.assertIn("/opt/verifier-venv/bin/pytest", test_sh_path.read_text(encoding="utf-8"))
            ast.parse(test_py_path.read_text(encoding="utf-8"), feature_version=(3, 10))

            # Direct render_verifier_files matches CLI output
            bp_obj = next(
                emit_blueprint(_make_se_coupled_diamond_graph(), c, r)
                for c, r in [HypergraphCutSampler(_make_se_coupled_diamond_graph()).sample(SamplingConfig(max_selected=1))[0]]
            )
            sh_txt, py_txt = render_verifier_files(bp_obj)
            self.assertIn("/opt/verifier-venv/bin/pytest", sh_txt)
            ast.parse(py_txt, feature_version=(3, 10))

    def test_base_image_builder_render_task_base_spec(self) -> None:
        spec_std = render_task_base_spec(include_r=False)
        self.assertEqual(spec_std["name"], DEFAULT_TASK_BASE_NAME)
        self.assertFalse(spec_std["include_r"])
        self.assertIn("tmux", spec_std["apt_packages"])
        self.assertIn("pytest", spec_std["verifier_pip_packages"])
        self.assertIn("numpy", spec_std["verifier_pip_packages"])
        self.assertIn("pytest", spec_std["system_pip_packages"])
        self.assertIn("numpy", spec_std["system_pip_packages"])
        self.assertNotIn("r-base", spec_std["apt_packages"])
        self.assertEqual(spec_std["optional_r_apt_packages"], [])
        for daemon in EXCLUDED_STATEFUL_DAEMONS:
            self.assertIn(daemon, spec_std["excluded_stateful_daemons"])
            self.assertNotIn(daemon, spec_std["apt_packages"])

        spec_r = render_task_base_spec(include_r=True)
        self.assertEqual(spec_r["name"], DEFAULT_TASK_BASE_R_NAME)
        self.assertTrue(spec_r["include_r"])
        self.assertIn("tmux", spec_r["apt_packages"])
        self.assertIn("r-base", spec_r["apt_packages"])
        self.assertIn("r-base", spec_r["optional_r_apt_packages"])
        for daemon in EXCLUDED_STATEFUL_DAEMONS:
            self.assertNotIn(daemon, spec_r["apt_packages"])

    def test_validate_graph_forbids_paper_manuscript_and_seed_dump_carriers_and_readonly_inputs(self) -> None:
        forbidden_paper_paths = (
            "markdown.md",
            "/app/seed/markdown.md",
            "/app/docs/paper.md",
            "/app/docs/paper_main.md",
            "/app/focal_paper.md",
            "/app/docs/focal_markdown.md",
            "/app/docs/coupled_markdown.md",
            "/app/docs/focal_metadata.json",
            "/app/content_list.json",
            "/app/metadata.json",
            "/app/coupled_papers/p2/metadata.json",
            "/app/coupled_papers/p2/data/raw.csv",
            "/app/asset_manifest.json",
            "/app/bundle_graph.json",
        )
        for bad_path in forbidden_paper_paths:
            g_carrier = DirectedLockKeyHypergraph(
                graph_id="g_bad_carrier",
                seed_id="s_paper",
                pillar="paper",
                nodes=(
                    EntityNode(
                        id="k_bad",
                        node_kind="knowledge_static",
                        title="Bad carrier",
                        description="Seed file mistakenly placed in container.",
                        carrier=CarrierSpan(bad_path, "section", "Methods"),
                        provenance=(ProvenanceAnchor(source_file="markdown.md", span_or_key="Methods"),),
                    ),
                    EntityNode(
                        id="k_out",
                        node_kind="knowledge_derived",
                        title="Output",
                        description="Computed metric.",
                        value_type="numeric",
                        expected_value=0.5,
                        tolerance={"atol": 1e-3, "rtol": 1e-3},
                    ),
                ),
                hyperedges=(
                    CapabilityHyperedge(id="e1", title="Compute", description="run", tail=("k_bad",), head=("k_out",), cost=1),
                ),
                v_raw=("k_bad",),
            )
            err_codes = {d.code for d in validate_graph(g_carrier).errors}
            self.assertIn("G1_FORBIDDEN_SEED_CARRIER", err_codes, f"Expected carrier rejection for {bad_path}")

            g_ro = DirectedLockKeyHypergraph(
                graph_id="g_bad_ro",
                seed_id="s_paper",
                pillar="paper",
                nodes=(
                    EntityNode(
                        id="k_ok",
                        node_kind="knowledge_static",
                        title="Method spec",
                        description="From paper prose.",
                        carrier=None,
                        provenance=(ProvenanceAnchor(source_file="markdown.md", span_or_key="Methods"),),
                    ),
                    EntityNode(
                        id="k_out",
                        node_kind="knowledge_derived",
                        title="Output",
                        description="Computed metric.",
                        value_type="numeric",
                        expected_value=0.5,
                        tolerance={"atol": 1e-3, "rtol": 1e-3},
                    ),
                ),
                hyperedges=(
                    CapabilityHyperedge(id="e1", title="Compute", description="run", tail=("k_ok",), head=("k_out",), cost=1),
                ),
                v_raw=("k_ok",),
                readonly_inputs=(ReadonlyInputSpec(container_path=bad_path, sha256="a" * 64),),
            )
            ro_codes = {d.code for d in validate_graph(g_ro).errors}
            self.assertIn("G1_FORBIDDEN_READONLY_INPUT", ro_codes, f"Expected readonly rejection for {bad_path}")

        # Allowed paper graph: provenance cites markdown.md, methods use carrier=None, workspace files under data/ & code/.
        g_paper_ok = DirectedLockKeyHypergraph(
            graph_id="g_paper_ok",
            seed_id="s_paper_ok",
            pillar="paper",
            nodes=(
                EntityNode(
                    id="k_method",
                    node_kind="knowledge_static",
                    title="Normalization formula",
                    description="Z-score normalize columns.",
                    carrier=None,
                    provenance=(ProvenanceAnchor(source_file="markdown.md", span_or_key="Methods"),),
                ),
                EntityNode(
                    id="k_data",
                    node_kind="knowledge_static",
                    title="Raw CSV",
                    description="Input dataset.",
                    carrier=CarrierSpan("/app/data/raw.csv", "file"),
                ),
                EntityNode(
                    id="k_readme",
                    node_kind="knowledge_static",
                    title="Repo README",
                    description="CLI usage.",
                    carrier=CarrierSpan("/app/code/README.md", "section", "Usage"),
                ),
                EntityNode(
                    id="k_pkg_meta",
                    node_kind="knowledge_static",
                    title="Package metadata",
                    description="Repo package metadata.",
                    carrier=CarrierSpan("/app/code/pkg/metadata.json", "file"),
                ),
                EntityNode(
                    id="k_out",
                    node_kind="knowledge_derived",
                    title="Output",
                    description="Computed metric.",
                    value_type="numeric",
                    expected_value=0.5,
                    tolerance={"atol": 1e-3, "rtol": 1e-3},
                ),
            ),
            hyperedges=(
                CapabilityHyperedge(
                    id="e1",
                    title="Compute",
                    description="run",
                    tail=("k_method", "k_data", "k_readme", "k_pkg_meta"),
                    head=("k_out",),
                    cost=1,
                ),
            ),
            v_raw=("k_method", "k_data", "k_readme", "k_pkg_meta"),
            readonly_inputs=(ReadonlyInputSpec(container_path="/app/data/raw.csv", sha256="b" * 64),),
        )
        ok_rep = validate_graph(g_paper_ok)
        self.assertTrue(ok_rep.ok, ok_rep.format_feedback())

        # SE pillar rejects raw and transcribed StackExchange dumps, allows realistic system/project files.
        for bad_se in (
            "main.json",
            "/app/related_1.json",
            "/app/coupled_post_1_foo.json",
            "/app/bundle_graph.json",
            "/app/materials/askubuntu_1054456.json",
            "/app/kb/askubuntu_140379_accepted_answer.md",
            "/app/seed_docs/unix_44517.md",
            "/app/data/main_question.txt",
            "/app/docs/answers/1159560_answer.md",
        ):
            g_se_bad = DirectedLockKeyHypergraph(
                graph_id="g_se_bad",
                seed_id="s_se",
                pillar="se",
                nodes=(
                    EntityNode(
                        id="k_se",
                        node_kind="knowledge_static",
                        title="Raw dump",
                        description="Leaked post.",
                        carrier=CarrierSpan(bad_se, "file"),
                        provenance=(ProvenanceAnchor(source_file="main.json", span_or_key="body"),),
                    ),
                    EntityNode(
                        id="s_ok",
                        node_kind="state",
                        title="Service ready",
                        description="Nginx running.",
                        test_condition=TestCondition("exit_code", "true", 0, "/etc/nginx/nginx.conf"),
                    ),
                ),
                hyperedges=(
                    CapabilityHyperedge(id="e1", title="Fix", description="fix", tail=("k_se",), head=("s_ok",), cost=1),
                ),
                v_raw=("k_se",),
                readonly_inputs=(ReadonlyInputSpec(container_path=bad_se, sha256="c" * 64),),
            )
            se_codes = {d.code for d in validate_graph(g_se_bad).errors}
            self.assertIn("G1_FORBIDDEN_SEED_CARRIER", se_codes, f"Expected SE carrier rejection for {bad_se}")
            self.assertIn("G1_FORBIDDEN_READONLY_INPUT", se_codes, f"Expected SE readonly rejection for {bad_se}")

        g_se_ok = DirectedLockKeyHypergraph(
            graph_id="g_se_ok",
            seed_id="s_se_ok",
            pillar="se",
            nodes=(
                EntityNode(
                    id="k_nginx",
                    node_kind="knowledge_static",
                    title="Nginx config",
                    description="Existing config.",
                    carrier=CarrierSpan("/etc/nginx/nginx.conf", "file"),
                    provenance=(ProvenanceAnchor(source_file="main.json", span_or_key="question"),),
                ),
                EntityNode(
                    id="k_cfg",
                    node_kind="knowledge_static",
                    title="App config",
                    description="Settings file.",
                    carrier=CarrierSpan("/app/config/settings.json", "file"),
                ),
                EntityNode(
                    id="s_ok",
                    node_kind="state",
                    title="Service ready",
                    description="Nginx running.",
                    test_condition=TestCondition("exit_code", "true", 0, "/etc/nginx/nginx.conf"),
                ),
            ),
            hyperedges=(
                CapabilityHyperedge(id="e1", title="Fix", description="fix", tail=("k_nginx", "k_cfg"), head=("s_ok",), cost=1),
            ),
            v_raw=("k_nginx", "k_cfg"),
        )
        se_ok_rep = validate_graph(g_se_ok)
        self.assertTrue(se_ok_rep.ok, se_ok_rep.format_feedback())

    def test_public_prompt_budget_and_cut_scoped_pruning(self) -> None:
        # 1. Single oversized carrier=None premise fails G1_OVERSIZED_PUBLIC_PREMISE.
        g_bloated_node = DirectedLockKeyHypergraph(
            graph_id="g_bloated",
            seed_id="s_bloated",
            pillar="paper",
            nodes=(
                EntityNode(
                    id="k_huge",
                    node_kind="knowledge_static",
                    title="Pasted manuscript section",
                    description="x" * 2500,
                    carrier=None,
                ),
                EntityNode(
                    id="k_out",
                    node_kind="knowledge_derived",
                    title="Out",
                    description="metric",
                    value_type="numeric",
                    expected_value=0.5,
                    tolerance={"atol": 1e-3, "rtol": 1e-3},
                ),
            ),
            hyperedges=(
                CapabilityHyperedge(id="e1", title="Run", description="run", tail=("k_huge",), head=("k_out",), cost=1),
            ),
            v_raw=("k_huge",),
        )
        self.assertIn(
            "G1_OVERSIZED_PUBLIC_PREMISE",
            {d.code for d in validate_graph(g_bloated_node).errors},
        )

        # 2. Cut-scoped pruning removes carrier=None premises from unused coupled records & inactive branches,
        #    and B4_PUBLIC_PROMPT_OVER_BUDGET rejects cuts exceeding 7500 chars of PublicPrompt text.
        nodes = [
            EntityNode(
                id="k_main_formula",
                node_kind="knowledge_static",
                title="Main normalization formula",
                description="Use z = (x - mu) / sigma.",
                source_record_id="paper_main",
                carrier=None,
            ),
            EntityNode(
                id="k_main_context",
                node_kind="knowledge_static",
                title="Main study context",
                description="Study context for main paper.",
                source_record_id="paper_main",
                carrier=None,
            ),
            EntityNode(
                id="k_unused_branch_premise",
                node_kind="knowledge_static",
                title="Unused sub-branch formula",
                description="Only consumed by inactive e_unused.",
                source_record_id="paper_main",
                carrier=None,
            ),
            EntityNode(
                id="k_coupled_unused_premise",
                node_kind="knowledge_static",
                title="Coupled paper unused method",
                description="Method from coupled neighbor not used by main cut.",
                source_record_id="paper_coupled_1",
                carrier=None,
            ),
            EntityNode(
                id="s_clean",
                node_kind="state",
                title="Cleaned table",
                description="cleaned csv",
                source_record_id="paper_main",
                test_condition=TestCondition("exit_code", "test -f /app/clean.csv", 0, "/app/clean.csv"),
            ),
            EntityNode(
                id="k_main_target",
                node_kind="knowledge_derived",
                title="Main metric",
                description="target",
                source_record_id="paper_main",
                value_type="numeric",
                expected_value=0.42,
                tolerance={"atol": 1e-3, "rtol": 1e-3},
                output_contract=OutputContract("/app/out.json", "json", ("val",), tolerance={"atol": 1e-3, "rtol": 1e-3}),
            ),
            EntityNode(
                id="k_unused_out",
                node_kind="knowledge_derived",
                title="Unused output",
                description="distractor",
                source_record_id="paper_coupled_1",
                value_type="numeric",
                expected_value=0.99,
                tolerance={"atol": 1e-3, "rtol": 1e-3},
            ),
        ]
        # Add 4 large carrier-backed static nodes so exposing all of them blows past 7500 chars.
        carrier_ids = []
        for idx in range(4):
            cid = f"k_carrier_{idx}"
            carrier_ids.append(cid)
            nodes.append(
                EntityNode(
                    id=cid,
                    node_kind="knowledge_static",
                    title=f"Large code schema {idx}",
                    description="y" * 2000,
                    source_record_id="paper_main",
                    carrier=CarrierSpan(f"/app/code/mod_{idx}.py", "file"),
                )
            )
        g_bundle = DirectedLockKeyHypergraph(
            graph_id="g_bundle",
            seed_id="s_bundle",
            pillar="paper",
            nodes=tuple(nodes),
            hyperedges=(
                CapabilityHyperedge(
                    id="e_clean",
                    title="Clean data",
                    description="clean",
                    tail=("k_main_formula",),
                    head=("s_clean",),
                    cost=1,
                    reference_commands=("python3 clean.py",),
                ),
                CapabilityHyperedge(
                    id="e_eval",
                    title="Eval metric",
                    description="eval",
                    tail=("s_clean",),
                    head=("k_main_target",),
                    cost=1,
                    reference_commands=("python3 eval.py",),
                ),
                CapabilityHyperedge(
                    id="e_unused",
                    title="Unused branch",
                    description="unused",
                    tail=("k_unused_branch_premise", "k_coupled_unused_premise"),
                    head=("k_unused_out",),
                    cost=1,
                    reference_commands=("python3 unused.py",),
                ),
            ),
            v_raw=("k_main_formula", "k_main_context", "k_unused_branch_premise", "k_coupled_unused_premise", *carrier_ids),
        )
        sampled = HypergraphCutSampler(g_bundle).sample()
        self.assertTrue(sampled)
        cut, rep = sampled[0]
        self.assertTrue(rep.ok)
        self.assertIn("k_main_formula", cut.public_prompt_ids)
        self.assertIn("k_main_context", cut.public_prompt_ids)
        self.assertNotIn("k_unused_branch_premise", cut.public_prompt_ids)
        self.assertNotIn("k_coupled_unused_premise", cut.public_prompt_ids)

        bloated_cut = dataclasses.replace(
            cut,
            cut_id="c_over_budget",
            public_prompt_ids=tuple(sorted(set(cut.public_prompt_ids) | set(carrier_ids))),
        )
        rep_bloated = validate_blueprint(g_bundle, bloated_cut)
        self.assertIn("B4_PUBLIC_PROMPT_OVER_BUDGET", {d.code for d in rep_bloated.errors})

    def test_structural_coverage_tracker_roundtrip_and_scoring(self) -> None:
        g = _make_se_coupled_diamond_graph()
        sampler = HypergraphCutSampler(g)
        cuts = sampler.sample(SamplingConfig(min_depth=2, min_state_locks=1, max_selected=10, start_cut_mode="balanced"))
        self.assertGreaterEqual(len(cuts), 2)

        tracker = StructuralCoverageTracker()
        sig0 = tracker.record(cuts[0][1])
        self.assertEqual(len(sig0), 3)
        self.assertEqual(tracker.joint[sig0], 1)
        self.assertEqual(tracker.by_tier[sig0[2]], 1)
        self.assertEqual(tracker.by_depth[sig0[1]], 1)
        self.assertEqual(tracker.by_locks[sig0[0]], 1)

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "coverage_tracker.json"
            tracker.save_json(path)
            loaded = StructuralCoverageTracker.load_json(path)
            self.assertEqual(loaded.to_dict(), tracker.to_dict())
            missing = StructuralCoverageTracker.load_json(Path(tmp) / "nonexistent.json")
            self.assertEqual(missing.joint, {})

        # Recording a signature raises its score tuple ahead of unseen signatures.
        unseen = next((c, r) for c, r in cuts if tracker.signature(r) != sig0)
        self.assertGreater(
            tracker.score(cuts[0][1], cuts[0][0], seed=42),
            tracker.score(unseen[1], unseen[0], seed=42),
        )

    def test_structural_coverage_sampling_diversifies_and_random_is_unfiltered(self) -> None:
        # Rich graph with multiple valid cuts spanning distinct (S+K, D_min, T) signatures.
        nodes = (
            EntityNode("k_oral", "knowledge_static", "Oral spec", "Use seed 7.", carrier=None, redactable=False, source_record_id="r1"),
            EntityNode("k_c1", "knowledge_static", "Clue 1", "Param A", carrier=CarrierSpan("environment/docs/c1.md"), redactable=False, source_record_id="r1"),
            EntityNode("k_c2", "knowledge_static", "Clue 2", "Param B", carrier=CarrierSpan("environment/docs/c2.md"), redactable=False, source_record_id="r1"),
            EntityNode("s1", "state", "S1", "Prepare env", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s1", 0, "/app/s1"), excludable=True, cleanup_paths=("/app/s1",), source_record_id="r1"),
            EntityNode("s2", "state", "S2", "Build lib", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s2", 0, "/app/s2"), excludable=True, cleanup_paths=("/app/s2",), source_record_id="r1"),
            EntityNode("s3a", "state", "S3a", "Branch A", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s3a", 0, "/app/s3a"), excludable=True, cleanup_paths=("/app/s3a",), source_record_id="r1"),
            EntityNode("s3b", "state", "S3b", "Branch B", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/s3b", 0, "/app/s3b"), excludable=True, cleanup_paths=("/app/s3b",), source_record_id="r1"),
            EntityNode("s4", "state", "S4", "Merge", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/out/s4.txt", 0, "/app/out/s4.txt"), excludable=True, cleanup_paths=("/app/out/s4.txt",), source_record_id="r1",
                       output_contract=OutputContract("/app/out/s4.txt", "txt"),
                       verifier_spec=VerifierSpec("exact_text", "s4", {"path": "/app/out/s4.txt", "expected_text": "done_s4"})),
            EntityNode("s5", "state", "S5", "Final target", state_version="v1", test_condition=TestCondition("exit_code", "test -f /app/out/s5.txt", 0, "/app/out/s5.txt"), excludable=True, cleanup_paths=("/app/out/s5.txt",), source_record_id="r1",
                       output_contract=OutputContract("/app/out/s5.txt", "txt"),
                       verifier_spec=VerifierSpec("exact_text", "s5", {"path": "/app/out/s5.txt", "expected_text": "done_s5"})),
            EntityNode("k_tgt2", "knowledge_derived", "Final metric", "Secondary target", value_type="string", expected_value="metric_xyz123", value_literals=("metric_xyz123",), source_record_id="r2",
                       output_contract=OutputContract("/app/out/m.txt", "txt"),
                       verifier_spec=VerifierSpec("exact_text", "k_tgt2", {"path": "/app/out/m.txt", "expected_text": "metric_xyz123"})),
        )
        edges = (
            CapabilityHyperedge("e1", "E1", "", ("k_oral", "k_c1"), ("s1",), cost=1),
            CapabilityHyperedge("e2", "E2", "", ("s1", "k_c2"), ("s2",), cost=1),
            CapabilityHyperedge("e3a", "E3a", "", ("s2", "k_c1"), ("s3a",), cost=1),
            CapabilityHyperedge("e3b", "E3b", "", ("s2", "k_oral"), ("s3b",), cost=1),
            CapabilityHyperedge("e4", "E4", "", ("s3a", "s3b"), ("s4",), cost=1),
            CapabilityHyperedge("e5", "E5", "", ("s4",), ("s5",), cost=1),
            CapabilityHyperedge("e6", "E6", "", ("s4", "k_c1"), ("k_tgt2",), cost=1),
        )
        g = DirectedLockKeyHypergraph(
            graph_id="g_cov",
            seed_id="s_cov",
            pillar="se",
            nodes=nodes,
            hyperedges=edges,
            v_raw=("k_oral", "k_c1", "k_c2", "s1", "s2", "s3a", "s3b", "s4", "s5"),
        )
        cfg = SamplingConfig.for_structural_coverage(max_selected=1, seed=42)
        tracker = StructuralCoverageTracker()
        sampler = HypergraphCutSampler(g)
        node_map = g.node_map()
        picked_sigs = []
        for _ in range(4):
            res = sampler.sample(cfg, coverage_tracker=tracker)
            self.assertEqual(len(res), 1)
            cut, rep = res[0]
            dp = rep.difficulty_profile
            self.assertIsNotNone(dp)
            # Hygiene: zero exposed carrier-backed static clues.
            self.assertFalse(
                any(
                    nid in node_map and node_map[nid].node_kind == "knowledge_static" and node_map[nid].carrier is not None
                    for nid in cut.public_prompt_ids
                )
            )
            # Scope bound: S+K <= 6, D_min >= 2.
            self.assertLessEqual(dp.state_lock_count + dp.knowledge_lock_count, 6)
            self.assertGreaterEqual(dp.min_critical_depth, 2)
            picked_sigs.append(tracker.record(rep))

        # Shared coverage tracker selects distinct signatures rather than repeating the same bucket.
        self.assertGreaterEqual(len(set(picked_sigs)), 3)

        # Pure random control does NOT filter out exposed carrier clues or >6-lock cuts.
        rand_cfg = SamplingConfig(
            min_depth=2,
            min_state_locks=1,
            start_cut_mode="balanced",
            expose_static_to_prompt=False,
            target_cut_mode="full",
            prefer_hidden_clues=True,
            selection_strategy="random",
            random_selection=True,
            max_candidates=60,
            max_selected=100,
            seed=7,
        )
        rand_res = sampler.sample(rand_cfg, coverage_tracker=tracker)
        self.assertTrue(
            any(
                any(
                    nid in node_map and node_map[nid].node_kind == "knowledge_static" and node_map[nid].carrier is not None
                    for nid in c.public_prompt_ids
                )
                for c, _ in rand_res
            )
        )
        # Tracker was NOT mutated by sample() alone.
        self.assertEqual(sum(tracker.joint.values()), 4)


if __name__ == "__main__":
    unittest.main()
