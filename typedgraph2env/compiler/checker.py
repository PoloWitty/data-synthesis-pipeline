"""Deterministic pure-stdlib two-stage static self-checkers for Directed Lock-Key Hypergraphs.

Stage 1: ``validate_graph(graph)`` checks ONLY G1 and G2 (allows wild distractor branches,
multi-output byproducts, symmetric mutual-corroboration cycles, and OR branches).
Stage 2: ``validate_blueprint(graph, cut)`` checks B1-B4 over the FULL hypergraph H:
  - B1: Auto-derived V0^avail & V0^expose from RedactedCarriers, ExcludedStates, PublicPrompt,
        forward sigma_pre rollout; sigma_task topological solvability; ReqArtifacts closure.
  - B2: Full-hypergraph shortest hyperpath search from V0^expose (dist(g)>=1, max dist>=D_min).
  - B3: Core state-lock node-masking forward Reach closure (masks node S_k, NOT whole edge).
  - B4: Target anti-degeneracy (no static, no bool/status_code, enum cardinality >= 16,
        magnitude-matched numeric tolerance) & explicit ContractManifest alignment without leaks.
"""

from __future__ import annotations

import json
import math
import posixpath
import re
from pathlib import Path
from typing import Any

from .schema import (
    ARTIFACT_KINDS,
    CARRIER_SPAN_KINDS,
    LOW_ENTROPY_VALUE_TYPES,
    MIN_ENUM_CARDINALITY,
    NODE_KINDS,
    TEST_CHECK_TYPES,
    VALUE_TYPES,
    VERIFIER_KINDS,
    BlueprintCut,
    CapabilityHyperedge,
    Diagnostic,
    DifficultyProfile,
    DirectedLockKeyHypergraph,
    EntityNode,
    ValidationReport,
)

_DESTRUCTIVE_CMD_RE = re.compile(
    r"(?:"
    r"rm\s+-[a-zA-Z]*r[a-zA-Z]*f?\s+/(?:\s|$|\*)"
    r"|rm\s+-[a-zA-Z]*r[a-zA-Z]*f?\s+/(?:usr|lib|lib64|bin|sbin|etc)(?:\s|$|/)"
    r"|mkfs(?:\.[a-z0-9]+)?\s"
    r"|dd\s+.*of=/dev/"
    r"|dpkg\s+--force-remove-essential"
    r")",
    re.IGNORECASE,
)

MAX_UNCARRIED_STATIC_DESC_CHARS = 2400
MAX_PUBLIC_PROMPT_TOTAL_CHARS = 7500

_FORBIDDEN_SEED_EXACT_NAMES = frozenset({
    "markdown.md",
    "content_list.json",
    "asset_manifest.json",
    "bundle_graph.json",
    "bundle_manifest.json",
})
_FORBIDDEN_SEED_DIR_NAMES = frozenset({
    "coupled_papers",
    "coupled_members",
    "seed_docs",
    "seed_bundle",
    "qa_docs",
    "se_posts",
})
_FORBIDDEN_PIPELINE_META_NAME_RE = re.compile(
    r"^(?:focal|coupled|main|paper|seed)[_-](?:metadata|content_list|asset_manifest|bundle_graph|bundle_manifest)\.json$",
    re.IGNORECASE,
)
_PAPER_MANUSCRIPT_NAME_RE = re.compile(
    r"^(?:markdown|paper|manuscript|article|full_?text|focal_paper|coupled_paper|"
    r"main_paper|paper_main|paper_text|paper_markdown|markdown_paper|redacted_paper|paper_redacted|"
    r"paper_coupled(?:_[a-z0-9_-]+)?|"
    r"[a-z0-9_-]+_(?:paper|markdown|manuscript|article|full_?text)|"
    r"(?:focal|coupled|main)_(?:paper|markdown|manuscript|article|full_?text)(?:_[a-z0-9_-]+)?)"
    r"\.(?:md|txt|rst|tex|html?|pdf)$",
    re.IGNORECASE,
)
_SE_RAW_SEED_NAME_RE = re.compile(
    r"^(?:"
    r"related_?\d+(?:[._-][a-z0-9._-]+)?|"
    r"coupled_(?:post|\d+)(?:[._-][a-z0-9._-]+)?|"
    r"(?:[a-z0-9_-]*[_-])?(?:askubuntu|serverfault|stackoverflow|superuser|stackexchange)(?:[._-][a-z0-9._-]+)?|"
    r"unix[_-]\d+(?:[._-][a-z0-9._-]+)?|"
    r".*accepted_answer.*|"
    r".*related_answer.*|"
    r"(?:main|focal|related_?\d*|coupled_?\d*)[_-](?:question|answers?|post|thread|qa)(?:[._-][a-z0-9._-]+)?|"
    r"(?:question|answers?|post|thread)[_-](?:main|focal|related_?\d*|coupled_?\d*)(?:[._-][a-z0-9._-]+)?|"
    r"\d{3,}[_-]answers?|"
    r"answers?[_-]\d{3,}"
    r")\.(?:json|txt|md|rst|html?)$",
    re.IGNORECASE,
)


def _norm_path(p: str) -> str:
    return p.strip().rstrip("/")


def _check_forbidden_container_path(raw_path: str, pillar: str) -> str | None:
    """Return a rejection reason if `raw_path` points at a seed-only file forbidden in container workspace."""
    norm = str(raw_path or "").strip().replace("\\", "/")
    if not norm:
        return None
    while norm.startswith("./"):
        norm = norm[2:]
    norm = posixpath.normpath(norm.lstrip("/"))
    if not norm or norm == ".":
        return None
    parts = [p.lower() for p in norm.split("/") if p]
    if not parts:
        return None
    basename = parts[-1]
    parent_parts = set(parts[:-1])

    if basename in _FORBIDDEN_SEED_EXACT_NAMES or _FORBIDDEN_PIPELINE_META_NAME_RE.fullmatch(basename):
        return f"seed-only paper/pipeline artifact '{basename}'"

    bad_dirs = sorted(parent_parts & _FORBIDDEN_SEED_DIR_NAMES)
    if bad_dirs:
        return f"seed-only directory '{bad_dirs[0]}/'"

    if pillar == "paper":
        if _PAPER_MANUSCRIPT_NAME_RE.fullmatch(basename):
            return f"paper manuscript copy '{basename}'"
        if basename == "metadata.json":
            if "code" not in parent_parts and "data" not in parent_parts:
                return "pipeline seed metadata.json"
    elif pillar == "se":
        if basename == "main.json":
            return "raw StackExchange main.json seed dump"
        if _SE_RAW_SEED_NAME_RE.fullmatch(basename):
            return f"raw or transcribed StackExchange Q&A seed dump '{basename}'"

    return None


def _forbidden_container_guidance(pillar: str) -> str:
    if pillar == "paper":
        return (
            "Keep markdown.md/content_list.json/metadata.json/asset_manifest.json/bundle_graph.json "
            "strictly in provenance[] only; model paper methods, formulas, hyperparameters, and protocols "
            "concisely as knowledge_static nodes with carrier: null (routed to PublicPrompt -> instruction.md), "
            "and restrict carrier.path/readonly_inputs to authentic workspace files under /app/data/ or /app/code/ "
            "(for coupled papers, use /app/data/<slug>/ or /app/code/<slug>/ rather than coupled_papers/)."
        )
    return (
        "Never ship raw Q&A seed JSONs or transcribed Q&A posts/answers/tickets into container paths; "
        "model troubleshooting solutions as cost=1 capability hyperedges, use concise carrier: null nodes "
        "for oral premises, and restrict carrier.path to authentic system/project files (/etc/..., /app/...)."
    )


def forward_reach(
    graph: DirectedLockKeyHypergraph,
    start_ids: set[str],
    *,
    masked_nodes: set[str] | frozenset[str] = frozenset(),
) -> set[str]:
    """Unified hypergraph forward reachability Reach(V_0, v) with optional node-level masking.

    Masks ONLY the output node(s) in ``masked_nodes`` (adds ``H(e) \\ masked_nodes``),
    never deleting the whole multi-output hyperedge.
    """
    reached = set(start_ids) - set(masked_nodes)
    edges = graph.hyperedges
    changed = True
    while changed:
        changed = False
        for e in edges:
            if not e.tail or not e.head:
                continue
            if all(u in reached for u in e.tail):
                for w in e.head:
                    if w in masked_nodes or w in reached:
                        continue
                    reached.add(w)
                    changed = True
    return reached


def shortest_hyperpath_distances(
    graph: DirectedLockKeyHypergraph,
    start_ids: set[str],
) -> dict[str, int]:
    """Compute minimum serial effective capability depth dist(v) over FULL hypergraph H.

    For each hyperedge e whose tail T(e) is completely reached:
        cand = cost(e) + max(dist[u] for u in T(e))
    """
    dist: dict[str, int] = {nid: 0 for nid in start_ids}
    edges = graph.hyperedges
    changed = True
    # Finite V with non-negative costs guarantees convergence.
    max_iters = max(1, len(graph.nodes) * 2 + 2)
    iters = 0
    while changed and iters < max_iters:
        changed = False
        iters += 1
        for e in edges:
            if not e.tail or not e.head:
                continue
            if not all(u in dist for u in e.tail):
                continue
            tail_max = max(dist[u] for u in e.tail)
            cand = int(e.cost) + tail_max
            for w in e.head:
                prev = dist.get(w)
                if prev is None or cand < prev:
                    dist[w] = cand
                    changed = True
    return dist


def _check_contract_leaks_value(contract_dict: dict[str, Any], node: EntityNode) -> str | None:
    """Detect if a ContractManifest entry accidentally embeds expected_value / value_literals."""
    blob = json.dumps(
        {
            "description": contract_dict.get("description", ""),
            "required_fields": contract_dict.get("required_fields", []),
            "path_or_endpoint": contract_dict.get("path_or_endpoint", ""),
        },
        ensure_ascii=False,
    )
    for lit in node.value_literals:
        s = str(lit).strip()
        if len(s) >= 5 and s in blob:
            return s
    return None


def _compute_3d_difficulty_profile(
    graph: DirectedLockKeyHypergraph,
    cut: BlueprintCut,
    dist: dict[str, int],
    v0_avail: set[str],
) -> DifficultyProfile:
    """Compute 3D difficulty profile matching Proposal Sec. 2 Step 2."""
    node_map = graph.node_map()
    edge_map = graph.edge_map()
    target_set = set(cut.target_ids)
    min_critical_depth = max((dist.get(g, 0) for g in cut.target_ids), default=0)

    task_edges: list[CapabilityHyperedge] = [
        edge_map[eid]
        for eid in cut.sigma_task
        if eid in edge_map and edge_map[eid].cost == 1
    ]

    # Build downstream reachability among effective task edges to verify reconvergence.
    downstream_consumers: dict[str, list[CapabilityHyperedge]] = {}
    for e in task_edges:
        for u in e.tail:
            downstream_consumers.setdefault(u, []).append(e)

    def _edge_reaches_targets(start_edge: CapabilityHyperedge) -> set[str]:
        seen_edges: set[str] = {start_edge.id}
        reached_nodes: set[str] = set(start_edge.head)
        frontier = list(start_edge.head)
        while frontier:
            u = frontier.pop()
            for ne in downstream_consumers.get(u, ()):
                if ne.id in seen_edges:
                    continue
                seen_edges.add(ne.id)
                for w in ne.head:
                    if w not in reached_nodes:
                        reached_nodes.add(w)
                        frontier.append(w)
        return reached_nodes & target_set

    # Tightened Diamond Hyper-DAG check:
    # Requires an intermediate state or knowledge_derived node (NOT pure knowledge_static!)
    # entering the tail of >= 2 distinct cost=1 task edges whose paths BOTH reach targets.
    has_diamond = False
    for n in graph.nodes:
        if n.node_kind == "knowledge_static":
            continue
        consumers = downstream_consumers.get(n.id, [])
        if len({e.id for e in consumers}) < 2:
            continue
        # Ensure this intermediate node is produced by a task edge or unlocked after v0.
        if n.id in v0_avail:
            continue
        reaching = [e for e in consumers if _edge_reaches_targets(e)]
        if len({e.id for e in reaching}) >= 2:
            has_diamond = True
            break

    # Coupled multi-target Hyper-DAG check (Tier 4):
    # (a) >= 2 targets sharing at least one upstream cost=1 edge or intermediate node, OR
    # (b) sigma_task connects >= 2 distinct source_record_id values via a shared non-static node.
    def _ancestors_of_target(tid: str) -> set[str]:
        anc: set[str] = set()
        stack = [tid]
        seen: set[str] = {tid}
        by_head: dict[str, list[CapabilityHyperedge]] = {}
        for e in task_edges:
            for h in e.head:
                by_head.setdefault(h, []).append(e)
        while stack:
            cur = stack.pop()
            for pe in by_head.get(cur, ()):
                anc.add(pe.id)
                for u in pe.tail:
                    if u not in seen and u not in v0_avail:
                        seen.add(u)
                        if node_map[u].node_kind != "knowledge_static":
                            anc.add(f"node:{u}")
                        stack.append(u)
        return anc

    has_in_hypertree = any(len(e.tail) >= 2 for e in task_edges)

    has_coupled = False
    if len(cut.target_ids) >= 2:
        anc_sets = [_ancestors_of_target(t) for t in cut.target_ids]
        for i in range(len(anc_sets)):
            for j in range(i + 1, len(anc_sets)):
                if anc_sets[i] & anc_sets[j]:
                    has_coupled = True
                    break
            if has_coupled:
                break
    if not has_coupled and (has_in_hypertree or has_diamond):
        active_records = {
            node_map[nid].source_record_id
            for e in task_edges
            for nid in (tuple(e.tail) + tuple(e.head))
            if nid in node_map and node_map[nid].source_record_id
        }
        if len(active_records) >= 2:
            # Verify there is at least one shared non-static bridge node across distinct records.
            for n in graph.nodes:
                if n.node_kind == "knowledge_static":
                    continue
                touching_recs: set[str] = set()
                if n.source_record_id:
                    touching_recs.add(n.source_record_id)
                for e in task_edges:
                    if n.id in e.tail or n.id in e.head:
                        for x in tuple(e.tail) + tuple(e.head):
                            if x in node_map and node_map[x].source_record_id:
                                touching_recs.add(node_map[x].source_record_id)
                if len(touching_recs) >= 2:
                    has_coupled = True
                    break

    if has_coupled:
        topo_tier = 4
        topo_label = "coupled_multi_target_hyper_dag"
    elif has_diamond:
        topo_tier = 3
        topo_label = "diamond_hyper_dag"
    elif has_in_hypertree:
        topo_tier = 2
        topo_label = "in_hypertree"
    else:
        topo_tier = 1
        topo_label = "chain"

    redacted_ids = {r.node_id for r in cut.redacted_carriers}
    public_set = set(cut.public_prompt_ids)
    available_static = [
        n for n in graph.nodes
        if n.node_kind == "knowledge_static" and n.id not in redacted_ids
    ]
    public_static = [n.id for n in available_static if n.id in public_set]
    public_static_ratio = (len(public_static) / len(available_static)) if available_static else 0.0
    clue_opacity = (
        (len(available_static) - len(public_static)) / len(available_static)
        if available_static
        else 0.0
    )

    # Target truncation ratio: max depth of chosen targets vs max reachable depth from V0^expose in full H.
    # Recorded as cut provenance only (NOT included in composite_difficulty to avoid double-counting D_min).
    max_graph_depth = max((d for d in dist.values()), default=0)
    target_truncation_ratio = (
        (min_critical_depth / max_graph_depth) if max_graph_depth > 0 else 1.0
    )
    target_truncation_ratio = min(1.0, max(0.0, target_truncation_ratio))

    state_lock_count = len(cut.required_state_locks)
    knowledge_lock_count = sum(
        1
        for e in task_edges
        if any(node_map[h].node_kind == "knowledge_derived" for h in e.head if h in node_map)
    )

    # Orthogonal 3D intrinsic difficulty: total effective locks (S + K) + serial depth + topology tier.
    # clue_opacity, public_static_ratio, sigma_pre_len, and target_truncation_ratio are kept strictly
    # as cut-knob provenance (clue hiding is enforced as a fixed sampler policy, not scored here).
    total_locks = state_lock_count + knowledge_lock_count
    lock_norm = (1.0 - math.exp(-total_locks / 5.0)) if total_locks > 0 else 0.0
    depth_norm = (1.0 - math.exp(-min_critical_depth / 4.0)) if min_critical_depth > 0 else 0.0
    topo_norm = (topo_tier - 1) / 3.0
    composite = 0.60 * lock_norm + 0.25 * depth_norm + 0.15 * topo_norm

    return DifficultyProfile(
        min_critical_depth=min_critical_depth,
        topology_tier=topo_tier,
        topology_label=topo_label,
        sigma_pre_len=len(cut.sigma_pre),
        public_static_ratio=public_static_ratio,
        target_truncation_ratio=target_truncation_ratio,
        state_lock_count=state_lock_count,
        knowledge_lock_count=knowledge_lock_count,
        composite_difficulty=min(1.0, max(0.0, composite)),
        clue_opacity=clue_opacity,
    )


def validate_graph(
    graph: DirectedLockKeyHypergraph,
    *,
    seed_dir: Path | None = None,
) -> ValidationReport:
    """Stage 1 pre-handoff structural self-check (G1 & G2 only).

    Deliberately does NOT forbid dangling distractor branches, cross-edge cycles,
    multi-output byproducts, or equivalent OR solution paths.
    """
    diags: list[Diagnostic] = []

    if graph.pillar not in {"se", "paper"}:
        diags.append(Diagnostic(
            code="G1_INVALID_PILLAR",
            check_name="G1",
            severity="error",
            message=f"Invalid pillar {graph.pillar!r}; expected 'se' or 'paper'.",
        ))

    if not graph.nodes:
        diags.append(Diagnostic(
            code="G1_EMPTY_NODES",
            check_name="G1",
            severity="error",
            message="Hypergraph must define at least one node.",
        ))

    if not graph.hyperedges:
        diags.append(Diagnostic(
            code="G1_EMPTY_HYPEREDGES",
            check_name="G1",
            severity="error",
            message="Hypergraph must define at least one capability hyperedge.",
        ))

    seen_ids: set[str] = set()
    node_map: dict[str, EntityNode] = {}
    v_raw_set = set(graph.v_raw)

    for node in graph.nodes:
        if not node.id or not node.id.strip():
            diags.append(Diagnostic(
                code="G1_EMPTY_NODE_ID",
                check_name="G1",
                severity="error",
                message="Node id must be non-empty.",
            ))
            continue
        if node.id in seen_ids:
            diags.append(Diagnostic(
                code="G1_DUPLICATE_ID",
                check_name="G1",
                severity="error",
                message=f"Duplicate node id '{node.id}'.",
                node_ids=(node.id,),
            ))
            continue
        seen_ids.add(node.id)
        node_map[node.id] = node

        if node.node_kind not in NODE_KINDS:
            diags.append(Diagnostic(
                code="G1_INVALID_NODE_KIND",
                check_name="G1",
                severity="error",
                message=f"Node '{node.id}' has invalid node_kind {node.node_kind!r}.",
                node_ids=(node.id,),
            ))
            continue

        if node.node_kind == "knowledge_static":
            if node.id not in v_raw_set:
                diags.append(Diagnostic(
                    code="G1_STATIC_NOT_IN_VRAW",
                    check_name="G1",
                    severity="error",
                    message=f"knowledge_static node '{node.id}' must belong to v_raw.",
                    node_ids=(node.id,),
                ))
            if node.carrier is None:
                if len(node.description or "") > MAX_UNCARRIED_STATIC_DESC_CHARS:
                    diags.append(Diagnostic(
                        code="G1_OVERSIZED_PUBLIC_PREMISE",
                        check_name="G1",
                        severity="error",
                        message=(
                            f"knowledge_static node '{node.id}' with carrier: null has description length "
                            f"{len(node.description)} > {MAX_UNCARRIED_STATIC_DESC_CHARS} chars (risks RL "
                            "max_prompt_length=4096 truncation). Distill concise formulas/parameters/rules "
                            "and bind file-inspectable schemas/configs to authentic data/ or code/ carriers."
                        ),
                        node_ids=(node.id,),
                    ))
            else:
                if not node.carrier.path or not node.carrier.path.strip():
                    diags.append(Diagnostic(
                        code="G1_INVALID_CARRIER",
                        check_name="G1",
                        severity="error",
                        message=f"Node '{node.id}' carrier.path must be non-empty.",
                        node_ids=(node.id,),
                    ))
                if node.carrier.span_kind not in CARRIER_SPAN_KINDS:
                    diags.append(Diagnostic(
                        code="G1_INVALID_CARRIER",
                        check_name="G1",
                        severity="error",
                        message=f"Node '{node.id}' has invalid carrier.span_kind {node.carrier.span_kind!r}.",
                        node_ids=(node.id,),
                    ))
                if node.carrier.path and node.carrier.path.strip():
                    forbidden_reason = _check_forbidden_container_path(node.carrier.path, graph.pillar)
                    if forbidden_reason is not None:
                        diags.append(Diagnostic(
                            code="G1_FORBIDDEN_SEED_CARRIER",
                            check_name="G1",
                            severity="error",
                            message=(
                                f"knowledge_static node '{node.id}' carrier.path '{node.carrier.path}' "
                                f"references forbidden {forbidden_reason}. "
                                f"{_forbidden_container_guidance(graph.pillar)}"
                            ),
                            node_ids=(node.id,),
                        ))
        elif node.node_kind == "knowledge_derived":
            if node.id in v_raw_set:
                diags.append(Diagnostic(
                    code="G1_DERIVED_IN_VRAW",
                    check_name="G1",
                    severity="error",
                    message=f"knowledge_derived node '{node.id}' must NOT be in v_raw.",
                    node_ids=(node.id,),
                ))
            if node.value_type not in VALUE_TYPES:
                diags.append(Diagnostic(
                    code="G1_INVALID_VALUE_TYPE",
                    check_name="G1",
                    severity="error",
                    message=f"Node '{node.id}' has invalid value_type {node.value_type!r}.",
                    node_ids=(node.id,),
                ))
        elif node.node_kind == "state":
            tc = node.test_condition
            if tc is None or tc.check_type not in TEST_CHECK_TYPES or not tc.command_or_expr.strip():
                diags.append(Diagnostic(
                    code="G1_STATE_MISSING_TEST",
                    check_name="G1",
                    severity="error",
                    message=f"State node '{node.id}' must bind a valid test_condition (test(S)).",
                    node_ids=(node.id,),
                ))
            if node.excludable and not node.cleanup_paths:
                diags.append(Diagnostic(
                    code="G1_EXCLUDABLE_MISSING_CLEANUP",
                    check_name="G1",
                    severity="error",
                    message=f"Excludable state node '{node.id}' must declare non-empty cleanup_paths.",
                    node_ids=(node.id,),
                ))

        if node.verifier_spec is not None and node.verifier_spec.kind not in VERIFIER_KINDS:
            diags.append(Diagnostic(
                code="G1_INVALID_VERIFIER_KIND",
                check_name="G1",
                severity="error",
                message=f"Node '{node.id}' has invalid verifier_spec.kind {node.verifier_spec.kind!r}.",
                node_ids=(node.id,),
            ))

        if seed_dir is not None and node.provenance:
            base = Path(seed_dir).resolve()
            for anchor in node.provenance:
                rel = anchor.source_file.strip()
                if not rel:
                    continue
                target = (base / rel).resolve()
                try:
                    target.relative_to(base)
                except ValueError:
                    diags.append(Diagnostic(
                        code="G1_PROVENANCE_OUTSIDE_SEED",
                        check_name="G1",
                        severity="error",
                        message=f"Node '{node.id}' provenance '{rel}' escapes seed_dir.",
                        node_ids=(node.id,),
                    ))
                    continue
                if not target.exists():
                    diags.append(Diagnostic(
                        code="G1_PROVENANCE_MISSING",
                        check_name="G1",
                        severity="error",
                        message=f"Node '{node.id}' provenance file '{rel}' does not exist under seed_dir.",
                        node_ids=(node.id,),
                    ))

    # G1: v_raw subset of V
    for rid in graph.v_raw:
        if rid not in node_map:
            diags.append(Diagnostic(
                code="G1_VRAW_UNKNOWN_NODE",
                check_name="G1",
                severity="error",
                message=f"v_raw references unknown node '{rid}'.",
                node_ids=(rid,),
            ))

    # G1: readonly_inputs must not expose seed-only paper manuscripts or raw seed dumps.
    for ri in graph.readonly_inputs:
        forbidden_reason = _check_forbidden_container_path(ri.container_path, graph.pillar)
        if forbidden_reason is not None:
            diags.append(Diagnostic(
                code="G1_FORBIDDEN_READONLY_INPUT",
                check_name="G1",
                severity="error",
                message=(
                    f"readonly_inputs entry '{ri.container_path}' references forbidden "
                    f"{forbidden_reason}. {_forbidden_container_guidance(graph.pillar)}"
                ),
            ))

    # Hyperedge checks: G1 + G2
    for edge in graph.hyperedges:
        if not edge.id or not edge.id.strip():
            diags.append(Diagnostic(
                code="G1_EMPTY_EDGE_ID",
                check_name="G1",
                severity="error",
                message="Hyperedge id must be non-empty.",
            ))
            continue
        if edge.id in seen_ids:
            diags.append(Diagnostic(
                code="G1_DUPLICATE_ID",
                check_name="G1",
                severity="error",
                message=f"Duplicate id '{edge.id}' across nodes/hyperedges.",
                edge_ids=(edge.id,),
            ))
            continue
        seen_ids.add(edge.id)

        if edge.cost not in (0, 1):
            diags.append(Diagnostic(
                code="G1_INVALID_EDGE_COST",
                check_name="G1",
                severity="error",
                message=f"Hyperedge '{edge.id}' cost must be 0 or 1, got {edge.cost!r}.",
                edge_ids=(edge.id,),
            ))

        if not edge.tail or not edge.head:
            diags.append(Diagnostic(
                code="G1_EMPTY_TAIL_OR_HEAD",
                check_name="G1",
                severity="error",
                message=f"Hyperedge '{edge.id}' must have non-empty tail and head sets.",
                edge_ids=(edge.id,),
            ))

        unknown_refs = [nid for nid in (tuple(edge.tail) + tuple(edge.head)) if nid not in node_map]
        if unknown_refs:
            diags.append(Diagnostic(
                code="G1_DANGLING_EDGE_REF",
                check_name="G1",
                severity="error",
                message=f"Hyperedge '{edge.id}' references unknown node(s): {', '.join(sorted(set(unknown_refs)))}.",
                node_ids=tuple(sorted(set(unknown_refs))),
                edge_ids=(edge.id,),
            ))

        overlap = sorted(set(edge.tail) & set(edge.head))
        if overlap:
            diags.append(Diagnostic(
                code="G1_SELF_LOOP",
                check_name="G1",
                severity="error",
                message=f"Hyperedge '{edge.id}' has single-edge self-loop on node(s): {', '.join(overlap)}.",
                node_ids=tuple(overlap),
                edge_ids=(edge.id,),
            ))

        for art in edge.req_artifacts:
            if not art.artifact_id or art.kind not in ARTIFACT_KINDS:
                diags.append(Diagnostic(
                    code="G1_INVALID_ARTIFACT",
                    check_name="G1",
                    severity="error",
                    message=f"Hyperedge '{edge.id}' has invalid req_artifact '{art.artifact_id}' (kind={art.kind!r}).",
                    edge_ids=(edge.id,),
                ))

        for cmd in edge.reference_commands:
            if _DESTRUCTIVE_CMD_RE.search(cmd):
                diags.append(Diagnostic(
                    code="G1_DESTRUCTIVE_COMMAND",
                    check_name="G1",
                    severity="warning",
                    message=f"Hyperedge '{edge.id}' reference command looks destructive: {cmd[:120]}",
                    edge_ids=(edge.id,),
                ))

        # G2: zero-cost direct-read edges cannot produce any state node.
        if edge.cost == 0:
            state_heads = [h for h in edge.head if h in node_map and node_map[h].node_kind == "state"]
            if state_heads:
                diags.append(Diagnostic(
                    code="G2_ZERO_COST_PRODUCES_STATE",
                    check_name="G2",
                    severity="error",
                    message=f"Zero-cost hyperedge '{edge.id}' cannot produce state node(s): {', '.join(state_heads)}.",
                    node_ids=tuple(state_heads),
                    edge_ids=(edge.id,),
                ))

    errors = [d for d in diags if d.severity == "error"]
    summary = {
        "num_nodes": len(graph.nodes),
        "num_knowledge_static": sum(1 for n in graph.nodes if n.node_kind == "knowledge_static"),
        "num_knowledge_derived": sum(1 for n in graph.nodes if n.node_kind == "knowledge_derived"),
        "num_state": sum(1 for n in graph.nodes if n.node_kind == "state"),
        "num_v_raw": len(graph.v_raw),
        "num_hyperedges": len(graph.hyperedges),
        "num_zero_cost_edges": sum(1 for e in graph.hyperedges if e.cost == 0),
    }
    return ValidationReport(
        ok=len(errors) == 0,
        diagnostics=tuple(diags),
        summary=summary,
    )


def validate_blueprint(
    graph: DirectedLockKeyHypergraph,
    cut: BlueprintCut,
) -> ValidationReport:
    """Stage 2 pre-build deterministic static self-check (B1-B4) over FULL hypergraph H."""
    g_report = validate_graph(graph)
    if not g_report.ok:
        return g_report

    diags: list[Diagnostic] = []
    node_map = graph.node_map()
    edge_map = graph.edge_map()
    v_raw_set = set(graph.v_raw)

    # ---------------- B1: Auto-derived V0^avail / V0^expose + sigma_pre + sigma_task + ReqArtifacts ----------------
    redacted_node_ids: set[str] = set()
    for rc in cut.redacted_carriers:
        n = node_map.get(rc.node_id)
        if n is None:
            diags.append(Diagnostic(
                code="B1_UNKNOWN_REDACTION_NODE",
                check_name="B1",
                severity="error",
                message=f"RedactedCarriers references unknown node '{rc.node_id}'.",
                node_ids=(rc.node_id,),
            ))
            continue
        if n.node_kind != "knowledge_static" or not n.redactable or n.carrier is None:
            diags.append(Diagnostic(
                code="B1_INVALID_REDACTION",
                check_name="B1",
                severity="error",
                message=f"RedactedCarriers entry '{rc.node_id}' must reference a redactable knowledge_static node with a carrier.",
                node_ids=(rc.node_id,),
            ))
            continue
        redacted_node_ids.add(rc.node_id)

    excluded_set: set[str] = set()
    for eid in cut.excluded_states:
        n = node_map.get(eid)
        if n is None:
            diags.append(Diagnostic(
                code="B1_UNKNOWN_EXCLUDED_STATE",
                check_name="B1",
                severity="error",
                message=f"ExcludedStates references unknown node '{eid}'.",
                node_ids=(eid,),
            ))
            continue
        if n.node_kind != "state" or not n.excludable or eid not in v_raw_set:
            diags.append(Diagnostic(
                code="B1_INVALID_EXCLUDED_STATE",
                check_name="B1",
                severity="error",
                message=f"ExcludedStates entry '{eid}' must be an excludable state node present in v_raw.",
                node_ids=(eid,),
            ))
            continue
        excluded_set.add(eid)

    public_set: set[str] = set()
    for pid in cut.public_prompt_ids:
        if pid not in node_map:
            diags.append(Diagnostic(
                code="B1_UNKNOWN_PUBLIC_PROMPT_NODE",
                check_name="B1",
                severity="error",
                message=f"PublicPrompt references unknown node '{pid}'.",
                node_ids=(pid,),
            ))
        else:
            public_set.add(pid)

    # Derive K_file and S_init deterministically from full graph minus redactions/exclusions.
    k_file = {
        n.id
        for n in graph.nodes
        if n.node_kind == "knowledge_static"
        and n.carrier is not None
        and n.id not in redacted_node_ids
    }
    s_init = {
        nid
        for nid in v_raw_set
        if nid in node_map and node_map[nid].node_kind == "state" and nid not in excluded_set
    }

    # Forward rollout of sigma_pre from K_file U (PublicPrompt ∩ V_raw) U S_init.
    pre_cur = k_file | (public_set & v_raw_set) | s_init
    for he_id in cut.sigma_pre:
        e = edge_map.get(he_id)
        if e is None:
            diags.append(Diagnostic(
                code="B1_UNKNOWN_SIGMA_PRE_EDGE",
                check_name="B1",
                severity="error",
                message=f"sigma_pre references unknown hyperedge '{he_id}'.",
                edge_ids=(he_id,),
            ))
            continue
        missing_tail = sorted(u for u in e.tail if u not in pre_cur)
        if missing_tail:
            diags.append(Diagnostic(
                code="B1_SIGMA_PRE_UNSATISFIED",
                check_name="B1",
                severity="error",
                message=f"sigma_pre hyperedge '{he_id}' tail not satisfied: {', '.join(missing_tail)}.",
                node_ids=tuple(missing_tail),
                edge_ids=(he_id,),
            ))
            continue
        pre_cur |= set(e.head)

    k_pre = {v for v in pre_cur if v in node_map and node_map[v].node_kind != "state"}
    s_pre = {v for v in pre_cur if v in node_map and node_map[v].node_kind == "state"}

    unreachable_pub = sorted(public_set - k_pre)
    if unreachable_pub:
        diags.append(Diagnostic(
            code="B1_PUBLIC_PROMPT_UNREACHABLE",
            check_name="B1",
            severity="error",
            message=f"PublicPrompt node(s) not available in K_pre: {', '.join(unreachable_pub)}.",
            node_ids=tuple(unreachable_pub),
        ))

    v0_avail = k_file | public_set | s_pre
    v0_expose = k_pre | s_pre

    if not cut.target_ids:
        diags.append(Diagnostic(
            code="B1_EMPTY_TARGETS",
            check_name="B1",
            severity="error",
            message="BlueprintCut must specify at least one target node in target_ids.",
        ))

    unknown_targets = [tid for tid in cut.target_ids if tid not in node_map]
    if unknown_targets:
        diags.append(Diagnostic(
            code="B1_UNKNOWN_TARGET",
            check_name="B1",
            severity="error",
            message=f"target_ids references unknown node(s): {', '.join(unknown_targets)}.",
            node_ids=tuple(unknown_targets),
        ))

    # Forward rollout of sigma_task starting from V0^avail.
    task_cur = set(v0_avail)
    for he_id in cut.sigma_task:
        e = edge_map.get(he_id)
        if e is None:
            diags.append(Diagnostic(
                code="B1_UNKNOWN_SIGMA_TASK_EDGE",
                check_name="B1",
                severity="error",
                message=f"sigma_task references unknown hyperedge '{he_id}'.",
                edge_ids=(he_id,),
            ))
            continue
        missing_tail = sorted(u for u in e.tail if u not in task_cur)
        if missing_tail:
            diags.append(Diagnostic(
                code="B1_SIGMA_TASK_UNSATISFIED",
                check_name="B1",
                severity="error",
                message=f"sigma_task hyperedge '{he_id}' tail not satisfied from V0^avail: {', '.join(missing_tail)}.",
                node_ids=tuple(missing_tail),
                edge_ids=(he_id,),
            ))
            continue
        task_cur |= set(e.head)

    uncovered_targets = sorted(tid for tid in cut.target_ids if tid in node_map and tid not in task_cur)
    if uncovered_targets:
        diags.append(Diagnostic(
            code="B1_TARGETS_UNCOVERED",
            check_name="B1",
            severity="error",
            message=f"sigma_task fails to cover target(s): {', '.join(uncovered_targets)}.",
            node_ids=tuple(uncovered_targets),
        ))

    # Offline ReqArtifacts closure for sigma_pre and sigma_task.
    deployed = set(cut.deployed_artifacts)
    for he_id in tuple(cut.sigma_pre) + tuple(cut.sigma_task):
        e = edge_map.get(he_id)
        if e is None:
            continue
        for art in e.req_artifacts:
            if art.artifact_id not in deployed:
                diags.append(Diagnostic(
                    code="B1_MISSING_OFFLINE_ARTIFACT",
                    check_name="B1",
                    severity="error",
                    message=f"Hyperedge '{he_id}' requires offline artifact '{art.artifact_id}' not in deployed_artifacts.",
                    edge_ids=(he_id,),
                ))

    # ---------------- B2: Full-hypergraph shortest hyperpath from V0^expose ----------------
    dist = shortest_hyperpath_distances(graph, v0_expose)
    valid_targets = [tid for tid in cut.target_ids if tid in node_map]
    for tid in valid_targets:
        d_val = dist.get(tid)
        if d_val is None:
            diags.append(Diagnostic(
                code="B2_TARGET_UNREACHABLE_FULL_GRAPH",
                check_name="B2",
                severity="error",
                message=f"Target '{tid}' is unreachable from V0^expose in full hypergraph.",
                node_ids=(tid,),
            ))
        elif d_val < 1:
            diags.append(Diagnostic(
                code="B2_TARGET_ZERO_STEP_SHORTCUT",
                check_name="B2",
                severity="error",
                message=(
                    f"Target '{tid}' has shortest-hyperpath distance 0 from V0^expose "
                    "(direct-read or pre-execution leak shortcut detected)."
                ),
                node_ids=(tid,),
            ))
    if valid_targets:
        max_min_depth = max((dist.get(tid, 0) for tid in valid_targets), default=0)
        if max_min_depth < max(1, cut.min_depth):
            diags.append(Diagnostic(
                code="B2_DEPTH_COLLAPSED",
                check_name="B2",
                severity="error",
                message=(
                    f"Full-hypergraph critical depth {max_min_depth} < required min_depth {cut.min_depth} "
                    "(shortcut or over-exposure collapses effective depth)."
                ),
                node_ids=tuple(valid_targets),
            ))

    # ---------------- B3: Core state-lock node-masking reachability ----------------
    if len(cut.required_state_locks) < cut.min_state_locks:
        diags.append(Diagnostic(
            code="B3_INSUFFICIENT_STATE_LOCKS",
            check_name="B3",
            severity="error",
            message=f"required_state_locks has {len(cut.required_state_locks)} < min_state_locks {cut.min_state_locks}.",
            node_ids=tuple(cut.required_state_locks),
        ))

    for sk in cut.required_state_locks:
        n = node_map.get(sk)
        if n is None:
            diags.append(Diagnostic(
                code="B3_UNKNOWN_STATE_LOCK",
                check_name="B3",
                severity="error",
                message=f"required_state_locks references unknown node '{sk}'.",
                node_ids=(sk,),
            ))
            continue
        if n.node_kind != "state":
            diags.append(Diagnostic(
                code="B3_NON_STATE_LOCK",
                check_name="B3",
                severity="error",
                message=f"required_state_locks entry '{sk}' must have node_kind=='state', got '{n.node_kind}'.",
                node_ids=(sk,),
            ))
            continue
        if sk in v0_expose:
            diags.append(Diagnostic(
                code="B3_STATE_LOCK_PREEXPOSED",
                check_name="B3",
                severity="error",
                message=f"Core state lock '{sk}' is already in V0^expose (must fail test(S) initially).",
                node_ids=(sk,),
            ))
            continue
        if valid_targets:
            reached_without_sk = forward_reach(graph, v0_expose, masked_nodes={sk})
            if all(tid in reached_without_sk for tid in valid_targets):
                diags.append(Diagnostic(
                    code="B3_STATE_LOCK_BYPASSABLE",
                    check_name="B3",
                    severity="error",
                    message=f"All targets remain reachable in full hypergraph when state lock node '{sk}' is masked.",
                    node_ids=(sk,) + tuple(valid_targets),
                ))

    # ---------------- B4: Target anti-degeneracy & ContractManifest explicitness ----------------
    cm_by_target = {c.target_id: c for c in cut.contract_manifest}
    vs_by_target = {v.target_id: v for v in cut.verifier_specs}

    for tid in valid_targets:
        node = node_map[tid]
        if node.node_kind == "knowledge_static":
            diags.append(Diagnostic(
                code="B4_STATIC_TARGET",
                check_name="B4",
                severity="error",
                message=f"Target '{tid}' cannot be a knowledge_static node.",
                node_ids=(tid,),
            ))
            continue

        if node.node_kind == "knowledge_derived":
            if node.value_type in LOW_ENTROPY_VALUE_TYPES:
                diags.append(Diagnostic(
                    code="B4_LOW_ENTROPY_TARGET",
                    check_name="B4",
                    severity="error",
                    message=f"Target '{tid}' has low-entropy value_type '{node.value_type}' (keep as intermediate key).",
                    node_ids=(tid,),
                ))
            elif node.value_type == "discrete_enum":
                if node.cardinality is None or node.cardinality < MIN_ENUM_CARDINALITY:
                    diags.append(Diagnostic(
                        code="B4_LOW_CARDINALITY_ENUM",
                        check_name="B4",
                        severity="error",
                        message=(
                            f"Target '{tid}' discrete_enum cardinality {node.cardinality!r} < "
                            f"{MIN_ENUM_CARDINALITY} (unsafe for rollout.n=16 GRPO)."
                        ),
                        node_ids=(tid,),
                    ))
            elif node.value_type == "numeric":
                tol = node.tolerance or (node.output_contract.tolerance if node.output_contract else None)
                if not tol or ("atol" not in tol and "rtol" not in tol):
                    diags.append(Diagnostic(
                        code="B4_MISSING_NUMERIC_TOLERANCE",
                        check_name="B4",
                        severity="error",
                        message=f"Numeric target '{tid}' must declare tolerance (atol/rtol).",
                        node_ids=(tid,),
                    ))
                else:
                    atol = float(tol.get("atol", 0.0) or 0.0)
                    exp_val = node.expected_value
                    if isinstance(exp_val, (int, float)) and not isinstance(exp_val, bool):
                        if abs(float(exp_val)) <= 1.0 and atol > 0.1:
                            diags.append(Diagnostic(
                                code="B4_LOOSE_NUMERIC_TOLERANCE",
                                check_name="B4",
                                severity="error",
                                message=f"Numeric target '{tid}' has overly loose atol={atol} for magnitude |{exp_val}| <= 1.0.",
                                node_ids=(tid,),
                            ))

        oc = node.output_contract
        vs = vs_by_target.get(tid) or node.verifier_spec
        if oc is None and vs is None:
            diags.append(Diagnostic(
                code="B4_MISSING_TARGET_CONTRACT",
                check_name="B4",
                severity="error",
                message=f"Target '{tid}' must declare an output_contract or verifier_spec.",
                node_ids=(tid,),
            ))

        ce = cm_by_target.get(tid)
        if ce is None:
            diags.append(Diagnostic(
                code="B4_CONTRACT_MANIFEST_MISSING",
                check_name="B4",
                severity="error",
                message=f"Target '{tid}' is missing from cut.contract_manifest.",
                node_ids=(tid,),
            ))
        else:
            if oc is not None:
                if _norm_path(ce.path_or_endpoint) != _norm_path(oc.path_or_endpoint):
                    diags.append(Diagnostic(
                        code="B4_CONTRACT_MANIFEST_MISMATCH",
                        check_name="B4",
                        severity="error",
                        message=(
                            f"Target '{tid}' contract_manifest path '{ce.path_or_endpoint}' != "
                            f"output_contract '{oc.path_or_endpoint}'."
                        ),
                        node_ids=(tid,),
                    ))
                if set(oc.required_fields) - set(ce.required_fields):
                    diags.append(Diagnostic(
                        code="B4_CONTRACT_MANIFEST_MISMATCH",
                        check_name="B4",
                        severity="error",
                        message=f"Target '{tid}' contract_manifest omits required_fields: {sorted(set(oc.required_fields) - set(ce.required_fields))}.",
                        node_ids=(tid,),
                    ))
                if oc.port is not None and ce.port != oc.port:
                    diags.append(Diagnostic(
                        code="B4_CONTRACT_MANIFEST_MISMATCH",
                        check_name="B4",
                        severity="error",
                        message=f"Target '{tid}' contract_manifest port {ce.port!r} != {oc.port!r}.",
                        node_ids=(tid,),
                    ))
            leaked_lit = _check_contract_leaks_value(ce.to_dict(), node)
            if leaked_lit is not None:
                diags.append(Diagnostic(
                    code="B4_CONTRACT_LEAKS_GROUND_TRUTH",
                    check_name="B4",
                    severity="error",
                    message=f"Target '{tid}' contract_manifest leaks ground-truth literal '{leaked_lit}'.",
                    node_ids=(tid,),
                ))

        if vs is not None and vs.kind not in VERIFIER_KINDS:
            diags.append(Diagnostic(
                code="B4_INVALID_VERIFIER_KIND",
                check_name="B4",
                severity="error",
                message=f"Target '{tid}' has invalid verifier_spec.kind {vs.kind!r}.",
                node_ids=(tid,),
            ))

    # Guard against PublicPrompt character bloat exceeding the 4096-token RL prompt window.
    public_prompt_chars = sum(
        len(node_map[pid].title or "") + len(node_map[pid].description or "")
        for pid in cut.public_prompt_ids
        if pid in node_map
    )
    if public_prompt_chars > MAX_PUBLIC_PROMPT_TOTAL_CHARS:
        diags.append(Diagnostic(
            code="B4_PUBLIC_PROMPT_OVER_BUDGET",
            check_name="B4",
            severity="error",
            message=(
                f"Active PublicPrompt totals {public_prompt_chars} chars > "
                f"{MAX_PUBLIC_PROMPT_TOTAL_CHARS} char budget (risks RL max_prompt_length=4096 truncation). "
                "Keep carrier-backed clues hidden in container files and condense carrier: null descriptions."
            ),
            node_ids=tuple(pid for pid in cut.public_prompt_ids if pid in node_map),
        ))

    errors = [d for d in diags if d.severity == "error"]
    dp = _compute_3d_difficulty_profile(graph, cut, dist, v0_avail) if valid_targets else None
    derived_sets = {
        "k_file": sorted(k_file),
        "s_init": sorted(s_init),
        "k_pre": sorted(k_pre),
        "s_pre": sorted(s_pre),
        "v0_avail": sorted(v0_avail),
        "v0_expose": sorted(v0_expose),
        "distances": {k: dist[k] for k in sorted(dist)},
    }
    return ValidationReport(
        ok=len(errors) == 0,
        diagnostics=tuple(diags),
        difficulty_profile=dp,
        derived_sets=derived_sets,
        summary={
            **g_report.summary,
            "num_targets": len(valid_targets),
            "num_sigma_pre": len(cut.sigma_pre),
            "num_sigma_task": len(cut.sigma_task),
            "num_required_state_locks": len(cut.required_state_locks),
            "min_critical_depth": dp.min_critical_depth if dp else 0,
        },
    )
