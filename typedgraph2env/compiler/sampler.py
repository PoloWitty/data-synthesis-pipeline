"""Pure-stdlib 3D Hypergraph Cut Sampler for typedgraph2env v2.

Features aligned with proposal_20261224T21.md:
- Transparent 3D difficulty knobs:
    1. Minimum serial critical-path depth floor D_min (verified by B2 shortest hyperpath)
    2. 4-tier Hyper-DAG topology preference (4 > 3 > 2 > 1; tier 4 coupled multi-target ranked FIRST)
    3. Start x Target double cut (forward-only sigma_pre + PublicPrompt visibility x stage truncation)
- Full-graph shortcut redaction & cache exclusion solver: redacts redactable knowledge_static
  carriers and excludes excludable v_raw cache states anywhere in FULL hypergraph H (even when
  the intermediate node is skipped by sigma_task!).
- Records ``SamplingStats`` (per-rule G1-G2 / B1-B4 interception counts) for Paper Table 2.
- Softly prefers multi-record bundle coupling without hard pruning.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .checker import forward_reach, shortest_hyperpath_distances, validate_blueprint, validate_graph
from .schema import (
    LOW_ENTROPY_VALUE_TYPES,
    MIN_ENUM_CARDINALITY,
    BlueprintCut,
    CapabilityHyperedge,
    ContractEntry,
    DirectedLockKeyHypergraph,
    EntityNode,
    RedactedCarrierEntry,
    ValidationReport,
    VerifierSpec,
)


DIFFICULTY_TIER_PRESETS: dict[str, dict[str, Any]] = {
    "easy": {
        "min_depth": 1,
        "target_depth_range": (1, 3),
        "min_state_locks": 1,
        "preferred_topology_tiers": (1, 2, 3, 4),
        "start_cut_mode": "prematerialized",
        "expose_static_to_prompt": False,
        "target_cut_mode": "truncated_stage",
        "target_composite_range": (0.15, 0.45),
        "prefer_hidden_clues": True,
        "natural_tier_in_band": False,
    },
    "medium": {
        "min_depth": 2,
        "target_depth_range": (2, 6),
        "min_state_locks": 1,
        "preferred_topology_tiers": (4, 3, 2, 1),
        "start_cut_mode": "balanced",
        "expose_static_to_prompt": False,
        "target_cut_mode": "full",
        "target_composite_range": (0.30, 0.80),
        "prefer_hidden_clues": True,
        "natural_tier_in_band": True,
    },
    "hard": {
        "min_depth": 3,
        "target_depth_range": (3, 10),
        "min_state_locks": 1,
        "preferred_topology_tiers": (4, 3, 2, 1),
        "start_cut_mode": "upstream",
        "expose_static_to_prompt": False,
        "target_cut_mode": "full",
        "target_composite_range": (0.72, 1.00),
        "prefer_hidden_clues": True,
        "natural_tier_in_band": False,
    },
}


@dataclass
class StructuralCoverageTracker:
    """Tracks corpus-level counts over exact discrete 3D structural signatures (S+K, D_min, T)."""

    joint: Counter[tuple[int, int, int]] = field(default_factory=Counter)
    by_tier: Counter[int] = field(default_factory=Counter)
    by_depth: Counter[int] = field(default_factory=Counter)
    by_locks: Counter[int] = field(default_factory=Counter)

    @staticmethod
    def signature(report: ValidationReport) -> tuple[int, int, int]:
        dp = report.difficulty_profile
        if dp is None:
            return (0, 0, 0)
        return (
            int(dp.state_lock_count) + int(dp.knowledge_lock_count),
            int(dp.min_critical_depth),
            int(dp.topology_tier),
        )

    def score(
        self,
        report: ValidationReport,
        cut: BlueprintCut,
        *,
        seed: int = 42,
    ) -> tuple[int, int, int, int, str]:
        sk, d, t = self.signature(report)
        return (
            self.joint[(sk, d, t)],
            self.by_tier[t],
            self.by_depth[d],
            self.by_locks[sk],
            _cut_hash(seed, cut.cut_id),
        )

    def record_signature(self, sig: tuple[int, int, int]) -> None:
        sk, d, t = int(sig[0]), int(sig[1]), int(sig[2])
        self.joint[(sk, d, t)] += 1
        self.by_tier[t] += 1
        self.by_depth[d] += 1
        self.by_locks[sk] += 1

    def record(self, report: ValidationReport) -> tuple[int, int, int]:
        sig = self.signature(report)
        self.record_signature(sig)
        return sig

    def to_dict(self) -> dict[str, Any]:
        return {
            "joint": {f"{sk},{d},{t}": int(cnt) for (sk, d, t), cnt in sorted(self.joint.items())},
            "by_tier": {str(k): int(v) for k, v in sorted(self.by_tier.items())},
            "by_depth": {str(k): int(v) for k, v in sorted(self.by_depth.items())},
            "by_locks": {str(k): int(v) for k, v in sorted(self.by_locks.items())},
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StructuralCoverageTracker:
        tracker = cls()
        for raw_key, val in (data.get("joint") or {}).items():
            parts = str(raw_key).split(",")
            if len(parts) == 3:
                tracker.joint[(int(parts[0]), int(parts[1]), int(parts[2]))] = int(val)
        for raw_key, val in (data.get("by_tier") or {}).items():
            tracker.by_tier[int(raw_key)] = int(val)
        for raw_key, val in (data.get("by_depth") or {}).items():
            tracker.by_depth[int(raw_key)] = int(val)
        for raw_key, val in (data.get("by_locks") or {}).items():
            tracker.by_locks[int(raw_key)] = int(val)
        return tracker

    def save_json(self, path: Path | str) -> None:
        out_path = Path(path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = out_path.with_name(f".{out_path.name}.{os.getpid()}.tmp")
        tmp_path.write_text(json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp_path, out_path)

    @classmethod
    def load_json(cls, path: Path | str) -> StructuralCoverageTracker:
        in_path = Path(path)
        if not in_path.is_file():
            return cls()
        return cls.from_dict(json.loads(in_path.read_text(encoding="utf-8")))


@dataclass(frozen=True)
class SamplingConfig:
    """Configuration for cut sampling over a DirectedLockKeyHypergraph."""

    min_depth: int = 2
    target_depth_range: tuple[int, int] = (2, 6)
    min_state_locks: int = 1
    preferred_topology_tiers: tuple[int, ...] = (4, 3, 2, 1)
    start_cut_mode: str = "balanced"  # upstream | balanced | prematerialized
    expose_static_to_prompt: bool = False
    target_cut_mode: str = "full"  # full | truncated_stage
    target_composite_range: tuple[float, float] = (0.30, 0.80)
    difficulty_tier: str | None = None
    prefer_hidden_clues: bool = True
    natural_tier_in_band: bool = True
    selection_strategy: str = "composite_rank"  # structural_coverage | composite_rank | random
    min_total_locks: int = 2
    max_total_locks: int | None = 6
    max_candidates: int = 40
    max_selected: int = 3
    random_selection: bool = False
    seed: int = 42

    @classmethod
    def for_structural_coverage(
        cls,
        *,
        min_depth: int = 2,
        min_state_locks: int = 1,
        min_total_locks: int = 2,
        max_total_locks: int | None = 6,
        max_candidates: int = 60,
        max_selected: int = 3,
        seed: int = 42,
    ) -> SamplingConfig:
        return cls(
            min_depth=min_depth,
            target_depth_range=(min_depth, 10),
            min_state_locks=min_state_locks,
            preferred_topology_tiers=(4, 3, 2, 1),
            start_cut_mode="balanced",
            expose_static_to_prompt=False,
            target_cut_mode="full",
            prefer_hidden_clues=True,
            natural_tier_in_band=True,
            selection_strategy="structural_coverage",
            min_total_locks=min_total_locks,
            max_total_locks=max_total_locks,
            max_candidates=max_candidates,
            max_selected=max_selected,
            random_selection=False,
            seed=seed,
        )

    @classmethod
    def for_tier(
        cls,
        tier: str,
        *,
        max_selected: int = 3,
        max_candidates: int = 40,
        random_selection: bool = False,
        seed: int = 42,
    ) -> SamplingConfig:
        norm = str(tier).strip().lower()
        if norm not in DIFFICULTY_TIER_PRESETS:
            raise ValueError(f"Unknown difficulty_tier {tier!r}; expected one of {sorted(DIFFICULTY_TIER_PRESETS)}")
        preset = DIFFICULTY_TIER_PRESETS[norm]
        return cls(
            min_depth=preset["min_depth"],
            target_depth_range=preset["target_depth_range"],
            min_state_locks=preset["min_state_locks"],
            preferred_topology_tiers=preset["preferred_topology_tiers"],
            start_cut_mode=preset["start_cut_mode"],
            expose_static_to_prompt=preset["expose_static_to_prompt"],
            target_cut_mode=preset["target_cut_mode"],
            target_composite_range=preset["target_composite_range"],
            difficulty_tier=norm,
            prefer_hidden_clues=bool(preset["prefer_hidden_clues"]),
            natural_tier_in_band=bool(preset["natural_tier_in_band"]),
            selection_strategy="random" if random_selection else "composite_rank",
            max_candidates=max_candidates,
            max_selected=max_selected,
            random_selection=random_selection,
            seed=seed,
        )


@dataclass
class SamplingStats:
    """Counts of candidate cuts evaluated, passed, and intercepted per rule/code."""

    candidates_evaluated: int = 0
    passed: int = 0
    intercepted_by_rule: dict[str, int] = field(default_factory=dict)
    intercepted_by_check: dict[str, int] = field(default_factory=dict)

    def record_failure(self, report: ValidationReport) -> None:
        for d in report.errors:
            self.intercepted_by_rule[d.code] = self.intercepted_by_rule.get(d.code, 0) + 1
            self.intercepted_by_check[d.check_name] = self.intercepted_by_check.get(d.check_name, 0) + 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidates_evaluated": self.candidates_evaluated,
            "passed": self.passed,
            "intercepted_by_rule": dict(sorted(self.intercepted_by_rule.items())),
            "intercepted_by_check": dict(sorted(self.intercepted_by_check.items())),
        }


def _cut_hash(*parts: Any) -> str:
    h = hashlib.sha256()
    for p in parts:
        h.update(str(p).encode("utf-8"))
        h.update(b"|")
    return h.hexdigest()[:10]


def _is_eligible_target(node: EntityNode) -> bool:
    if node.node_kind == "knowledge_static":
        return False
    if node.output_contract is None and node.verifier_spec is None:
        return False
    if node.node_kind == "knowledge_derived":
        if node.value_type in LOW_ENTROPY_VALUE_TYPES:
            return False
        if node.value_type == "discrete_enum":
            if node.cardinality is None or node.cardinality < MIN_ENUM_CARDINALITY:
                return False
        elif node.value_type == "numeric":
            tol = node.tolerance or (node.output_contract.tolerance if node.output_contract else None)
            if not tol or ("atol" not in tol and "rtol" not in tol):
                return False
    return True


def _build_default_verifier_spec(node: EntityNode) -> VerifierSpec | None:
    if node.verifier_spec is not None:
        return node.verifier_spec
    oc = node.output_contract
    if oc is None:
        return None
    if node.node_kind == "knowledge_derived" and node.value_type == "numeric":
        tol = node.tolerance or oc.tolerance or {"atol": 1e-4, "rtol": 1e-4}
        field = oc.required_fields[0] if oc.required_fields else ""
        return VerifierSpec(
            kind="metric_threshold",
            target_id=node.id,
            params={
                "path": oc.path_or_endpoint,
                "format": oc.schema_or_format or "json",
                "checks": [{
                    "field": field,
                    "expected": node.expected_value,
                    "op": "allclose",
                    "atol": float(tol.get("atol", 0.0) or 0.0),
                    "rtol": float(tol.get("rtol", 0.0) or 0.0),
                }],
            },
            description=node.title,
        )
    if node.node_kind == "state" and oc.port is not None:
        return VerifierSpec(
            kind="multi_protocol",
            target_id=node.id,
            params={
                "endpoints": [{
                    "protocol": "http" if "http" in (oc.schema_or_format or "").lower() else "tcp",
                    "host": "127.0.0.1",
                    "port": oc.port,
                    "path": "/",
                    "expected_status": 200,
                }],
            },
            description=node.title,
        )
    if isinstance(node.expected_value, str) and node.expected_value:
        return VerifierSpec(
            kind="exact_text",
            target_id=node.id,
            params={
                "path": oc.path_or_endpoint,
                "expected_text": node.expected_value,
                "strip": True,
            },
            description=node.title,
        )
    return VerifierSpec(
        kind="metric_threshold" if node.value_type == "numeric" else "exact_text",
        target_id=node.id,
        params={"path": oc.path_or_endpoint, "expected_text": str(node.expected_value or "")},
        description=node.title,
    )


def _build_contract_manifest(graph: DirectedLockKeyHypergraph, target_ids: tuple[str, ...]) -> tuple[ContractEntry, ...]:
    node_map = graph.node_map()
    entries: list[ContractEntry] = []
    for tid in target_ids:
        n = node_map.get(tid)
        if n is None:
            continue
        oc = n.output_contract
        if oc is not None:
            tol = oc.tolerance if oc.tolerance is not None else n.tolerance
            entries.append(ContractEntry(
                target_id=n.id,
                node_kind=n.node_kind,
                title=n.title,
                path_or_endpoint=oc.path_or_endpoint,
                schema_or_format=oc.schema_or_format,
                required_fields=oc.required_fields,
                port=oc.port,
                tolerance=dict(tol) if tol is not None else None,
                description=oc.description or n.title,
            ))
        elif n.verifier_spec is not None:
            path = str(n.verifier_spec.params.get("path", ""))
            entries.append(ContractEntry(
                target_id=n.id,
                node_kind=n.node_kind,
                title=n.title,
                path_or_endpoint=path,
                schema_or_format=n.verifier_spec.kind,
                description=n.verifier_spec.description or n.title,
            ))
    return tuple(entries)


def _collect_deployed_artifacts(graph: DirectedLockKeyHypergraph, edge_ids: tuple[str, ...]) -> tuple[str, ...]:
    edge_map = graph.edge_map()
    arts: list[str] = []
    seen: set[str] = set()
    for eid in edge_ids:
        e = edge_map.get(eid)
        if e is None:
            continue
        for a in e.req_artifacts:
            if a.artifact_id and a.artifact_id not in seen:
                seen.add(a.artifact_id)
                arts.append(a.artifact_id)
    return tuple(arts)


def _build_full_graph_redactions(
    graph: DirectedLockKeyHypergraph,
    target_ids: tuple[str, ...],
    *,
    min_depth: int,
    required_state_locks: tuple[str, ...],
) -> tuple[tuple[RedactedCarrierEntry, ...], tuple[str, ...]]:
    """Iteratively redact redactable static carriers and exclude excludable raw caches
    across the FULL hypergraph H (never restricted to sigma_task active nodes!).
    """
    node_map = graph.node_map()
    v_raw_set = set(graph.v_raw)
    target_set = set(target_ids)

    redactions: dict[str, RedactedCarrierEntry] = {}
    excluded: set[str] = set()

    # Always exclude raw cache states whose direct zero-cost / shortcut usage can skip targets.
    # Start by finding all redactable static carriers whose outgoing cost=0 edges can reach any target
    # or any protected node without crossing cost=1 edges, AND any excludable raw state nodes.
    zero_edges = [e for e in graph.hyperedges if e.cost == 0]
    target_literals: set[str] = set()
    for tid in target_ids:
        tn = node_map.get(tid)
        if tn is None:
            continue
        for lit in tn.value_literals:
            if str(lit).strip():
                target_literals.add(str(lit).strip())

    # Pass 1: redact any redactable static carrier directly feeding a zero-cost edge
    # that produces a target or an intermediate node used to shortcut targets.
    for e in zero_edges:
        for u in e.tail:
            un = node_map.get(u)
            if un is None or un.node_kind != "knowledge_static" or not un.redactable or un.carrier is None:
                continue
            # Check if this zero-cost edge outputs any target or a knowledge_derived node.
            produces_derived_or_target = any(
                (h in target_set) or (h in node_map and node_map[h].node_kind == "knowledge_derived")
                for h in e.head
            )
            if produces_derived_or_target:
                lits = tuple(dict.fromkeys(list(un.carrier.literals_to_redact) + sorted(target_literals)))
                redactions[un.id] = RedactedCarrierEntry(
                    node_id=un.id,
                    path=un.carrier.path,
                    span_kind=un.carrier.span_kind,
                    selector=un.carrier.selector,
                    literals_to_redact=lits,
                )

    # Pass 2: always exclude excludable v_raw state nodes that are NOT needed as un-excluded raw state,
    # if they are part of required_state_locks or bypass depth.
    for sid in required_state_locks:
        sn = node_map.get(sid)
        if sn is not None and sn.excludable and sid in v_raw_set:
            excluded.add(sid)

    # Pass 3: iterative shortest-hyperpath & B3 check — if any target still has dist == 0
    # or dist < min_depth, greedily redact remaining redactable static carriers / exclude
    # excludable v_raw states feeding short paths.
    redactable_candidates = [
        n for n in graph.nodes
        if n.node_kind == "knowledge_static" and n.redactable and n.carrier is not None
    ]
    excludable_candidates = [
        n for n in graph.nodes
        if n.node_kind == "state" and n.excludable and n.id in v_raw_set
    ]

    for _ in range(len(redactable_candidates) + len(excludable_candidates) + 2):
        k_file = {
            n.id for n in graph.nodes
            if n.node_kind == "knowledge_static" and n.carrier is not None and n.id not in redactions
        }
        pub_oral = {
            n.id for n in graph.nodes
            if n.node_kind == "knowledge_static" and n.carrier is None
        }
        s_init = {
            nid for nid in v_raw_set
            if nid in node_map and node_map[nid].node_kind == "state" and nid not in excluded
        }
        v0_exp = k_file | pub_oral | s_init
        dist = shortest_hyperpath_distances(graph, v0_exp)
        min_ok = all(dist.get(t, -1) >= 1 for t in target_ids) and (
            max((dist.get(t, 0) for t in target_ids), default=0) >= min_depth
        )
        if min_ok:
            break

        improved = False
        best_gain = -1
        best_action: tuple[str, str] | None = None
        cur_score = sum(min(dist.get(t, 0), min_depth + 1) for t in target_ids)

        for cand in redactable_candidates:
            if cand.id in redactions:
                continue
            d2 = shortest_hyperpath_distances(graph, v0_exp - {cand.id})
            if not all(t in d2 for t in target_ids):
                continue
            gain = sum(min(d2.get(t, 0), min_depth + 1) for t in target_ids) - cur_score
            if gain > best_gain:
                best_gain = gain
                best_action = ("redact", cand.id)

        for cand in excludable_candidates:
            if cand.id in excluded:
                continue
            d2 = shortest_hyperpath_distances(graph, v0_exp - {cand.id})
            if not all(t in d2 for t in target_ids):
                continue
            gain = sum(min(d2.get(t, 0), min_depth + 1) for t in target_ids) - cur_score
            if gain > best_gain:
                best_gain = gain
                best_action = ("exclude", cand.id)

        if best_action is None or best_gain <= 0:
            break
        kind, nid = best_action
        if kind == "redact":
            n = node_map[nid]
            assert n.carrier is not None
            lits = tuple(dict.fromkeys(list(n.carrier.literals_to_redact) + sorted(target_literals)))
            redactions[nid] = RedactedCarrierEntry(
                node_id=nid,
                path=n.carrier.path,
                span_kind=n.carrier.span_kind,
                selector=n.carrier.selector,
                literals_to_redact=lits,
            )
        else:
            excluded.add(nid)
        improved = True
        if not improved:
            break

    return (
        tuple(redactions[k] for k in sorted(redactions)),
        tuple(sorted(excluded)),
    )


def _backward_task_sequence(
    graph: DirectedLockKeyHypergraph,
    target_ids: tuple[str, ...],
    start_ids: set[str],
    *,
    prefer_cost_one: bool = True,
) -> tuple[str, ...] | None:
    """Find a deterministic topological hyperedge sequence from ``start_ids`` covering ``target_ids``."""
    node_map = graph.node_map()
    edge_map = graph.edge_map()

    # Use greedy forward build over cost=1 edges first (preferring real work over cost=0 shortcuts).
    # Then prune backward to keep only edges needed to reach target_ids.
    reached = set(start_ids)
    # Track first producing edge for every reached node outside start_ids.
    producer: dict[str, str] = {}
    chosen_order: list[str] = []
    candidate_edges = sorted(
        graph.hyperedges,
        key=lambda e: (0 if (prefer_cost_one and e.cost == 1) else 1, -len(e.head), e.id),
    )

    progress = True
    target_set = set(target_ids)
    while progress and not (target_set <= reached):
        progress = False
        for e in candidate_edges:
            if e.id in chosen_order:
                continue
            if not all(u in reached for u in e.tail):
                continue
            new_heads = [h for h in e.head if h not in reached]
            if not new_heads:
                continue
            # Avoid selecting cost=0 edges when prefer_cost_one is set unless no cost=1 edge can advance.
            if prefer_cost_one and e.cost == 0:
                continue
            chosen_order.append(e.id)
            for h in new_heads:
                reached.add(h)
                producer[h] = e.id
            progress = True

    if not (target_set <= reached) and prefer_cost_one:
        # Allow cost=0 literal corroboration edges only if still needed to unlock prerequisites.
        progress = True
        while progress and not (target_set <= reached):
            progress = False
            for e in candidate_edges:
                if e.id in chosen_order:
                    continue
                if not all(u in reached for u in e.tail):
                    continue
                new_heads = [h for h in e.head if h not in reached]
                if not new_heads:
                    continue
                chosen_order.append(e.id)
                for h in new_heads:
                    reached.add(h)
                    producer[h] = e.id
                progress = True

    if not (target_set <= reached):
        return None

    # Prune backward to edges strictly required for target_ids.
    needed_edges: set[str] = set()
    needed_nodes = list(target_ids)
    seen_nodes: set[str] = set(target_ids)
    while needed_nodes:
        nid = needed_nodes.pop()
        if nid in start_ids:
            continue
        eid = producer.get(nid)
        if eid is None or eid in needed_edges:
            continue
        needed_edges.add(eid)
        for u in edge_map[eid].tail:
            if u in node_map and u not in seen_nodes:
                seen_nodes.add(u)
                needed_nodes.append(u)

    return tuple(eid for eid in chosen_order if eid in needed_edges)


def _select_required_state_locks(
    graph: DirectedLockKeyHypergraph,
    target_ids: tuple[str, ...],
    v0_expose: set[str],
    sigma_task: tuple[str, ...],
) -> tuple[str, ...]:
    """Return all unprematerialized state nodes produced in sigma_task that pass B3 masking."""
    node_map = graph.node_map()
    edge_map = graph.edge_map()
    target_set = set(target_ids)
    candidates: list[str] = []
    seen: set[str] = set()
    for eid in sigma_task:
        e = edge_map.get(eid)
        if e is None or e.cost == 0:
            continue
        for h in e.head:
            if h in seen or h in v0_expose:
                continue
            n = node_map.get(h)
            if n is not None and n.node_kind == "state":
                seen.add(h)
                candidates.append(h)
    required: list[str] = []
    for sk in candidates:
        reached_without = forward_reach(graph, v0_expose, masked_nodes={sk})
        if not (target_set <= reached_without):
            required.append(sk)
    return tuple(required)


def _prune_public_prompt_for_cut(
    graph: DirectedLockKeyHypergraph,
    candidate_public_ids: list[str],
    sigma_pre: tuple[str, ...],
    sigma_task: tuple[str, ...],
    target_ids: tuple[str, ...],
) -> list[str]:
    """Prune `PublicPrompt` static nodes belonging exclusively to inactive branches or unused coupled records."""
    if not candidate_public_ids:
        return []
    node_map = graph.node_map()
    edge_map = graph.edge_map()
    active_edge_ids = set(sigma_pre) | set(sigma_task)
    active_edges = [edge_map[eid] for eid in (sigma_pre + sigma_task) if eid in edge_map]
    inactive_cost1_edges = [e for e in graph.hyperedges if e.id not in active_edge_ids and e.cost == 1]

    required_nodes: set[str] = set(target_ids)
    for e in active_edges:
        required_nodes |= set(e.tail)
    zero_edges = [e for e in graph.hyperedges if e.cost == 0]
    changed = True
    while changed:
        changed = False
        for ze in zero_edges:
            if any(h in required_nodes for h in ze.head):
                new_tails = set(ze.tail) - required_nodes
                if new_tails:
                    required_nodes |= new_tails
                    changed = True

    active_touch_nodes = set(required_nodes)
    for e in active_edges:
        active_touch_nodes |= set(e.head)
    active_records = {
        node_map[nid].source_record_id
        for nid in active_touch_nodes
        if nid in node_map and node_map[nid].source_record_id
    }
    inactive_tail_nodes = {u for e in inactive_cost1_edges for u in e.tail}

    pruned: list[str] = []
    for nid in candidate_public_ids:
        if nid not in node_map:
            continue
        if nid in required_nodes:
            pruned.append(nid)
            continue
        if nid in inactive_tail_nodes:
            continue
        rec_id = node_map[nid].source_record_id
        if active_records and rec_id and rec_id not in active_records:
            continue
        pruned.append(nid)
    return pruned


class HypergraphCutSampler:
    """Samples and validates 3D-controlled ``BlueprintCut`` candidates on full hypergraph H."""

    def __init__(self, graph: DirectedLockKeyHypergraph) -> None:
        self.graph = graph
        self.last_stats = SamplingStats()

    def _candidate_target_sets(self, cfg: SamplingConfig) -> list[tuple[str, ...]]:
        eligible = [n for n in self.graph.nodes if _is_eligible_target(n)]
        if not eligible:
            return []
        rng = random.Random(cfg.seed)

        # Compute rough baseline distance from v_raw for full vs truncated target selection.
        base_dist = shortest_hyperpath_distances(self.graph, set(self.graph.v_raw))
        eligible_sorted = sorted(
            eligible,
            key=lambda n: (-base_dist.get(n.id, 0), n.id),
        )
        if cfg.target_cut_mode == "truncated_stage" and len(eligible_sorted) > 1:
            eligible_sorted = list(reversed(eligible_sorted))

        singles: list[tuple[str, ...]] = []
        pairs: list[tuple[str, ...]] = []
        seen: set[tuple[str, ...]] = set()

        def _add(ts: tuple[str, ...], bucket: list[tuple[str, ...]]) -> None:
            key = tuple(sorted(ts))
            if key and key not in seen:
                seen.add(key)
                bucket.append(key)

        # Single-target candidates (guaranteed to be retained alongside multi-target pairs).
        for n in eligible_sorted:
            _add((n.id,), singles)
        # Multi-target pairs (enables Tier 4 coupled_multi_target_hyper_dag).
        if len(eligible_sorted) >= 2:
            for i in range(min(4, len(eligible_sorted))):
                for j in range(i + 1, min(6, len(eligible_sorted))):
                    _add((eligible_sorted[i].id, eligible_sorted[j].id), pairs)

        max_c = max(cfg.max_candidates, 1)
        if cfg.random_selection:
            target_sets = pairs + singles
            rng.shuffle(target_sets)
            return target_sets[:max_c]

        pair_cap = max(0, max_c - len(singles))
        if pair_cap > 0:
            target_sets = pairs[:pair_cap] + singles
        else:
            target_sets = singles[:max_c]
        return target_sets[:max_c]

    def _construct_cut(
        self,
        target_ids: tuple[str, ...],
        cfg: SamplingConfig,
        *,
        sigma_pre_budget: int,
        expose_static: bool,
    ) -> BlueprintCut | None:
        node_map = self.graph.node_map()
        edge_map = self.graph.edge_map()
        v_raw_set = set(self.graph.v_raw)

        # Initial start estimate before redaction/pre-execution.
        initial_start = {
            n.id for n in self.graph.nodes
            if n.node_kind == "knowledge_static"
        } | {
            nid for nid in v_raw_set
            if nid in node_map and node_map[nid].node_kind == "state" and not node_map[nid].excludable
        }

        # Find full cost=1 sequence covering target_ids from initial_start.
        full_seq = _backward_task_sequence(self.graph, target_ids, initial_start, prefer_cost_one=True)
        if not full_seq:
            return None

        # Partition prefix into forward sigma_pre vs sigma_task.
        eff_pre_len = min(sigma_pre_budget, max(0, len(full_seq) - 1))
        sigma_pre = full_seq[:eff_pre_len]
        sigma_task = full_seq[eff_pre_len:]
        if not sigma_task:
            return None

        # Determine initial required state locks candidate before redactions.
        pre_heads: set[str] = set()
        for eid in sigma_pre:
            if eid in edge_map:
                pre_heads |= set(edge_map[eid].head)

        redactions, excluded = _build_full_graph_redactions(
            self.graph,
            target_ids,
            min_depth=cfg.min_depth,
            required_state_locks=tuple(
                n.id for n in self.graph.nodes
                if n.node_kind == "state" and n.excludable and n.id in v_raw_set
            ),
        )
        redacted_ids = {r.node_id for r in redactions}

        # Build PublicPrompt: oral-only static nodes (carrier is None) MUST be public.
        public_ids: list[str] = []
        for n in self.graph.nodes:
            if n.node_kind != "knowledge_static" or n.id in redacted_ids:
                continue
            if n.carrier is None:
                public_ids.append(n.id)
            elif expose_static:
                # Only expose carrier-backed static clues that do NOT trigger zero-cost shortcut to target.
                public_ids.append(n.id)

        # Compute exact V0^expose using unpruned candidate public_ids first to verify/rebuild sigma_task.
        k_file = {
            n.id for n in self.graph.nodes
            if n.node_kind == "knowledge_static" and n.carrier is not None and n.id not in redacted_ids
        }
        s_init = {
            nid for nid in v_raw_set
            if nid in node_map and node_map[nid].node_kind == "state" and nid not in set(excluded)
        }
        cur = k_file | (set(public_ids) & v_raw_set) | s_init
        for eid in sigma_pre:
            e = edge_map[eid]
            if all(u in cur for u in e.tail):
                cur |= set(e.head)
            else:
                # Drop unsatisfiable sigma_pre step cleanly into sigma_task.
                return None
        v0_expose = set(cur)

        # Verify sigma_task actually satisfies tails from v0_avail (in case a redacted static node was needed).
        v0_avail = k_file | set(public_ids) | {v for v in v0_expose if v in node_map and node_map[v].node_kind == "state"}
        task_cur = set(v0_avail)
        for eid in sigma_task:
            e = edge_map[eid]
            if not all(u in task_cur for u in e.tail):
                # Re-attempt sequence strictly from v0_avail.
                rebuilt = _backward_task_sequence(self.graph, target_ids, v0_avail, prefer_cost_one=True)
                if not rebuilt:
                    return None
                sigma_task = rebuilt
                break
            task_cur |= set(e.head)

        # Prune carrier=None (and exposed) PublicPrompt nodes belonging strictly to inactive branches/records.
        public_ids = _prune_public_prompt_for_cut(
            self.graph, public_ids, sigma_pre, sigma_task, target_ids
        )
        cur = k_file | (set(public_ids) & v_raw_set) | s_init
        for eid in sigma_pre:
            e = edge_map[eid]
            if all(u in cur for u in e.tail):
                cur |= set(e.head)
            else:
                return None
        v0_expose = set(cur)

        req_state_locks = _select_required_state_locks(self.graph, target_ids, v0_expose, sigma_task)
        eff_min_states = min(cfg.min_state_locks, len(req_state_locks))
        if cfg.min_state_locks > 0 and len(req_state_locks) < cfg.min_state_locks:
            # Keep exact min_state_locks from cfg so B3 interception is recorded accurately!
            eff_min_states = cfg.min_state_locks

        verifier_specs = tuple(
            vs
            for tid in target_ids
            if (vs := _build_default_verifier_spec(node_map[tid])) is not None
        )
        contract_manifest = _build_contract_manifest(self.graph, target_ids)
        deployed_artifacts = _collect_deployed_artifacts(self.graph, sigma_pre + sigma_task)

        cut_id = f"cut_{_cut_hash(target_ids, sigma_pre, sigma_task, sorted(redacted_ids), sorted(excluded), sorted(public_ids))}"
        return BlueprintCut(
            cut_id=cut_id,
            redacted_carriers=redactions,
            excluded_states=excluded,
            public_prompt_ids=tuple(sorted(set(public_ids))),
            sigma_pre=sigma_pre,
            sigma_task=sigma_task,
            target_ids=target_ids,
            required_state_locks=req_state_locks,
            deployed_artifacts=deployed_artifacts,
            contract_manifest=contract_manifest,
            verifier_specs=verifier_specs,
            min_depth=max(1, cfg.min_depth),
            min_state_locks=eff_min_states,
        )

    def _rank_key(self, report: ValidationReport, cut: BlueprintCut, cfg: SamplingConfig) -> tuple[Any, ...]:
        dp = report.difficulty_profile
        assert dp is not None
        comp = float(dp.composite_difficulty)
        c_lo, c_hi = cfg.target_composite_range
        c_mid = 0.5 * (c_lo + c_hi)
        in_comp_band = 0 if (c_lo <= comp <= c_hi) else 1
        band_dist = 0.0 if in_comp_band == 0 else round(min(abs(comp - c_lo), abs(comp - c_hi)), 4)

        node_map = self.graph.node_map()
        exposed_carrier = any(
            nid in node_map
            and node_map[nid].node_kind == "knowledge_static"
            and node_map[nid].carrier is not None
            for nid in cut.public_prompt_ids
        )
        expose_penalty = 1 if (cfg.prefer_hidden_clues and not cfg.expose_static_to_prompt and exposed_carrier) else 0

        d_lo, d_hi = cfg.target_depth_range
        in_depth_range = 0 if (d_lo <= dp.min_critical_depth <= d_hi) else 1

        tier_order = {t: idx for idx, t in enumerate(cfg.preferred_topology_tiers)}
        tier_rank = tier_order.get(dp.topology_tier, len(tier_order))

        if cfg.start_cut_mode == "balanced" and cfg.natural_tier_in_band:
            return (
                in_comp_band,
                band_dist,
                expose_penalty,
                in_depth_range,
                round(abs(comp - c_mid), 4),
                len(cut.sigma_pre),
                tier_rank,
                cut.cut_id,
            )

        if cfg.start_cut_mode == "upstream":
            mode_tie: tuple[Any, ...] = (len(cut.sigma_pre), -round(comp, 4))
        elif cfg.start_cut_mode == "prematerialized":
            mode_tie = (-len(cut.sigma_pre), round(comp, 4))
        else:  # balanced
            mode_tie = (round(abs(comp - c_mid), 4), len(cut.sigma_pre))

        return (
            in_comp_band,
            band_dist,
            expose_penalty,
            in_depth_range,
            tier_rank,
            mode_tie,
            cut.cut_id,
        )

    def _has_exposed_carrier_clue(self, cut: BlueprintCut) -> bool:
        node_map = self.graph.node_map()
        return any(
            nid in node_map
            and node_map[nid].node_kind == "knowledge_static"
            and node_map[nid].carrier is not None
            for nid in cut.public_prompt_ids
        )

    def _admissible_cuts(
        self,
        passed: list[tuple[BlueprintCut, ValidationReport]],
        cfg: SamplingConfig,
    ) -> list[tuple[BlueprintCut, ValidationReport]]:
        """Filter valid cuts into the discrete non-overload admissible space C_adm(H)."""
        if cfg.prefer_hidden_clues and not cfg.expose_static_to_prompt:
            pool = [pair for pair in passed if not self._has_exposed_carrier_clue(pair[0])]
            if not pool:
                pool = list(passed)
        else:
            pool = list(passed)

        def _sk(pair: tuple[BlueprintCut, ValidationReport]) -> int:
            dp = pair[1].difficulty_profile
            if dp is None:
                return 0
            return int(dp.state_lock_count) + int(dp.knowledge_lock_count)

        def _dm(pair: tuple[BlueprintCut, ValidationReport]) -> int:
            dp = pair[1].difficulty_profile
            return int(dp.min_critical_depth) if dp is not None else 0

        # Tier 1 (strict): D_min >= min_depth, min_total_locks <= S+K <= max_total_locks.
        strict = [
            p for p in pool
            if _dm(p) >= cfg.min_depth
            and _sk(p) >= cfg.min_total_locks
            and (cfg.max_total_locks is None or _sk(p) <= cfg.max_total_locks)
        ]
        if strict:
            return strict

        # Tier 2 fallback: relax lower bounds while keeping upper overload cap.
        if cfg.max_total_locks is not None:
            capped = [p for p in pool if _sk(p) <= cfg.max_total_locks]
            if capped:
                return capped

        # Tier 3 fallback (giant graph): keep cuts within min(S+K) + 1.
        min_avail_sk = min(_sk(p) for p in pool)
        return [p for p in pool if _sk(p) <= min_avail_sk + 1]

    def sample(
        self,
        config: SamplingConfig | None = None,
        *,
        coverage_tracker: StructuralCoverageTracker | None = None,
    ) -> list[tuple[BlueprintCut, ValidationReport]]:
        """Sample valid BlueprintCuts passing validate_blueprint (B1-B4) and record SamplingStats."""
        cfg = config or SamplingConfig()
        stats = SamplingStats()
        self.last_stats = stats

        g_rep = validate_graph(self.graph)
        if not g_rep.ok:
            stats.record_failure(g_rep)
            return []

        target_sets = self._candidate_target_sets(cfg)
        if not target_sets:
            return []

        # Default start_cut budgets (forward-only sigma_pre) and static-clue visibility modes.
        if cfg.start_cut_mode == "upstream":
            pre_budgets: tuple[int, ...] = (0, 1)
            expose_modes: tuple[bool, ...] = (cfg.expose_static_to_prompt,)
        elif cfg.start_cut_mode == "prematerialized":
            pre_budgets = (2, 1, 0)
            expose_modes = (True, False) if cfg.expose_static_to_prompt else (False, True)
        else:  # balanced: explore pre_b in {0, 1, 2} and both visibility modes to hit target_composite_range
            pre_budgets = (0, 1, 2)
            expose_modes = (True, False) if cfg.expose_static_to_prompt else (False, True)

        passed: list[tuple[BlueprintCut, ValidationReport]] = []
        seen_cuts: set[str] = set()

        for ts in target_sets:
            for pre_b in pre_budgets:
                for expose_flag in expose_modes:
                    cut = self._construct_cut(
                        ts,
                        cfg,
                        sigma_pre_budget=pre_b,
                        expose_static=expose_flag,
                    )
                    if cut is None or cut.cut_id in seen_cuts:
                        continue
                    seen_cuts.add(cut.cut_id)
                    stats.candidates_evaluated += 1
                    rep = validate_blueprint(self.graph, cut)
                    if rep.ok:
                        stats.passed += 1
                        passed.append((cut, rep))
                    else:
                        stats.record_failure(rep)
                        # Fallback retry for single-step depth graphs when min_depth=2 rejects valid 1-step cuts.
                        if (
                            cfg.min_depth > 1
                            and any(d.code == "B2_DEPTH_COLLAPSED" for d in rep.errors)
                            and pre_b > 0
                        ):
                            continue

        # If strict min_depth filtered out every candidate on a tiny graph, relax min_depth to 1 once.
        if not passed and cfg.min_depth > 1:
            relaxed_cfg = SamplingConfig(
                min_depth=1,
                target_depth_range=(1, cfg.target_depth_range[1]),
                min_state_locks=min(cfg.min_state_locks, 1),
                preferred_topology_tiers=cfg.preferred_topology_tiers,
                start_cut_mode=cfg.start_cut_mode,
                expose_static_to_prompt=cfg.expose_static_to_prompt,
                target_cut_mode=cfg.target_cut_mode,
                target_composite_range=cfg.target_composite_range,
                difficulty_tier=cfg.difficulty_tier,
                prefer_hidden_clues=cfg.prefer_hidden_clues,
                natural_tier_in_band=cfg.natural_tier_in_band,
                selection_strategy=cfg.selection_strategy,
                min_total_locks=cfg.min_total_locks,
                max_total_locks=cfg.max_total_locks,
                max_candidates=cfg.max_candidates,
                max_selected=cfg.max_selected,
                random_selection=cfg.random_selection,
                seed=cfg.seed,
            )
            for ts in target_sets:
                cut = self._construct_cut(
                    ts,
                    relaxed_cfg,
                    sigma_pre_budget=0,
                    expose_static=cfg.expose_static_to_prompt,
                )
                if cut is None or cut.cut_id in seen_cuts:
                    continue
                seen_cuts.add(cut.cut_id)
                stats.candidates_evaluated += 1
                rep = validate_blueprint(self.graph, cut)
                if rep.ok:
                    stats.passed += 1
                    passed.append((cut, rep))
                else:
                    stats.record_failure(rep)

        if not passed:
            return []

        if cfg.random_selection or cfg.selection_strategy == "random":
            # Structure-agnostic pure random control (s0_random).
            rng = random.Random(cfg.seed)
            rng.shuffle(passed)
            return passed[: max(1, cfg.max_selected)]

        if cfg.selection_strategy == "structural_coverage":
            admissible = self._admissible_cuts(passed, cfg)
            tracker = coverage_tracker if coverage_tracker is not None else StructuralCoverageTracker()
            admissible.sort(key=lambda pair: tracker.score(pair[1], pair[0], seed=cfg.seed))
            return admissible[: max(1, cfg.max_selected)]

        passed.sort(key=lambda pair: self._rank_key(pair[1], pair[0], cfg))
        return passed[: max(1, cfg.max_selected)]


def adjust_cut_difficulty(
    graph: DirectedLockKeyHypergraph,
    cut: BlueprintCut,
    direction: str,
) -> BlueprintCut | None:
    """Shift a BlueprintCut easier or harder via start cut (sigma_pre + PublicPrompt) or target truncation."""
    if direction not in {"easier", "harder"}:
        raise ValueError(f"direction must be 'easier' or 'harder', got {direction!r}")
    node_map = graph.node_map()
    edge_map = graph.edge_map()
    redacted_ids = {r.node_id for r in cut.redacted_carriers}

    if direction == "easier":
        # Option 1: advance first sigma_task edge into sigma_pre (forward pre-materialization).
        if len(cut.sigma_task) >= 2:
            head_e = cut.sigma_task[0]
            new_pre = cut.sigma_pre + (head_e,)
            new_task = cut.sigma_task[1:]
            new_locks = tuple(
                s for s in cut.required_state_locks
                if head_e in edge_map and s not in edge_map[head_e].head
            )
            cand = BlueprintCut(
                cut_id=f"cut_{_cut_hash(cut.cut_id, 'easier_pre', new_pre)}",
                redacted_carriers=cut.redacted_carriers,
                excluded_states=cut.excluded_states,
                public_prompt_ids=cut.public_prompt_ids,
                sigma_pre=new_pre,
                sigma_task=new_task,
                target_ids=cut.target_ids,
                required_state_locks=new_locks,
                deployed_artifacts=cut.deployed_artifacts,
                contract_manifest=cut.contract_manifest,
                verifier_specs=cut.verifier_specs,
                min_depth=max(1, cut.min_depth - 1),
                min_state_locks=min(cut.min_state_locks, len(new_locks)),
            )
            if validate_blueprint(graph, cand).ok:
                return cand

        # Option 2: promote one non-redacted container static clue into PublicPrompt.
        hidden_static = sorted(
            n.id for n in graph.nodes
            if n.node_kind == "knowledge_static"
            and n.carrier is not None
            and n.id not in redacted_ids
            and n.id not in set(cut.public_prompt_ids)
        )
        if hidden_static:
            new_pub = tuple(sorted(set(cut.public_prompt_ids) | {hidden_static[0]}))
            cand = BlueprintCut(
                cut_id=f"cut_{_cut_hash(cut.cut_id, 'easier_pub', new_pub)}",
                redacted_carriers=cut.redacted_carriers,
                excluded_states=cut.excluded_states,
                public_prompt_ids=new_pub,
                sigma_pre=cut.sigma_pre,
                sigma_task=cut.sigma_task,
                target_ids=cut.target_ids,
                required_state_locks=cut.required_state_locks,
                deployed_artifacts=cut.deployed_artifacts,
                contract_manifest=cut.contract_manifest,
                verifier_specs=cut.verifier_specs,
                min_depth=cut.min_depth,
                min_state_locks=cut.min_state_locks,
            )
            if validate_blueprint(graph, cand).ok:
                return cand
        return None

    # direction == "harder"
    # Option 1: pull last sigma_pre edge back into sigma_task.
    if cut.sigma_pre:
        pulled = cut.sigma_pre[-1]
        new_pre = cut.sigma_pre[:-1]
        new_task = (pulled,) + cut.sigma_task
        new_locks = list(cut.required_state_locks)
        if pulled in edge_map:
            for h in edge_map[pulled].head:
                if h in node_map and node_map[h].node_kind == "state" and h not in new_locks:
                    new_locks.append(h)
        cand = BlueprintCut(
            cut_id=f"cut_{_cut_hash(cut.cut_id, 'harder_pre', new_pre)}",
            redacted_carriers=cut.redacted_carriers,
            excluded_states=cut.excluded_states,
            public_prompt_ids=cut.public_prompt_ids,
            sigma_pre=new_pre,
            sigma_task=new_task,
            target_ids=cut.target_ids,
            required_state_locks=tuple(new_locks),
            deployed_artifacts=cut.deployed_artifacts,
            contract_manifest=cut.contract_manifest,
            verifier_specs=cut.verifier_specs,
            min_depth=cut.min_depth,
            min_state_locks=cut.min_state_locks,
        )
        if validate_blueprint(graph, cand).ok:
            return cand

    # Option 2: hide one carrier-backed static clue from PublicPrompt back into container only.
    public_carrier = sorted(
        pid for pid in cut.public_prompt_ids
        if pid in node_map and node_map[pid].carrier is not None
    )
    if public_carrier:
        new_pub = tuple(pid for pid in cut.public_prompt_ids if pid != public_carrier[-1])
        cand = BlueprintCut(
            cut_id=f"cut_{_cut_hash(cut.cut_id, 'harder_pub', new_pub)}",
            redacted_carriers=cut.redacted_carriers,
            excluded_states=cut.excluded_states,
            public_prompt_ids=new_pub,
            sigma_pre=cut.sigma_pre,
            sigma_task=cut.sigma_task,
            target_ids=cut.target_ids,
            required_state_locks=cut.required_state_locks,
            deployed_artifacts=cut.deployed_artifacts,
            contract_manifest=cut.contract_manifest,
            verifier_specs=cut.verifier_specs,
            min_depth=cut.min_depth,
            min_state_locks=cut.min_state_locks,
        )
        if validate_blueprint(graph, cand).ok:
            return cand
    return None
