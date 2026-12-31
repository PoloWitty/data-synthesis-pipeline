"""v2 CompiledTaskBlueprint emitter for typedgraph2env (pure stdlib).

Aligns with proposal_20261224T21.md:
- No contradictory overlap between ``readonly_inputs`` and ``forbidden_spoilers``.
- Pure forward ``sigma_pre_steps`` + ``redacted_carriers`` + ``excluded_states`` (no teardown_spec).
- Cut-scoped pruning of ``readonly_inputs`` so inactive branches do not leak into single-branch tasks.
- TMAX Table 8 preset ``verifier_specs`` + ``render_verifier_files()`` delegation.
"""

from __future__ import annotations

import hashlib
import json
import posixpath
from dataclasses import dataclass
from typing import Any

from .schema import (
    SCHEMA_VERSION,
    BlueprintCut,
    CapabilityHyperedge,
    DifficultyProfile,
    DirectedLockKeyHypergraph,
    EntityNode,
    ReadonlyInputSpec,
    RequiredArtifact,
    ValidationReport,
)
from .verifier_templates import render_verifier_files as _render_verifier_files

DEFAULT_TASK_BASE_IMAGE = "tg2e-task-base-v1"
DEFAULT_TASK_BASE_R_IMAGE = "tg2e-task-base-r-v1"


@dataclass(frozen=True)
class SolveSegment:
    """One ordered capability hyperedge segment in ``solve.sh``."""

    edge_id: str
    title: str
    is_state_forging: bool
    commands: tuple[str, ...]
    produced_nodes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "edge_id": self.edge_id,
            "title": self.title,
            "is_state_forging": bool(self.is_state_forging),
            "commands": list(self.commands),
            "produced_nodes": list(self.produced_nodes),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SolveSegment:
        return cls(
            edge_id=str(data.get("edge_id", "")),
            title=str(data.get("title", "")),
            is_state_forging=bool(data.get("is_state_forging", False)),
            commands=tuple(str(x) for x in (data.get("commands") or ())),
            produced_nodes=tuple(str(x) for x in (data.get("produced_nodes") or ())),
        )


def _canonical_sha256(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class CompiledTaskBlueprint:
    """Validated v2 blueprint handed from Step 2 (static check) to Step 3 (instantiation) & Step 4."""

    blueprint_id: str
    graph_id: str
    cut_id: str
    seed_id: str
    pillar: str
    ablation_mode: str
    base_image: str
    cut: BlueprintCut
    instruction_spec: dict[str, Any]
    dockerfile_spec: dict[str, Any]
    solve_spec: tuple[SolveSegment, ...]
    verifier_spec: dict[str, Any]
    difficulty_profile: DifficultyProfile | None
    source_attribution: dict[str, Any]
    blueprint_sha256: str = ""
    schema_version: str = SCHEMA_VERSION

    def render_solve_script_template(self) -> str:
        """Render an offline-safe ``solve.sh`` skeleton with ``# [LOCK:<edge_id>]`` markers."""
        lines = ["#!/usr/bin/env bash", "set -euo pipefail", ""]
        for seg in self.solve_spec:
            kind = "STATE-FORGING" if seg.is_state_forging else "CAPABILITY"
            lines.append(f"# [LOCK:{seg.edge_id}] ({kind}) {seg.title}")
            for cmd in seg.commands:
                lines.append(cmd)
            lines.append(f"# [/LOCK:{seg.edge_id}]")
            lines.append("")
        return "\n".join(lines).rstrip() + "\n"

    def render_verifier_files(self) -> tuple[str, str]:
        """Return ``(test_sh_content, test_outputs_py_content)`` using TMAX Table 8 templates."""
        return _render_verifier_files(self)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "blueprint_id": self.blueprint_id,
            "graph_id": self.graph_id,
            "cut_id": self.cut_id,
            "seed_id": self.seed_id,
            "pillar": self.pillar,
            "ablation_mode": self.ablation_mode,
            "base_image": self.base_image,
            "cut": self.cut.to_dict(),
            "instruction_spec": dict(self.instruction_spec),
            "dockerfile_spec": dict(self.dockerfile_spec),
            "solve_spec": [s.to_dict() for s in self.solve_spec],
            "verifier_spec": dict(self.verifier_spec),
            "difficulty_profile": self.difficulty_profile.to_dict() if self.difficulty_profile is not None else None,
            "source_attribution": dict(self.source_attribution),
            "blueprint_sha256": self.blueprint_sha256,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CompiledTaskBlueprint:
        dp_raw = data.get("difficulty_profile")
        cut_raw = data.get("cut")
        return cls(
            blueprint_id=str(data.get("blueprint_id", "")),
            graph_id=str(data.get("graph_id", "")),
            cut_id=str(data.get("cut_id", "")),
            seed_id=str(data.get("seed_id", "")),
            pillar=str(data.get("pillar", "")),
            ablation_mode=str(data.get("ablation_mode", "full")),
            base_image=str(data.get("base_image", DEFAULT_TASK_BASE_IMAGE)),
            cut=BlueprintCut.from_dict(cut_raw) if isinstance(cut_raw, dict) else BlueprintCut(cut_id=""),
            instruction_spec=dict(data.get("instruction_spec") or {}),
            dockerfile_spec=dict(data.get("dockerfile_spec") or {}),
            solve_spec=tuple(
                SolveSegment.from_dict(s)
                for s in (data.get("solve_spec") or ())
                if isinstance(s, dict)
            ),
            verifier_spec=dict(data.get("verifier_spec") or {}),
            difficulty_profile=DifficultyProfile.from_dict(dp_raw) if isinstance(dp_raw, dict) else None,
            source_attribution=dict(data.get("source_attribution") or {}),
            blueprint_sha256=str(data.get("blueprint_sha256", "")),
            schema_version=str(data.get("schema_version", SCHEMA_VERSION)),
        )


def _normalize_ref_path(raw: str) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    if s.startswith(("http://", "https://", "port:", "service:")):
        return s.lower()
    if s.startswith("./"):
        s = s[2:]
    return posixpath.normpath(s)


def _collect_node_and_edge_path_refs(
    nodes: list[EntityNode],
    edges: list[CapabilityHyperedge],
) -> tuple[set[str], str]:
    exact_paths: set[str] = set()
    cmd_parts: list[str] = []
    for n in nodes:
        if n.carrier and n.carrier.path:
            exact_paths.add(_normalize_ref_path(n.carrier.path))
        for cp in n.cleanup_paths:
            exact_paths.add(_normalize_ref_path(cp))
        if n.test_condition and n.test_condition.target_path_or_endpoint:
            exact_paths.add(_normalize_ref_path(n.test_condition.target_path_or_endpoint))
        if n.output_contract and n.output_contract.path_or_endpoint:
            exact_paths.add(_normalize_ref_path(n.output_contract.path_or_endpoint))
    for e in edges:
        cmd_parts.extend(e.reference_commands)
        for art in e.req_artifacts:
            if art.container_cache_path:
                exact_paths.add(_normalize_ref_path(art.container_cache_path))
    return {p for p in exact_paths if p}, "\n".join(cmd_parts)


def _path_matches_refs(path: str, exact_paths: set[str], cmd_blob: str) -> bool:
    norm = _normalize_ref_path(path)
    if not norm:
        return False
    if norm in exact_paths:
        return True
    for ref in exact_paths:
        if not ref or ref.startswith(("http://", "https://", "port:", "service:")):
            continue
        if norm.startswith(ref + "/") or ref.startswith(norm + "/"):
            return True
    if cmd_blob and (norm in cmd_blob or posixpath.basename(norm) in cmd_blob):
        return True
    return False


def _filter_readonly_inputs_for_cut(
    graph: DirectedLockKeyHypergraph,
    active_node_ids: set[str],
    active_edge_ids: set[str],
    redacted_paths: set[str],
) -> tuple[ReadonlyInputSpec, ...]:
    """Prune readonly_inputs strictly referenced only by inactive branches."""
    if not graph.readonly_inputs:
        return ()
    active_nodes = [n for n in graph.nodes if n.id in active_node_ids]
    active_edges = [e for e in graph.hyperedges if e.id in active_edge_ids]
    inactive_nodes = [n for n in graph.nodes if n.id not in active_node_ids]
    inactive_edges = [e for e in graph.hyperedges if e.id not in active_edge_ids]

    act_paths, act_cmds = _collect_node_and_edge_path_refs(active_nodes, active_edges)
    act_paths |= {_normalize_ref_path(p) for p in redacted_paths if p}
    inact_paths, inact_cmds = _collect_node_and_edge_path_refs(inactive_nodes, inactive_edges)

    kept: list[ReadonlyInputSpec] = []
    for ri in graph.readonly_inputs:
        if _path_matches_refs(ri.container_path, act_paths, act_cmds):
            kept.append(ri)
        elif not _path_matches_refs(ri.container_path, inact_paths, inact_cmds):
            kept.append(ri)
    return tuple(kept)


def emit_blueprint(
    graph: DirectedLockKeyHypergraph,
    cut: BlueprintCut,
    report: ValidationReport,
    *,
    ablation_mode: str = "full",
    base_image: str = DEFAULT_TASK_BASE_IMAGE,
) -> CompiledTaskBlueprint:
    """Emit a deterministic v2 ``CompiledTaskBlueprint`` from a validated hypergraph and cut."""
    if not report.ok:
        raise ValueError(f"Cannot emit blueprint for invalid cut:\n{report.format_feedback()}")

    node_map = graph.node_map()
    edge_map = graph.edge_map()

    # Collect active nodes/edges for cut-scoped readonly_input pruning.
    active_edge_ids = set(cut.sigma_pre) | set(cut.sigma_task)
    active_node_ids = set(cut.target_ids) | set(cut.public_prompt_ids) | set(cut.required_state_locks)
    for eid in active_edge_ids:
        e = edge_map.get(eid)
        if e is not None:
            active_node_ids |= set(e.tail) | set(e.head)

    redacted_node_ids = {r.node_id for r in cut.redacted_carriers}
    redacted_paths = {r.path for r in cut.redacted_carriers}

    # Filter readonly inputs cleanly (excluding any unredacted clue carrier conflict).
    scoped_ro = _filter_readonly_inputs_for_cut(graph, active_node_ids, active_edge_ids, redacted_paths)

    # Instruction spec: ONLY PublicPrompt + ContractManifest + readonly_inputs.
    # Container clues NOT in PublicPrompt are kept strictly in forbidden_spoilers.
    public_prompt = [
        {
            "id": pid,
            "title": node_map[pid].title,
            "description": node_map[pid].description,
        }
        for pid in cut.public_prompt_ids
        if pid in node_map
    ]
    ro_norm_set = {_normalize_ref_path(ri.container_path) for ri in scoped_ro}

    container_clues: list[dict[str, Any]] = []
    spoiler_clue_files: list[str] = []
    for n in graph.nodes:
        if n.node_kind != "knowledge_static" or n.carrier is None or n.id in redacted_node_ids:
            continue
        if n.id in set(cut.public_prompt_ids):
            continue
        c_dict = n.carrier.to_dict()
        c_dict["node_id"] = n.id
        c_dict["title"] = n.title
        container_clues.append(c_dict)
        # Never list a disclosed readonly_input path as a forbidden spoiler!
        if _normalize_ref_path(n.carrier.path) not in ro_norm_set:
            spoiler_clue_files.append(n.carrier.path)

    target_value_literals: list[str] = []
    for tid in cut.target_ids:
        tn = node_map.get(tid)
        if tn is None:
            continue
        for lit in tn.value_literals:
            if lit not in target_value_literals:
                target_value_literals.append(lit)

    hollowed_cmds = [
        cmd
        for eid in cut.sigma_task
        if eid in edge_map
        for cmd in edge_map[eid].reference_commands
    ]

    instruction_spec: dict[str, Any] = {
        "seed_id": graph.seed_id,
        "pillar": graph.pillar,
        "public_prompt": public_prompt,
        "contract_manifest": [c.to_dict() for c in cut.contract_manifest],
        "readonly_inputs": [r.to_dict() for r in scoped_ro],
        "forbidden_spoilers": {
            "clue_carrier_files": sorted(set(spoiler_clue_files)),
            "target_value_literals": target_value_literals,
            "sigma_task_commands": hollowed_cmds,
        },
    }

    # Collect offline artifacts across sigma_pre and sigma_task.
    artifact_map: dict[str, RequiredArtifact] = {}
    for eid in tuple(cut.sigma_pre) + tuple(cut.sigma_task):
        e = edge_map.get(eid)
        if e is None:
            continue
        for art in e.req_artifacts:
            artifact_map[art.artifact_id] = art

    sigma_pre_steps = [
        {
            "edge_id": eid,
            "title": edge_map[eid].title,
            "commands": list(edge_map[eid].reference_commands),
            "head": list(edge_map[eid].head),
        }
        for eid in cut.sigma_pre
        if eid in edge_map
    ]

    excluded_state_specs = [
        {
            "node_id": sid,
            "title": node_map[sid].title,
            "cleanup_paths": list(node_map[sid].cleanup_paths),
        }
        for sid in cut.excluded_states
        if sid in node_map
    ]

    dockerfile_spec: dict[str, Any] = {
        "base_image": base_image,
        "redacted_carriers": [r.to_dict() for r in cut.redacted_carriers],
        "excluded_states": excluded_state_specs,
        "sigma_pre_steps": sigma_pre_steps,
        "deployed_artifacts": [artifact_map[k].to_dict() for k in sorted(artifact_map)],
        "container_clues": container_clues,
        "readonly_inputs": [r.to_dict() for r in scoped_ro],
    }

    # Solve segments from ordered sigma_task.
    solve_segments: list[SolveSegment] = []
    for eid in cut.sigma_task:
        e = edge_map.get(eid)
        if e is None:
            continue
        is_state = any(
            h in node_map and node_map[h].node_kind == "state"
            for h in e.head
        )
        solve_segments.append(SolveSegment(
            edge_id=e.id,
            title=e.title,
            is_state_forging=is_state,
            commands=e.reference_commands,
            produced_nodes=e.head,
        ))

    verifier_spec: dict[str, Any] = {
        "reward_mode": "binary_0_1",
        "verifier_specs": [vs.to_dict() for vs in cut.verifier_specs],
        "contract_manifest": [c.to_dict() for c in cut.contract_manifest],
        "required_state_locks": [
            {
                "node_id": sid,
                "title": node_map[sid].title,
                "test_condition": (
                    node_map[sid].test_condition.to_dict()
                    if node_map[sid].test_condition is not None
                    else None
                ),
            }
            for sid in cut.required_state_locks
            if sid in node_map
        ],
        "readonly_inputs": [r.to_dict() for r in scoped_ro],
    }

    bp_id = f"bp_{graph.seed_id}_{cut.cut_id}"
    payload_for_hash = {
        "schema_version": SCHEMA_VERSION,
        "blueprint_id": bp_id,
        "graph_id": graph.graph_id,
        "cut_id": cut.cut_id,
        "seed_id": graph.seed_id,
        "pillar": graph.pillar,
        "ablation_mode": ablation_mode,
        "base_image": base_image,
        "cut": cut.to_dict(),
        "instruction_spec": instruction_spec,
        "dockerfile_spec": dockerfile_spec,
        "solve_spec": [s.to_dict() for s in solve_segments],
        "verifier_spec": verifier_spec,
        "difficulty_profile": report.difficulty_profile.to_dict() if report.difficulty_profile else None,
        "source_attribution": dict(graph.source_metadata),
    }
    digest = _canonical_sha256(payload_for_hash)
    return CompiledTaskBlueprint(
        blueprint_id=bp_id,
        graph_id=graph.graph_id,
        cut_id=cut.cut_id,
        seed_id=graph.seed_id,
        pillar=graph.pillar,
        ablation_mode=ablation_mode,
        base_image=base_image,
        cut=cut,
        instruction_spec=instruction_spec,
        dockerfile_spec=dockerfile_spec,
        solve_spec=tuple(solve_segments),
        verifier_spec=verifier_spec,
        difficulty_profile=report.difficulty_profile,
        source_attribution=dict(graph.source_metadata),
        blueprint_sha256=digest,
    )
