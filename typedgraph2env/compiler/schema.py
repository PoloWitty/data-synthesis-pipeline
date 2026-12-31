"""Pure-stdlib v2 schema dataclasses for the typedgraph2env Directed Lock-Key Hypergraph.

Clean v2 alignment with proposal_20261224T21.md:
- Entities V = V_K U V_S: ``knowledge_static`` (with Option CarrierSpan + redactable),
  ``knowledge_derived`` (output value_type / cardinality / tolerance), and ``state``
  (versioned state, executable test(S), excludable + cleanup_paths).
- Raw unexecuted baseline set ``v_raw`` (subset of V).
- Directed capability hyperedges e = (T(e) -> H(e)) with single-bit ``cost in {0, 1}``
  and third-party offline ``req_artifacts``.
- No reverse ``teardown_spec`` and no separate ``private_spec`` node subtype.
- TMAX Table 8 preset verifier kinds (``exact_text``, ``metric_threshold``,
  ``adversarial_corpus``, ``fuzz_equivalence``, ``multi_protocol``).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

SCHEMA_VERSION = "2.0"

NODE_KINDS = frozenset({"knowledge_static", "knowledge_derived", "state"})
VALUE_TYPES = frozenset({
    "numeric",
    "discrete_enum",
    "structured",
    "boolean",
    "status_code",
    "string",
})
LOW_ENTROPY_VALUE_TYPES = frozenset({"boolean", "status_code"})
MIN_ENUM_CARDINALITY = 16
CARRIER_SPAN_KINDS = frozenset({"file", "section", "table", "lines"})
TEST_CHECK_TYPES = frozenset({
    "exit_code",
    "port_listen",
    "http_ok",
    "file_schema",
    "import_ok",
    "db_query",
    "command_output",
})
ARTIFACT_KINDS = frozenset({"offline_wheel", "offline_apt", "source_package"})
VERIFIER_KINDS = frozenset({
    "exact_text",
    "metric_threshold",
    "adversarial_corpus",
    "fuzz_equivalence",
    "multi_protocol",
})
SEVERITIES = frozenset({"error", "warning", "info"})


def _as_str_tuple(val: Any) -> tuple[str, ...]:
    if not val:
        return ()
    if isinstance(val, (list, tuple, set)):
        return tuple(str(x) for x in val if x is not None and str(x) != "")
    return (str(val),)


def _as_float_dict(val: Any) -> dict[str, float] | None:
    if val is None or not isinstance(val, dict):
        return None
    out: dict[str, float] = {}
    for k, v in val.items():
        if v is None:
            continue
        out[str(k)] = float(v)
    return out or None


@dataclass(frozen=True)
class ProvenanceAnchor:
    """Source grounding link into a raw seed file."""

    source_file: str
    span_or_key: str = ""
    quote: str = ""
    sha256: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_file": self.source_file,
            "span_or_key": self.span_or_key,
            "quote": self.quote,
            "sha256": self.sha256,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ProvenanceAnchor:
        return cls(
            source_file=str(data.get("source_file", "")),
            span_or_key=str(data.get("span_or_key", "")),
            quote=str(data.get("quote", "")),
            sha256=str(data.get("sha256", "")),
        )


@dataclass(frozen=True)
class CarrierSpan:
    """Container carrier anchor ``carrier(v) : Option CarrierSpan`` for a static knowledge node."""

    path: str
    span_kind: str = "file"  # file | section | table | lines
    selector: str = ""
    literals_to_redact: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "span_kind": self.span_kind,
            "selector": self.selector,
            "literals_to_redact": list(self.literals_to_redact),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CarrierSpan:
        return cls(
            path=str(data.get("path", "")),
            span_kind=str(data.get("span_kind", "file")),
            selector=str(data.get("selector", "")),
            literals_to_redact=_as_str_tuple(data.get("literals_to_redact")),
        )


@dataclass(frozen=True)
class TestCondition:
    """Executable pass/fail test condition ``test(S)`` on a state node."""

    check_type: str
    command_or_expr: str
    expected: Any = 0
    target_path_or_endpoint: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "check_type": self.check_type,
            "command_or_expr": self.command_or_expr,
            "expected": self.expected,
            "target_path_or_endpoint": self.target_path_or_endpoint,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TestCondition:
        return cls(
            check_type=str(data.get("check_type", "")),
            command_or_expr=str(data.get("command_or_expr", "")),
            expected=data.get("expected", 0),
            target_path_or_endpoint=str(data.get("target_path_or_endpoint", "")),
        )


@dataclass(frozen=True)
class RequiredArtifact:
    """Third-party offline dependency package declared in ``ReqArtifacts(e)``."""

    artifact_id: str
    kind: str  # offline_wheel | offline_apt | source_package
    package_spec: str = ""
    container_cache_path: str = "/opt/offline_wheels"

    def to_dict(self) -> dict[str, Any]:
        return {
            "artifact_id": self.artifact_id,
            "kind": self.kind,
            "package_spec": self.package_spec,
            "container_cache_path": self.container_cache_path,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RequiredArtifact:
        return cls(
            artifact_id=str(data.get("artifact_id", "")),
            kind=str(data.get("kind", "offline_wheel")),
            package_spec=str(data.get("package_spec", "")),
            container_cache_path=str(data.get("container_cache_path", "/opt/offline_wheels")),
        )


@dataclass(frozen=True)
class OutputContract:
    """External verification contract for a target node (strictly excludes ground truth)."""

    path_or_endpoint: str
    schema_or_format: str
    required_fields: tuple[str, ...] = ()
    port: int | None = None
    tolerance: dict[str, float] | None = None
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "path_or_endpoint": self.path_or_endpoint,
            "schema_or_format": self.schema_or_format,
            "required_fields": list(self.required_fields),
            "port": self.port,
            "tolerance": dict(self.tolerance) if self.tolerance is not None else None,
            "description": self.description,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OutputContract:
        port_raw = data.get("port")
        return cls(
            path_or_endpoint=str(data.get("path_or_endpoint", "")),
            schema_or_format=str(data.get("schema_or_format", "")),
            required_fields=_as_str_tuple(data.get("required_fields")),
            port=int(port_raw) if port_raw is not None else None,
            tolerance=_as_float_dict(data.get("tolerance")),
            description=str(data.get("description", "")),
        )


@dataclass(frozen=True)
class VerifierSpec:
    """TMAX Table 8 preset verifier specification bound to a target node."""

    kind: str  # exact_text | metric_threshold | adversarial_corpus | fuzz_equivalence | multi_protocol
    target_id: str
    params: dict[str, Any] = field(default_factory=dict)
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "target_id": self.target_id,
            "params": dict(self.params),
            "description": self.description,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> VerifierSpec:
        params = data.get("params")
        return cls(
            kind=str(data.get("kind", "")),
            target_id=str(data.get("target_id", "")),
            params=dict(params) if isinstance(params, dict) else {},
            description=str(data.get("description", "")),
        )


@dataclass(frozen=True)
class ReadonlyInputSpec:
    """Immutable raw input file whose SHA-256 digest is verified at test time."""

    container_path: str
    sha256: str = ""
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "container_path": self.container_path,
            "sha256": self.sha256,
            "description": self.description,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ReadonlyInputSpec:
        return cls(
            container_path=str(data.get("container_path", "")),
            sha256=str(data.get("sha256", "")),
            description=str(data.get("description", "")),
        )


@dataclass(frozen=True)
class EntityNode:
    """Vertex in the Directed Lock-Key Hypergraph V = V_K U V_S."""

    id: str
    node_kind: str  # knowledge_static | knowledge_derived | state
    title: str
    description: str
    provenance: tuple[ProvenanceAnchor, ...] = ()
    source_record_id: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    # knowledge_static fields
    carrier: CarrierSpan | None = None
    redactable: bool = False
    # knowledge_derived fields
    value_type: str = "structured"
    cardinality: int | None = None
    expected_value: Any = None
    value_literals: tuple[str, ...] = ()
    tolerance: dict[str, float] | None = None
    # state fields
    state_version: str = ""
    test_condition: TestCondition | None = None
    excludable: bool = False
    cleanup_paths: tuple[str, ...] = ()
    # optional target contract & TMAX preset verifier spec
    output_contract: OutputContract | None = None
    verifier_spec: VerifierSpec | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "node_kind": self.node_kind,
            "title": self.title,
            "description": self.description,
            "provenance": [p.to_dict() for p in self.provenance],
            "source_record_id": self.source_record_id,
            "metadata": dict(self.metadata),
            "carrier": self.carrier.to_dict() if self.carrier is not None else None,
            "redactable": bool(self.redactable),
            "value_type": self.value_type,
            "cardinality": self.cardinality,
            "expected_value": self.expected_value,
            "value_literals": list(self.value_literals),
            "tolerance": dict(self.tolerance) if self.tolerance is not None else None,
            "state_version": self.state_version,
            "test_condition": self.test_condition.to_dict() if self.test_condition is not None else None,
            "excludable": bool(self.excludable),
            "cleanup_paths": list(self.cleanup_paths),
            "output_contract": self.output_contract.to_dict() if self.output_contract is not None else None,
            "verifier_spec": self.verifier_spec.to_dict() if self.verifier_spec is not None else None,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> EntityNode:
        card_raw = data.get("cardinality")
        carrier_raw = data.get("carrier")
        tc_raw = data.get("test_condition")
        oc_raw = data.get("output_contract")
        vs_raw = data.get("verifier_spec")
        return cls(
            id=str(data.get("id", "")),
            node_kind=str(data.get("node_kind", "")),
            title=str(data.get("title", "")),
            description=str(data.get("description", "")),
            provenance=tuple(
                ProvenanceAnchor.from_dict(p)
                for p in (data.get("provenance") or ())
                if isinstance(p, dict)
            ),
            source_record_id=str(data.get("source_record_id", "")),
            metadata=dict(data.get("metadata") or {}),
            carrier=CarrierSpan.from_dict(carrier_raw) if isinstance(carrier_raw, dict) else None,
            redactable=bool(data.get("redactable", False)),
            value_type=str(data.get("value_type", "structured")),
            cardinality=int(card_raw) if card_raw is not None else None,
            expected_value=data.get("expected_value"),
            value_literals=_as_str_tuple(data.get("value_literals")),
            tolerance=_as_float_dict(data.get("tolerance")),
            state_version=str(data.get("state_version", "")),
            test_condition=TestCondition.from_dict(tc_raw) if isinstance(tc_raw, dict) else None,
            excludable=bool(data.get("excludable", False)),
            cleanup_paths=_as_str_tuple(data.get("cleanup_paths")),
            output_contract=OutputContract.from_dict(oc_raw) if isinstance(oc_raw, dict) else None,
            verifier_spec=VerifierSpec.from_dict(vs_raw) if isinstance(vs_raw, dict) else None,
        )


@dataclass(frozen=True)
class CapabilityHyperedge:
    """Directed capability hyperedge e = (T(e) -> H(e)) with single-bit cost in {0, 1}."""

    id: str
    title: str
    description: str
    tail: tuple[str, ...]
    head: tuple[str, ...]
    cost: int = 1  # strictly 0 (static direct read) or 1 (real capability step)
    reference_commands: tuple[str, ...] = ()
    req_artifacts: tuple[RequiredArtifact, ...] = ()
    provenance: tuple[ProvenanceAnchor, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "title": self.title,
            "description": self.description,
            "tail": list(self.tail),
            "head": list(self.head),
            "cost": int(self.cost),
            "reference_commands": list(self.reference_commands),
            "req_artifacts": [a.to_dict() for a in self.req_artifacts],
            "provenance": [p.to_dict() for p in self.provenance],
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CapabilityHyperedge:
        cost_raw = data.get("cost", 1)
        if isinstance(cost_raw, bool):
            cost_val = -1
        else:
            try:
                cost_val = int(cost_raw)
            except (TypeError, ValueError):
                cost_val = -1
        return cls(
            id=str(data.get("id", "")),
            title=str(data.get("title", "")),
            description=str(data.get("description", "")),
            tail=_as_str_tuple(data.get("tail")),
            head=_as_str_tuple(data.get("head")),
            cost=cost_val,
            reference_commands=_as_str_tuple(data.get("reference_commands")),
            req_artifacts=tuple(
                RequiredArtifact.from_dict(a)
                for a in (data.get("req_artifacts") or ())
                if isinstance(a, dict)
            ),
            provenance=tuple(
                ProvenanceAnchor.from_dict(p)
                for p in (data.get("provenance") or ())
                if isinstance(p, dict)
            ),
            metadata=dict(data.get("metadata") or {}),
        )


@dataclass(frozen=True)
class DirectedLockKeyHypergraph:
    """Full Directed Lock-Key Hypergraph H = (V, E) serialized as ``graph.json``."""

    graph_id: str
    seed_id: str
    pillar: str  # "se" | "paper"
    nodes: tuple[EntityNode, ...]
    hyperedges: tuple[CapabilityHyperedge, ...]
    v_raw: tuple[str, ...]
    readonly_inputs: tuple[ReadonlyInputSpec, ...] = ()
    source_metadata: dict[str, Any] = field(default_factory=dict)
    schema_version: str = SCHEMA_VERSION

    def node_map(self) -> dict[str, EntityNode]:
        return {n.id: n for n in self.nodes}

    def edge_map(self) -> dict[str, CapabilityHyperedge]:
        return {e.id: e for e in self.hyperedges}

    def incoming_edges(self, node_id: str) -> list[CapabilityHyperedge]:
        return [e for e in self.hyperedges if node_id in e.head]

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "graph_id": self.graph_id,
            "seed_id": self.seed_id,
            "pillar": self.pillar,
            "nodes": [n.to_dict() for n in self.nodes],
            "hyperedges": [e.to_dict() for e in self.hyperedges],
            "v_raw": list(self.v_raw),
            "readonly_inputs": [r.to_dict() for r in self.readonly_inputs],
            "source_metadata": dict(self.source_metadata),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DirectedLockKeyHypergraph:
        return cls(
            graph_id=str(data.get("graph_id", "")),
            seed_id=str(data.get("seed_id", "")),
            pillar=str(data.get("pillar", "")),
            nodes=tuple(
                EntityNode.from_dict(n)
                for n in (data.get("nodes") or ())
                if isinstance(n, dict)
            ),
            hyperedges=tuple(
                CapabilityHyperedge.from_dict(e)
                for e in (data.get("hyperedges") or ())
                if isinstance(e, dict)
            ),
            v_raw=_as_str_tuple(data.get("v_raw")),
            readonly_inputs=tuple(
                ReadonlyInputSpec.from_dict(r)
                for r in (data.get("readonly_inputs") or ())
                if isinstance(r, dict)
            ),
            source_metadata=dict(data.get("source_metadata") or {}),
            schema_version=str(data.get("schema_version", SCHEMA_VERSION)),
        )


@dataclass(frozen=True)
class RedactedCarrierEntry:
    """Explicit static carrier redaction instruction in ``RedactedCarriers``."""

    node_id: str
    path: str
    span_kind: str = "file"
    selector: str = ""
    literals_to_redact: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "path": self.path,
            "span_kind": self.span_kind,
            "selector": self.selector,
            "literals_to_redact": list(self.literals_to_redact),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RedactedCarrierEntry:
        return cls(
            node_id=str(data.get("node_id", "")),
            path=str(data.get("path", "")),
            span_kind=str(data.get("span_kind", "file")),
            selector=str(data.get("selector", "")),
            literals_to_redact=_as_str_tuple(data.get("literals_to_redact")),
        )


@dataclass(frozen=True)
class ContractEntry:
    """Explicit public acceptance contract entry in ``ContractManifest`` (no ground truth)."""

    target_id: str
    node_kind: str
    title: str
    path_or_endpoint: str
    schema_or_format: str
    required_fields: tuple[str, ...] = ()
    port: int | None = None
    tolerance: dict[str, float] | None = None
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_id": self.target_id,
            "node_kind": self.node_kind,
            "title": self.title,
            "path_or_endpoint": self.path_or_endpoint,
            "schema_or_format": self.schema_or_format,
            "required_fields": list(self.required_fields),
            "port": self.port,
            "tolerance": dict(self.tolerance) if self.tolerance is not None else None,
            "description": self.description,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ContractEntry:
        port_raw = data.get("port")
        return cls(
            target_id=str(data.get("target_id", "")),
            node_kind=str(data.get("node_kind", "")),
            title=str(data.get("title", "")),
            path_or_endpoint=str(data.get("path_or_endpoint", "")),
            schema_or_format=str(data.get("schema_or_format", "")),
            required_fields=_as_str_tuple(data.get("required_fields")),
            port=int(port_raw) if port_raw is not None else None,
            tolerance=_as_float_dict(data.get("tolerance")),
            description=str(data.get("description", "")),
        )


@dataclass(frozen=True)
class BlueprintCut:
    """Cut configuration validated by Stage 2 ``validate_blueprint`` (B1-B4)."""

    cut_id: str
    redacted_carriers: tuple[RedactedCarrierEntry, ...] = ()
    excluded_states: tuple[str, ...] = ()
    public_prompt_ids: tuple[str, ...] = ()
    sigma_pre: tuple[str, ...] = ()
    sigma_task: tuple[str, ...] = ()
    target_ids: tuple[str, ...] = ()
    required_state_locks: tuple[str, ...] = ()
    deployed_artifacts: tuple[str, ...] = ()
    contract_manifest: tuple[ContractEntry, ...] = ()
    verifier_specs: tuple[VerifierSpec, ...] = ()
    min_depth: int = 1
    min_state_locks: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "cut_id": self.cut_id,
            "redacted_carriers": [r.to_dict() for r in self.redacted_carriers],
            "excluded_states": list(self.excluded_states),
            "public_prompt_ids": list(self.public_prompt_ids),
            "sigma_pre": list(self.sigma_pre),
            "sigma_task": list(self.sigma_task),
            "target_ids": list(self.target_ids),
            "required_state_locks": list(self.required_state_locks),
            "deployed_artifacts": list(self.deployed_artifacts),
            "contract_manifest": [c.to_dict() for c in self.contract_manifest],
            "verifier_specs": [v.to_dict() for v in self.verifier_specs],
            "min_depth": int(self.min_depth),
            "min_state_locks": int(self.min_state_locks),
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BlueprintCut:
        return cls(
            cut_id=str(data.get("cut_id", "")),
            redacted_carriers=tuple(
                RedactedCarrierEntry.from_dict(r)
                for r in (data.get("redacted_carriers") or ())
                if isinstance(r, dict)
            ),
            excluded_states=_as_str_tuple(data.get("excluded_states")),
            public_prompt_ids=_as_str_tuple(data.get("public_prompt_ids")),
            sigma_pre=_as_str_tuple(data.get("sigma_pre")),
            sigma_task=_as_str_tuple(data.get("sigma_task")),
            target_ids=_as_str_tuple(data.get("target_ids")),
            required_state_locks=_as_str_tuple(data.get("required_state_locks")),
            deployed_artifacts=_as_str_tuple(data.get("deployed_artifacts")),
            contract_manifest=tuple(
                ContractEntry.from_dict(c)
                for c in (data.get("contract_manifest") or ())
                if isinstance(c, dict)
            ),
            verifier_specs=tuple(
                VerifierSpec.from_dict(v)
                for v in (data.get("verifier_specs") or ())
                if isinstance(v, dict)
            ),
            min_depth=int(data.get("min_depth", 1)),
            min_state_locks=int(data.get("min_state_locks", 0)),
            metadata=dict(data.get("metadata") or {}),
        )


@dataclass(frozen=True)
class DifficultyProfile:
    """Orthogonal 3D intrinsic difficulty profile plus separate cut-knob provenance.

    Intrinsic dimensions (combined into ``composite_difficulty``):
      - ``state_lock_count + knowledge_lock_count``: total effective work locks (S + K, smooth saturation).
      - ``min_critical_depth``: serial capability depth after applying the cut (D_min, smooth saturation).
      - ``topology_tier`` / ``topology_label``: structural coupling tier (1..4).

    Cut provenance (recorded independently; NOT included in composite_difficulty):
      - ``clue_opacity``, ``public_static_ratio`` (clue hiding is enforced as a fixed sampler policy)
      - ``sigma_pre_len``, ``target_truncation_ratio``
    """

    min_critical_depth: int
    topology_tier: int  # 1..4
    topology_label: str  # chain | in_hypertree | diamond_hyper_dag | coupled_multi_target_hyper_dag
    sigma_pre_len: int
    public_static_ratio: float
    target_truncation_ratio: float
    state_lock_count: int
    knowledge_lock_count: int
    composite_difficulty: float
    clue_opacity: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_critical_depth": self.min_critical_depth,
            "topology_tier": self.topology_tier,
            "topology_label": self.topology_label,
            "clue_opacity": round(self.clue_opacity, 4),
            "sigma_pre_len": self.sigma_pre_len,
            "public_static_ratio": round(self.public_static_ratio, 4),
            "target_truncation_ratio": round(self.target_truncation_ratio, 4),
            "state_lock_count": self.state_lock_count,
            "knowledge_lock_count": self.knowledge_lock_count,
            "composite_difficulty": round(self.composite_difficulty, 4),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DifficultyProfile:
        public_static_ratio = float(data.get("public_static_ratio", 0.0))
        if data.get("clue_opacity") is not None:
            clue_opacity = float(data["clue_opacity"])
        elif "public_static_ratio" in data:
            clue_opacity = max(0.0, min(1.0, 1.0 - public_static_ratio))
        else:
            clue_opacity = 0.0
        return cls(
            min_critical_depth=int(data.get("min_critical_depth", 0)),
            topology_tier=int(data.get("topology_tier", 1)),
            topology_label=str(data.get("topology_label", "chain")),
            sigma_pre_len=int(data.get("sigma_pre_len", 0)),
            public_static_ratio=public_static_ratio,
            target_truncation_ratio=float(data.get("target_truncation_ratio", 1.0)),
            state_lock_count=int(data.get("state_lock_count", 0)),
            knowledge_lock_count=int(data.get("knowledge_lock_count", 0)),
            composite_difficulty=float(data.get("composite_difficulty", 0.0)),
            clue_opacity=clue_opacity,
        )


@dataclass(frozen=True)
class Diagnostic:
    """Single deterministic static check diagnostic."""

    code: str
    check_name: str  # G1 | G2 | B1 | B2 | B3 | B4
    severity: str  # error | warning | info
    message: str
    node_ids: tuple[str, ...] = ()
    edge_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "check_name": self.check_name,
            "severity": self.severity,
            "message": self.message,
            "node_ids": list(self.node_ids),
            "edge_ids": list(self.edge_ids),
        }


@dataclass(frozen=True)
class ValidationReport:
    """Output of Stage 1 ``validate_graph`` (G1-G2) or Stage 2 ``validate_blueprint`` (B1-B4)."""

    ok: bool
    diagnostics: tuple[Diagnostic, ...] = ()
    difficulty_profile: DifficultyProfile | None = None
    derived_sets: dict[str, Any] = field(default_factory=dict)
    summary: dict[str, Any] = field(default_factory=dict)

    @property
    def errors(self) -> tuple[Diagnostic, ...]:
        return tuple(d for d in self.diagnostics if d.severity == "error")

    def format_feedback(self, max_chars: int = 8192) -> str:
        lines = [f"ok={self.ok} errors={len(self.errors)} diagnostics={len(self.diagnostics)}"]
        for d in self.diagnostics:
            ctx_parts: list[str] = []
            if d.node_ids:
                ctx_parts.append(f"nodes={','.join(d.node_ids)}")
            if d.edge_ids:
                ctx_parts.append(f"edges={','.join(d.edge_ids)}")
            ctx = f" ({'; '.join(ctx_parts)})" if ctx_parts else ""
            lines.append(f"[{d.severity.upper()}] {d.check_name} {d.code}: {d.message}{ctx}")
        text = "\n".join(lines)
        if len(text) > max_chars:
            return text[: max_chars - 24] + "\n...(truncated)..."
        return text

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "diagnostics": [d.to_dict() for d in self.diagnostics],
            "difficulty_profile": self.difficulty_profile.to_dict() if self.difficulty_profile is not None else None,
            "derived_sets": dict(self.derived_sets),
            "summary": dict(self.summary),
        }
