"""Unified Level-1 Corpus Macro-Graph construction, adaptive bundle sampling, and Part B pool curation.

Implements the first level of typedgraph2env's unified Two-Level Graph architecture:
  - Level 1 (Macro-Graph): Extracts typed technical/computational anchors (`stack`, `carrier`,
    `operator`, `explicit_link`) across a closed raw seed pool, builds an IDF-weighted
    corpus anchor graph, and samples connected multi-record bundles via a single pillar-agnostic
    affinity + capacity-budget objective (naturally yielding 2-4 coupled posts on short SE records
    and 1-2 methodologically coupled workspaces on Paper records).
  - Level 2 (Micro-Graph): Step 1 `graph_construction` parses each sampled bundle into a fine-grained
    `DirectedLockKeyHypergraph` (`V_K U V_S x CapabilityHyperedge`) for Step 2 cut sampling.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from typedgraph2env.runtime import (
    attach_nfs_paths_to_manifest_entries,
    atomic_write_json,
    utc_now_iso,
)

DEFAULT_PART_B_MANIFEST_NAME = "part_b_manifest_v2_disjoint396.jsonl"
DEFAULT_PART_B_MACRO_GRAPH_NAME = "macro_graph_v2.json"
DEFAULT_PART_B_REPORT_NAME = "pool_report_v2.json"
DEFAULT_PART_B_MANIFEST_PATH = (
    Path(__file__).resolve().parents[2] / "data" / "part_b_pool" / DEFAULT_PART_B_MANIFEST_NAME
)

STRATUM_CANONICAL_MAP: dict[str, str] = {
    "数理": "math-physics",
    "math-physics": "math-physics",
    "信息": "information",
    "information": "information",
    "地球": "earth",
    "earth": "earth",
    "生命": "life-science",
    "life-science": "life-science",
    "材料": "materials",
    "materials": "materials",
    "化学": "chemistry",
    "chemistry": "chemistry",
    "工程": "engineering",
    "engineering": "engineering",
    "医学": "medicine",
    "medicine": "medicine",
}

_SE_GENERIC_STOP_TAGS: frozenset[str] = frozenset({
    "linux",
    "ubuntu",
    "debian",
    "centos",
    "fedora",
    "arch-linux",
    "unix",
    "command-line",
    "bash",
    "shell",
    "shell-script",
    "shell-scripting",
    "sh",
    "terminal",
    "console",
    "12.04",
    "14.04",
    "16.04",
    "18.04",
    "20.04",
    "22.04",
    "24.04",
    "server",
    "system-installation",
    "software-recommendation",
})

_STACK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (name, re.compile(pat, re.IGNORECASE))
    for name, pat in (
        ("nginx", r"\bnginx\b|/etc/nginx"),
        ("apache", r"\bapache2?\b|\bhttpd\b|/etc/apache2"),
        ("postgresql", r"\bpostgres(?:ql)?\b|\bpsql\b|\bpg_hba\b|\bpg_dump\b"),
        ("mysql", r"\bmysql\b|\bmariadb\b|\bmysqldump\b"),
        ("redis", r"\bredis(?:-server|-cli)?\b"),
        ("sqlite", r"\bsqlite3?\b"),
        ("docker", r"\bdocker(?:-compose)?\b|\bDockerfile\b|\bcontainerd\b"),
        ("ssh", r"\bssh(?:d|-keygen|-agent)?\b|\bauthorized_keys\b|/etc/ssh"),
        ("openssl_tls", r"\bopenssl\b|\bx509\b|\.pem\b|\.crt\b|\btls\b|\bssl\b|\bca-certificates\b"),
        ("apt_dpkg", r"\bapt(?:-get|-cache|-key)?\b|\bdpkg\b|/var/lib/dpkg|/etc/apt"),
        ("cron_timer", r"\bcron(?:tab)?\b|/etc/cron|\banacron\b|\batd\b"),
        ("git", r"\bgit\b|\.git\b"),
        ("c_cpp_make", r"\bgcc\b|\bg\+\+\b|\bclang\b|\bcmake\b|\b(?:GNU)?Makefile\b|\bmake\s+(?:install|all|clean|test|check|-j|-f|-C)\b|\bldconfig\b"),
        ("python_sci", r"\bnumpy\b|\bscipy\b|\bpandas\b|\bsklearn\b|\bscikit-learn\b|\bstatsmodels\b|\bpython3?\b|\bpytest\b"),
        ("r_stats", r"\blibrary\([A-Za-z0-9_.]+\)|\bRscript\b|\bggplot2?\b|\blme4\b|\bvegan\b|\.rdata\b"),
        ("matlab_octave", r"\bmatlab\b|\boctave\b|\.mat\b"),
        ("iptables_net", r"\biptables\b|\bnftables\b|\bufw\b|\bip\s+(?:route|addr|link)\b|\bnetstat\b|\bss\s+-[tulpna]+|\bdnsmasq\b|\bbind9?\b|/etc/hosts"),
        ("daemon_proc", r"\bsupervisord?\b|\bdaemon\b|\bsystemctl\b|\bservice\s+[a-z0-9_.-]+\s+(?:start|stop|restart|reload|status)\b|\bfuser\b|\blsof\b|\bprocps\b|\bps\s+aux\b"),
        ("tar_rsync_fs", r"\btar\b|\brsync\b|\bgzip\b|\bzstd\b|\bdd\s+(?:if|of)=|\bmount\b|\bfstab\b|\blvm\b|\bfind\s+(?:/|\.|~|-[A-Za-z])|\bfind\b[^.\n]{0,40}\s-(?:name|iname|type|exec|maxdepth|mtime|size)\b"),
        ("awk_sed_jq", r"\bawk\b|\bsed\b|\bjq\b|\bxargs\b|\bgrep\b|\bcut\s+-[dfc]|\bsort\s+-[nrkuf]|\|\s*sort\b|\btr\s+(?:-[dcs]|['\"])|\|\s*tr\b"),
        ("perl_text", r"\bperl\b|\bregex\b|\bpcre\b"),
        ("users_pam_acl", r"\bsudo(?:ers)?\b|\buseradd\b|\busermod\b|\bchown\b|\bchmod\b|\bsetfacl\b|\bpam_[a-z0-9_]+|/etc/pam\.d|/etc/passwd"),
        ("java_jvm", r"\bjava\b|\bmaven\b|\bgradle\b|\bhadoop\b|\bhive\b|\bjar\b"),
    )
)

_CARRIER_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (name, re.compile(pat, re.IGNORECASE))
    for name, pat in (
        ("etc_service_conf", r"/etc/[a-zA-Z0-9_.-]+|\.conf\b|\.ini\b|\.cfg\b"),
        ("tabular_csv_tsv", r"\.csv\b|\.tsv\b|\bcomma[- ]separated\b|\bdelimiter\b"),
        ("spreadsheet_xlsx", r"\.xlsx?\b|\bspreadsheet\b|\bworkbook\b"),
        ("structured_json_yaml", r"\.json\b|\.ya?ml\b|\.toml\b|\.xml\b"),
        ("port_http_tcp", r"\bhttps?://(?:localhost|127\.0\.0\.1|0\.0\.0\.0|\[::1\]|(?:\d{1,3}\.){3}\d{1,3})(?::\d{2,5})?|\blocalhost:\d{2,5}\b|\b127\.0\.0\.1:\d{2,5}\b|\b(?:listen|port)\s+\d{2,5}\b"),
        ("sql_db_state", r"\bSELECT\s+.+\s+FROM\b|\.sqlite\b|\.db\b|\bpg_hba\b"),
        ("archive_package", r"\.deb\b|\.whl\b|\.tar(?:\.gz|\.zst|\.bz2)?\b|\.zip\b"),
        ("log_lock_pid", r"/var/log/|\.log\b|\.pid\b|\block-frontend\b|\.lock\b|/var/lock/|\bflock\b|/var/lib/"),
    )
)

_OPERATOR_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (name, re.compile(pat, re.IGNORECASE))
    for name, pat in (
        ("daemon_lifecycle", r"\bdaemon\b|\breload\b|\brestart\b|\blisten\b|\bupstream\b|\bworker\b"),
        ("network_routing_proxy", r"\breverse\s+proxy\b|\bproxy_pass\b|\biptables\b|\bnftables\b|\bip\s+route\b|\brouting\s+table\b|\bfirewall\b|\bsocket\b|\bdns\b|\btls\b"),
        ("auth_cert_perm", r"\bchmod\b|\bchown\b|\bsudoers\b|\bcertificate\b|\bx509\b|\bpermission\b|\bacl\b"),
        ("pkg_dependency_build", r"\bcompile\b|\bcmake\b|\b(?:GNU)?Makefile\b|\bmake\s+(?:install|all|clean|-j|-f)\b|\bdpkg\b|\bapt\b|\bpip\b|\bdependenc"),
        ("forensics_log_diag", r"\blsof\b|\bfuser\b|\bstrace\b|\btraceback\b|\bcorrupt\b|\bdiagnos"),
        ("filesystem_archive_ops", r"\bbackup\b|\brestore\b|\brsync\b|\btar\b|\bmount\b|\bpartition\b|\bdisk\b"),
        ("etl_schema_cleaning", r"\b(?:data\s+clean|clean(?:ing|ed)?\s+(?:data|csv|table|dataset)|schema\b|etl\b|parse\s+(?:csv|json|xml|yaml|log|file)|merge\s+(?:csv|table|dataframe|data)|missing\s+values?\b|normaliz(?:e|ation)|resampl(?:e|ing)|imput(?:e|ation)|deduplicat)"),
        ("regression_glm_fit", r"\bregression\b|\bols\b|\bglm\b|\blogistic\b|\blasso\b|\bcorrelation\b|\br-?squared\b"),
        ("hypothesis_anova_stat", r"\bp-value\b|\banova\b|\bt-test\b|\bmann-whitney\b|\bchi-square\b|\bconfidence\s+interval\b|\bwilcoxon\b"),
        ("timeseries_spectral", r"\btime[- ]series\b|\bfourier\b|\bfft\b|\bwavelet\b|\barima\b|\bseasonal\b|\bspectrum\b"),
        ("simulation_montecarlo", r"\bmonte\s*carlo\b|\bbootstrap\b|\bsimulat\b|\bstochastic\b|\bode\b|\bpde\b|\bmarkov\b"),
        ("ml_clustering_opt", r"\b(?:classif(?:y|ier|ication)|cluster(?:ing)?|pca\b|eigen(?:value|vector)|gradient\s+descent|optimiz(?:e|ation|er)|k-means|random\s+forest|neural\s+network)\b"),
    )
)

_DESKTOP_GUI_ONLY_RE = re.compile(
    r"\b(unity3d|gnome-terminal|gnome-shell|xorg|xfce|kde|plasma|wayland|compiz|nautilus|"
    r"empathy|libreoffice|firefox|chromium|pulseaudio|alsa|bluetooth|wallpaper|mouse-cursor)\b",
    re.IGNORECASE,
)

_DOI_EXTRACT_RE = re.compile(r"\b10\.\d{4,9}/[-._;()/:A-Za-z0-9]+\b")


@dataclass(frozen=True)
class MacroGraphConfig:
    """Hyperparameters for the unified pillar-agnostic Level-1 Macro-Graph & bundle sampler."""

    edge_min_affinity: float = 0.20
    base_affinity_threshold: float = 0.30
    size_threshold_step: float = 0.08
    max_bundle_records: int = 4
    max_bundle_text_bytes: int = 115 * 1024
    max_bundle_total_bytes: int = 8 * 1024 * 1024
    disjoint_bundles: bool = True
    max_neighbor_reuse: int = 3
    stack_weight: float = 0.45
    carrier_weight: float = 0.20
    operator_weight: float = 0.25
    explicit_link_bonus: float = 0.40
    operator_complement_bonus: float = 0.22
    new_operator_gain_weight: float = 0.06
    reuse_penalty_weight: float = 0.04

    def threshold_for_step(self, current_bundle_size: int) -> float:
        """Progressive cohesion gate tau(|B|) = tau_0 + delta * (|B| - 1)."""
        return self.base_affinity_threshold + self.size_threshold_step * max(0, current_bundle_size - 1)

    def to_dict(self) -> dict[str, Any]:
        return {
            "edge_min_affinity": self.edge_min_affinity,
            "base_affinity_threshold": self.base_affinity_threshold,
            "size_threshold_step": self.size_threshold_step,
            "max_bundle_records": self.max_bundle_records,
            "max_bundle_text_bytes": self.max_bundle_text_bytes,
            "max_bundle_total_bytes": self.max_bundle_total_bytes,
            "disjoint_bundles": self.disjoint_bundles,
            "max_neighbor_reuse": self.max_neighbor_reuse,
            "stack_weight": self.stack_weight,
            "carrier_weight": self.carrier_weight,
            "operator_weight": self.operator_weight,
            "explicit_link_bonus": self.explicit_link_bonus,
            "operator_complement_bonus": self.operator_complement_bonus,
            "new_operator_gain_weight": self.new_operator_gain_weight,
            "reuse_penalty_weight": self.reuse_penalty_weight,
        }


@dataclass(frozen=True)
class MacroSeedNode:
    """Single atomic raw seed node in the Level-1 Corpus Macro-Graph."""

    seed_id: str
    pillar: str
    source: str
    seed_dir: str
    domain_group: str
    title: str
    stacks: tuple[str, ...]
    carriers: tuple[str, ...]
    operators: tuple[str, ...]
    explicit_links: tuple[str, ...]
    text_bytes: int
    total_bytes: int
    file_count: int
    headless_compatible: bool = True
    wave_order: int = 0
    extra_meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed_id": self.seed_id,
            "pillar": self.pillar,
            "source": self.source,
            "seed_dir": self.seed_dir,
            "domain_group": self.domain_group,
            "title": self.title,
            "stacks": list(self.stacks),
            "carriers": list(self.carriers),
            "operators": list(self.operators),
            "explicit_links": list(self.explicit_links),
            "text_bytes": self.text_bytes,
            "total_bytes": self.total_bytes,
            "file_count": self.file_count,
            "headless_compatible": self.headless_compatible,
            "wave_order": self.wave_order,
            "extra_meta": dict(self.extra_meta),
        }


@dataclass(frozen=True)
class MacroEdge:
    """Undirected typed affinity edge in the Level-1 Corpus Macro-Graph."""

    source_id: str
    target_id: str
    domain_group: str
    affinity: float
    shared_stacks: tuple[str, ...]
    shared_carriers: tuple[str, ...]
    shared_operators: tuple[str, ...]
    complementary_operators: tuple[str, ...]
    explicit_link: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "target_id": self.target_id,
            "domain_group": self.domain_group,
            "affinity": round(self.affinity, 4),
            "shared_stacks": list(self.shared_stacks),
            "shared_carriers": list(self.shared_carriers),
            "shared_operators": list(self.shared_operators),
            "complementary_operators": list(self.complementary_operators),
            "explicit_link": self.explicit_link,
        }


@dataclass(frozen=True)
class BundleMemberSpec:
    """Member record inside a sampled Level-1 seed bundle."""

    seed_id: str
    pillar: str
    source: str
    seed_dir: str
    role: str  # "focal" | "coupled_neighbor"
    title: str
    affinity_to_bundle: float
    shared_stacks: tuple[str, ...] = ()
    shared_carriers: tuple[str, ...] = ()
    shared_operators: tuple[str, ...] = ()
    text_bytes: int = 0
    total_bytes: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed_id": self.seed_id,
            "pillar": self.pillar,
            "source": self.source,
            "seed_dir": self.seed_dir,
            "role": self.role,
            "title": self.title,
            "affinity_to_bundle": round(self.affinity_to_bundle, 4),
            "shared_stacks": list(self.shared_stacks),
            "shared_carriers": list(self.shared_carriers),
            "shared_operators": list(self.shared_operators),
            "text_bytes": self.text_bytes,
            "total_bytes": self.total_bytes,
        }


@dataclass(frozen=True)
class SeedBundleSpec:
    """Connected multi-record (or self-contained single-record) bundle sampled from Level-1 Macro-Graph."""

    bundle_id: str
    focal_seed_id: str
    pillar: str
    domain_group: str
    focal_seed_dir: str
    members: tuple[BundleMemberSpec, ...]
    macro_edges: tuple[MacroEdge, ...]
    total_text_bytes: int
    total_workspace_bytes: int
    wave_order: int = 0

    @property
    def bundle_size(self) -> int:
        return len(self.members)

    def to_bundle_graph_payload(self) -> dict[str, Any]:
        """Worker-visible Level-1 macro-graph summary staged at `inbox/seed/bundle_graph.json`."""
        member_entries: list[dict[str, Any]] = []
        for idx, m in enumerate(self.members):
            safe_slug = _safe_member_slug(m.seed_id)
            if idx == 0:
                staged_prefix = "."
            elif self.pillar == "se":
                staged_prefix = f"coupled_post_{idx}_{safe_slug}.json"
            else:
                staged_prefix = f"coupled_papers/{safe_slug}"
            member_entries.append({
                "member_index": idx,
                "seed_id": m.seed_id,
                "role": m.role,
                "source": m.source,
                "title": m.title,
                "staged_path": staged_prefix,
                "shared_stacks": list(m.shared_stacks),
                "shared_carriers": list(m.shared_carriers),
                "shared_operators": list(m.shared_operators),
                "affinity_to_bundle": round(m.affinity_to_bundle, 4),
            })
        return {
            "schema_version": "1.0",
            "bundle_id": self.bundle_id,
            "focal_seed_id": self.focal_seed_id,
            "pillar": self.pillar,
            "domain_group": self.domain_group,
            "bundle_size": self.bundle_size,
            "members": member_entries,
            "macro_edges": [e.to_dict() for e in self.macro_edges],
        }

    def to_manifest_entry(self, *, base_raw: dict[str, Any] | None = None) -> dict[str, Any]:
        raw = dict(base_raw or {})
        raw.update({
            "seed_id": self.focal_seed_id,
            "bundle_id": self.bundle_id,
            "pillar": self.pillar,
            "seed_dir": self.focal_seed_dir,
            "domain_group": self.domain_group,
            "bundle_size": self.bundle_size,
            "wave_order": self.wave_order,
            "total_text_bytes": self.total_text_bytes,
            "total_workspace_bytes": self.total_workspace_bytes,
            "member_seeds": [m.to_dict() for m in self.members],
            "macro_edges": [e.to_dict() for e in self.macro_edges],
        })
        return raw


@dataclass(frozen=True)
class CorpusMacroGraph:
    """Complete Level-1 Corpus Macro-Graph over a closed seed pool."""

    nodes: tuple[MacroSeedNode, ...]
    edges: tuple[MacroEdge, ...]
    idf_weights: dict[str, float]
    config: MacroGraphConfig

    def summary(self) -> dict[str, Any]:
        deg: Counter[str] = Counter()
        for e in self.edges:
            deg[e.source_id] += 1
            deg[e.target_id] += 1
        by_pillar = Counter(n.pillar for n in self.nodes)
        conn_by_pillar = Counter(n.pillar for n in self.nodes if deg[n.seed_id] > 0)
        return {
            "num_nodes": len(self.nodes),
            "num_edges": len(self.edges),
            "nodes_by_pillar": dict(by_pillar),
            "connected_nodes_by_pillar": dict(conn_by_pillar),
            "domain_groups": dict(Counter(n.domain_group for n in self.nodes)),
            "headless_compatible_count": sum(1 for n in self.nodes if n.headless_compatible),
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": "1.0",
            "config": self.config.to_dict(),
            "summary": self.summary(),
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
        }


def _safe_member_slug(seed_id: str) -> str:
    cleaned = "".join(c if c.isalnum() or c in "._-" else "_" for c in str(seed_id))
    return cleaned[:64] or "member"


def normalize_paper_stratum(raw_stratum: str) -> str:
    s = str(raw_stratum or "").strip()
    if not s:
        return "general"
    return STRATUM_CANONICAL_MAP.get(s, STRATUM_CANONICAL_MAP.get(s.lower(), s.lower()))


_SE_DOMAIN_RULES: tuple[tuple[str, frozenset[str], frozenset[str], str | None], ...] = (
    (
        "se:web_proxy_tls",
        frozenset({"nginx", "apache", "openssl_tls"}),
        frozenset({"nginx", "apache", "apache2", "httpd", "ssl", "tls", "https", "openssl", "reverse-proxy", "haproxy", "caddy", "proxy"}),
        None,
    ),
    (
        "se:database",
        frozenset({"postgresql", "mysql", "redis", "sqlite"}),
        frozenset({"postgresql", "postgres", "mysql", "mariadb", "redis", "sqlite", "sqlite3", "mongodb", "database", "sql"}),
        None,
    ),
    (
        "se:containers_virtualization",
        frozenset({"docker"}),
        frozenset({"docker", "docker-compose", "kubernetes", "containers", "lxc", "kvm", "qemu", "virtualization"}),
        None,
    ),
    (
        "se:networking_dns_fw",
        frozenset({"iptables_net", "ssh"}),
        frozenset({"networking", "dns", "domain-name-system", "bind", "firewall", "iptables", "nftables", "ufw", "ssh", "sshd", "routing", "vpn", "tcp", "dhcp"}),
        "network configuration",
    ),
    (
        "se:pkg_apt_dpkg",
        frozenset({"apt_dpkg"}),
        frozenset({"apt", "dpkg", "package-management", "rpm", "yum", "dnf", "deb"}),
        None,
    ),
    (
        "se:build_toolchain_vcs",
        frozenset({"c_cpp_make", "git", "java_jvm", "python_sci"}),
        frozenset({"git", "gcc", "g++", "clang", "cmake", "makefile", "compilation", "linker", "build", "python", "java", "maven", "gradle"}),
        "software engineering",
    ),
    (
        "se:users_auth_acl",
        frozenset({"users_pam_acl"}),
        frozenset({"permissions", "sudo", "sudoers", "acl", "pam", "selinux", "apparmor", "chown", "chmod", "users", "groups"}),
        None,
    ),
    (
        "se:daemons_scheduling",
        frozenset({"daemon_proc", "cron_timer"}),
        frozenset({"systemd", "cron", "crontab", "init", "daemon", "services", "supervisord", "process", "signals"}),
        None,
    ),
    (
        "se:storage_fs_archive",
        frozenset({"tar_rsync_fs"}),
        frozenset({"filesystems", "mount", "fstab", "lvm", "raid", "disk", "partitioning", "backup", "rsync", "tar", "ext4", "zfs", "btrfs", "file-copy", "cp", "mv", "rename"}),
        None,
    ),
    (
        "se:text_shell_scripting",
        frozenset({"awk_sed_jq", "perl_text"}),
        frozenset({"awk", "sed", "grep", "jq", "perl", "regex", "text-processing", "parsing"}),
        None,
    ),
)


def classify_se_domain_group(
    stacks: set[str],
    operators: set[str],
    tags: list[str],
    category: str,
    seed_id: str,
) -> str:
    """Assign a fine-grained subsystem domain group for an SE seed (no coarse catch-all pool)."""
    tag_set = {str(t).strip().lower() for t in tags if str(t).strip()}
    cat_low = str(category or "").strip().lower()
    _ = operators
    for group_name, rule_stacks, rule_tags, rule_cat in _SE_DOMAIN_RULES:
        if (stacks & rule_stacks) or (tag_set & rule_tags) or (rule_cat and cat_low == rule_cat):
            return group_name
    non_stop_tags = sorted(t for t in tag_set if t not in _SE_GENERIC_STOP_TAGS and len(t) >= 2)
    if non_stop_tags:
        return f"se:topic:{non_stop_tags[0]}"
    return f"se:isolated:{seed_id}"


def extract_macro_seed_node(
    entry: dict[str, Any],
    *,
    wave_order: int = 0,
) -> MacroSeedNode:
    """Deterministically extract 4D typed anchors and payload sizes from an SE or Paper seed directory."""
    raw = entry.get("raw") if isinstance(entry.get("raw"), dict) else entry
    seed_dir = Path(str(entry.get("seed_dir") or raw.get("seed_folder") or raw.get("seed_dir") or "")).resolve()
    source = str(entry.get("source") or raw.get("source") or "").strip()
    raw_pillar = str(entry.get("pillar") or raw.get("pillar") or "").strip().lower()
    if raw_pillar in {"se", "paper"}:
        pillar = raw_pillar
    elif source == "paper_seeds" or (seed_dir / "markdown.md").is_file() or (seed_dir / "metadata.json").is_file():
        pillar = "paper"
    else:
        pillar = "se"

    raw_id = str(entry.get("seed_id") or raw.get("task_id") or seed_dir.name).strip()
    if pillar == "se" and source and not raw_id.startswith(f"{source}--") and not raw_id.startswith(f"{source}_"):
        seed_id = f"{source}--{raw_id}"
    else:
        seed_id = raw_id

    stacks: set[str] = set()
    carriers: set[str] = set()
    operators: set[str] = set()
    explicit_links: set[str] = set()
    title = str(entry.get("title") or raw.get("title") or "").strip()
    text_chunks: list[str] = []
    text_bytes = 0
    total_bytes = 0
    file_count = 0
    headless_compatible = True
    se_tags: list[str] = []
    se_category = str(entry.get("category") or raw.get("category") or "").strip()
    domain_group = ""

    if pillar == "se":
        main_path = seed_dir / "main.json"
        main_data: dict[str, Any] = {}
        if main_path.is_file():
            main_data = json.loads(main_path.read_text(encoding="utf-8", errors="replace"))
        if not title:
            title = str(main_data.get("title") or "")
        eff_source = str(main_data.get("source") or source or "se")
        qid = main_data.get("question_id")
        if qid is not None:
            explicit_links.add(f"{eff_source}:qid:{qid}")
        for lqid in main_data.get("linked_question_ids") or ():
            explicit_links.add(f"{eff_source}:qid:{lqid}")

        raw_tags = main_data.get("tags") or ()
        if isinstance(raw_tags, str):
            tag_list = [t.strip().lower() for t in raw_tags.split(",") if t.strip()]
        else:
            tag_list = [str(t).strip().lower() for t in raw_tags if str(t).strip()]
        se_tags = tag_list
        for tag in tag_list:
            if tag not in _SE_GENERIC_STOP_TAGS and len(tag) >= 2:
                stacks.add(f"tag:{tag}")

        q_txt = str(main_data.get("question_body_text") or "")
        ans_obj = main_data.get("accepted_answer")
        a_txt = str(ans_obj.get("body_text") or "") if isinstance(ans_obj, dict) else ""
        text_chunks.extend([title, " ".join(tag_list), q_txt, a_txt])
        text_bytes += len((title + "\n" + q_txt + "\n" + a_txt).encode("utf-8", errors="replace"))

        json_files = sorted(seed_dir.glob("*.json"))
        file_count = len(json_files)
        for jf in json_files:
            if jf.is_file():
                total_bytes += jf.stat().st_size
                if jf.name.startswith("related_"):
                    try:
                        rdata = json.loads(jf.read_text(encoding="utf-8", errors="replace"))
                    except Exception:
                        continue
                    rqid = rdata.get("question_id")
                    if rqid is not None:
                        explicit_links.add(f"{eff_source}:qid:{rqid}")
                    rt = str(rdata.get("title") or "")
                    rq = str(rdata.get("question_body_text") or "")
                    ra_obj = rdata.get("accepted_answer")
                    ra = str(ra_obj.get("body_text") or "") if isinstance(ra_obj, dict) else ""
                    text_chunks.extend([rt, rq, ra])
                    text_bytes += len((rt + "\n" + rq + "\n" + ra).encode("utf-8", errors="replace"))

        header_probe = f"{title} {' '.join(tag_list)}"
        if _DESKTOP_GUI_ONLY_RE.search(header_probe):
            headless_compatible = False
    else:
        meta_path = seed_dir / "metadata.json"
        meta_data: dict[str, Any] = {}
        if meta_path.is_file():
            try:
                meta_data = json.loads(meta_path.read_text(encoding="utf-8", errors="replace"))
            except Exception:
                meta_data = {}
        sel = meta_data.get("selection") if isinstance(meta_data.get("selection"), dict) else {}
        raw_stratum = str(
            raw.get("stratum")
            or sel.get("level1")
            or sel.get("category")
            or meta_data.get("category")
            or "general"
        )
        domain_group = f"paper:{normalize_paper_stratum(raw_stratum)}"
        if not title:
            title = str(meta_data.get("title") or sel.get("title") or seed_dir.name)
        doi = str(meta_data.get("doi") or sel.get("doi") or "").strip().lower()
        if doi:
            explicit_links.add(f"doi:{doi}")

        tier = str(raw.get("tier") or sel.get("tier") or "").strip()
        if tier == "tier1_code_data":
            operators.add("code_execution_repro")

        md_path = seed_dir / "markdown.md"
        if md_path.is_file():
            md_txt = md_path.read_text(encoding="utf-8", errors="replace")
            text_bytes += len(md_txt.encode("utf-8", errors="replace"))
            text_chunks.append(md_txt[:48000])
            for cited_doi in _DOI_EXTRACT_RE.findall(md_txt[:48000]):
                norm_cited = cited_doi.rstrip(".,;)").lower()
                if norm_cited and norm_cited != doi:
                    explicit_links.add(f"doi:{norm_cited}")

        all_files = [f for f in sorted(seed_dir.rglob("*")) if f.is_file() and not f.is_symlink()]
        file_count = len(all_files)
        for f in all_files:
            sz = f.stat().st_size
            total_bytes += sz
            suf = f.suffix.lower()
            if suf in {".csv", ".tsv"}:
                carriers.add("tabular_csv_tsv")
            elif suf in {".xlsx", ".xls"}:
                carriers.add("spreadsheet_xlsx")
            elif suf in {".json", ".yaml", ".yml", ".toml"} and f.name not in {"metadata.json", "asset_manifest.json", "content_list.json"}:
                carriers.add("structured_json_yaml")
            elif suf in {".r", ".rdata", ".rds"}:
                stacks.add("r_stats")
                carriers.add("rdata_workspace")
            elif suf in {".py", ".ipynb"}:
                stacks.add("python_sci")
                carriers.add("code_script_repo")
            elif suf in {".m", ".mat"}:
                stacks.add("matlab_octave")
                carriers.add("mat_array")
            elif suf in {".c", ".cc", ".cpp", ".h", ".hpp"}:
                stacks.add("c_cpp_make")
                carriers.add("code_script_repo")
            elif suf in {".tif", ".tiff", ".nc", ".hdf5", ".h5"}:
                carriers.add("raster_geospatial")
            elif suf in {".zip", ".tar", ".gz", ".tgz"}:
                carriers.add("archive_package")

            if suf in {".py", ".r", ".m", ".sh", ".pl", ".jl"} and sz <= 256 * 1024:
                code_txt = f.read_text(encoding="utf-8", errors="replace")
                text_bytes += len(code_txt.encode("utf-8", errors="replace"))
                text_chunks.append(code_txt[:12000])

    joined_text = "\n".join(text_chunks)
    for name, pat in _STACK_PATTERNS:
        if pat.search(joined_text):
            stacks.add(name)
    for name, pat in _CARRIER_PATTERNS:
        if pat.search(joined_text):
            carriers.add(name)
    for name, pat in _OPERATOR_PATTERNS:
        if pat.search(joined_text):
            operators.add(name)

    if pillar == "se":
        domain_group = classify_se_domain_group(stacks, operators, se_tags, se_category, seed_id)

    return MacroSeedNode(
        seed_id=seed_id,
        pillar=pillar,
        source=source or ("paper_seeds" if pillar == "paper" else "se"),
        seed_dir=str(seed_dir),
        domain_group=domain_group,
        title=title,
        stacks=tuple(sorted(stacks)),
        carriers=tuple(sorted(carriers)),
        operators=tuple(sorted(operators)),
        explicit_links=tuple(sorted(explicit_links)),
        text_bytes=max(1, text_bytes),
        total_bytes=max(1, total_bytes),
        file_count=max(1, file_count),
        headless_compatible=headless_compatible,
        wave_order=int(wave_order),
        extra_meta={
            k: raw.get(k)
            for k in ("task_id", "stratum", "tier", "score", "url", "wave")
            if k in raw
        },
    )


def _weighted_jaccard(a: set[str], b: set[str], idf: dict[str, float]) -> float:
    if not a and not b:
        return 0.0
    inter = sum(idf.get(tok, 1.0) for tok in (a & b))
    union = sum(idf.get(tok, 1.0) for tok in (a | b))
    return (inter / union) if union > 0.0 else 0.0


def compute_pair_affinity(
    u: MacroSeedNode,
    v: MacroSeedNode,
    idf: dict[str, float],
    config: MacroGraphConfig,
) -> MacroEdge | None:
    """Unified pillar-agnostic affinity scoring between two nodes in the closed seed pool."""
    if u.seed_id == v.seed_id or u.pillar != v.pillar:
        return None
    if not u.headless_compatible or not v.headless_compatible:
        return None

    u_stacks, v_stacks = set(u.stacks), set(v.stacks)
    u_carriers, v_carriers = set(u.carriers), set(v.carriers)
    u_ops, v_ops = set(u.operators), set(v.operators)
    u_links, v_links = set(u.explicit_links), set(v.explicit_links)

    has_explicit_link = bool(u_links & v_links)
    if u.domain_group != v.domain_group and not has_explicit_link:
        return None
    shared_stacks = sorted(u_stacks & v_stacks)
    # Require at least one concrete shared technical/computational stack or explicit cross-reference.
    if not has_explicit_link and not shared_stacks:
        return None

    stack_sim = _weighted_jaccard(u_stacks, v_stacks, idf)
    carrier_sim = _weighted_jaccard(u_carriers, v_carriers, idf)
    op_overlap = _weighted_jaccard(u_ops, v_ops, idf)
    comp_ops = sorted((u_ops ^ v_ops))
    has_complementary_ops = bool((u_ops - v_ops) and (v_ops - u_ops))
    op_score = min(1.0, op_overlap + (config.operator_complement_bonus if has_complementary_ops else 0.0))

    affinity = (
        config.stack_weight * stack_sim
        + config.carrier_weight * carrier_sim
        + config.operator_weight * op_score
        + (config.explicit_link_bonus if has_explicit_link else 0.0)
    )
    if affinity < config.edge_min_affinity:
        return None

    src_id, dst_id = (u.seed_id, v.seed_id) if u.seed_id < v.seed_id else (v.seed_id, u.seed_id)
    return MacroEdge(
        source_id=src_id,
        target_id=dst_id,
        domain_group=u.domain_group,
        affinity=affinity,
        shared_stacks=tuple(shared_stacks),
        shared_carriers=tuple(sorted(u_carriers & v_carriers)),
        shared_operators=tuple(sorted(u_ops & v_ops)),
        complementary_operators=tuple(comp_ops[:6]),
        explicit_link=has_explicit_link,
    )


def build_corpus_macro_graph(
    nodes: list[MacroSeedNode] | tuple[MacroSeedNode, ...],
    config: MacroGraphConfig | None = None,
) -> CorpusMacroGraph:
    """Build the Level-1 IDF-weighted Corpus Macro-Graph across a closed set of seed nodes."""
    cfg = config or MacroGraphConfig()
    node_list = list(nodes)
    df: Counter[str] = Counter()
    for node in node_list:
        for tok in set(node.stacks) | set(node.carriers) | set(node.operators):
            df[tok] += 1
    n_total = max(1, len(node_list))
    idf = {
        tok: round(math.log((n_total + 1.0) / (count + 1.0)) + 0.5, 6)
        for tok, count in df.items()
    }

    edges: list[MacroEdge] = []
    for i in range(len(node_list)):
        u = node_list[i]
        for j in range(i + 1, len(node_list)):
            edge = compute_pair_affinity(u, node_list[j], idf, cfg)
            if edge is not None:
                edges.append(edge)

    edges.sort(key=lambda e: (-e.affinity, e.source_id, e.target_id))
    return CorpusMacroGraph(
        nodes=tuple(node_list),
        edges=tuple(edges),
        idf_weights=idf,
        config=cfg,
    )


def sample_connected_bundles(
    macro_graph: CorpusMacroGraph,
) -> list[SeedBundleSpec]:
    """Sample connected, budget-bounded SeedBundleSpecs using a unified pillar-agnostic formula.

    Modes:
      - `disjoint_bundles=True` (default): Strict zero-overlap partitioning — each seed is claimed
        by exactly one bundle (no neighbor reuse, no pairwise overlap, no subset duplicates).
      - `disjoint_bundles=False` (legacy): Overlapping ego-bundles centered on each focal seed,
        capped by `max_neighbor_reuse` with `reuse_penalty_weight`.

    Both modes apply:
      - Progressive cohesion threshold `tau(|B|) = tau_0 + delta * (|B| - 1)`
      - Text budget `max_bundle_text_bytes` & workspace byte budget `max_bundle_total_bytes`
    """
    cfg = macro_graph.config
    node_map: dict[str, MacroSeedNode] = {n.seed_id: n for n in macro_graph.nodes}
    adj: dict[str, list[tuple[str, MacroEdge]]] = {n.seed_id: [] for n in macro_graph.nodes}
    edge_lookup: dict[tuple[str, str], MacroEdge] = {}
    for edge in macro_graph.edges:
        adj[edge.source_id].append((edge.target_id, edge))
        adj[edge.target_id].append((edge.source_id, edge))
        edge_lookup[(edge.source_id, edge.target_id)] = edge
        edge_lookup[(edge.target_id, edge.source_id)] = edge

    for nid in adj:
        adj[nid].sort(key=lambda pair: (-pair[1].affinity, pair[0]))

    ordered_nodes = sorted(
        macro_graph.nodes,
        key=lambda n: (n.wave_order, 0 if n.headless_compatible else 1, n.pillar, n.seed_id),
    )

    claimed: set[str] = set()
    neighbor_reuse: Counter[str] = Counter()
    bundles: list[SeedBundleSpec] = []

    for focal in ordered_nodes:
        if cfg.disjoint_bundles and focal.seed_id in claimed:
            continue
        if cfg.disjoint_bundles:
            claimed.add(focal.seed_id)

        chosen_ids: list[str] = [focal.seed_id]
        member_specs: list[BundleMemberSpec] = [
            BundleMemberSpec(
                seed_id=focal.seed_id,
                pillar=focal.pillar,
                source=focal.source,
                seed_dir=focal.seed_dir,
                role="focal",
                title=focal.title,
                affinity_to_bundle=1.0,
                shared_stacks=focal.stacks,
                shared_carriers=focal.carriers,
                shared_operators=focal.operators,
                text_bytes=focal.text_bytes,
                total_bytes=focal.total_bytes,
            )
        ]
        cur_text = focal.text_bytes
        cur_bytes = focal.total_bytes
        covered_ops: set[str] = set(focal.operators)

        while (
            focal.headless_compatible
            and len(chosen_ids) < cfg.max_bundle_records
            and cur_text < cfg.max_bundle_text_bytes
            and cur_bytes < cfg.max_bundle_total_bytes
        ):
            step_tau = cfg.threshold_for_step(len(chosen_ids))
            candidate_scores: dict[str, tuple[float, float, MacroEdge]] = {}
            for member_id in chosen_ids:
                for cand_id, edge in adj.get(member_id, ()):
                    if cand_id in chosen_ids:
                        continue
                    if cfg.disjoint_bundles and cand_id in claimed:
                        continue
                    cand_node = node_map[cand_id]
                    if not cand_node.headless_compatible:
                        continue
                    if not cfg.disjoint_bundles and neighbor_reuse[cand_id] >= cfg.max_neighbor_reuse:
                        continue
                    if cur_text + cand_node.text_bytes > cfg.max_bundle_text_bytes:
                        continue
                    if cur_bytes + cand_node.total_bytes > cfg.max_bundle_total_bytes:
                        continue
                    if edge.affinity < step_tau:
                        continue
                    new_ops = len(set(cand_node.operators) - covered_ops)
                    reuse_pen = 0.0 if cfg.disjoint_bundles else (cfg.reuse_penalty_weight * neighbor_reuse[cand_id])
                    score = edge.affinity + cfg.new_operator_gain_weight * new_ops - reuse_pen
                    prev = candidate_scores.get(cand_id)
                    if prev is None or score > prev[0]:
                        candidate_scores[cand_id] = (score, edge.affinity, edge)

            if not candidate_scores:
                break

            best_id = sorted(
                candidate_scores.keys(),
                key=lambda cid: (-candidate_scores[cid][0], -candidate_scores[cid][1], cid),
            )[0]
            _, best_aff, best_edge = candidate_scores[best_id]
            best_node = node_map[best_id]
            chosen_ids.append(best_id)
            if cfg.disjoint_bundles:
                claimed.add(best_id)
            else:
                neighbor_reuse[best_id] += 1
            cur_text += best_node.text_bytes
            cur_bytes += best_node.total_bytes
            covered_ops.update(best_node.operators)
            member_specs.append(
                BundleMemberSpec(
                    seed_id=best_node.seed_id,
                    pillar=best_node.pillar,
                    source=best_node.source,
                    seed_dir=best_node.seed_dir,
                    role="coupled_neighbor",
                    title=best_node.title,
                    affinity_to_bundle=best_aff,
                    shared_stacks=best_edge.shared_stacks,
                    shared_carriers=best_edge.shared_carriers,
                    shared_operators=best_edge.shared_operators,
                    text_bytes=best_node.text_bytes,
                    total_bytes=best_node.total_bytes,
                )
            )

        induced_edges: list[MacroEdge] = []
        for i in range(len(chosen_ids)):
            for j in range(i + 1, len(chosen_ids)):
                e = edge_lookup.get((chosen_ids[i], chosen_ids[j]))
                if e is not None:
                    induced_edges.append(e)

        bundle_hash = hashlib.sha256("|".join(chosen_ids).encode("utf-8")).hexdigest()[:8]
        bundles.append(
            SeedBundleSpec(
                bundle_id=f"bnd_{_safe_member_slug(focal.seed_id)}_{bundle_hash}",
                focal_seed_id=focal.seed_id,
                pillar=focal.pillar,
                domain_group=focal.domain_group,
                focal_seed_dir=focal.seed_dir,
                members=tuple(member_specs),
                macro_edges=tuple(induced_edges),
                total_text_bytes=cur_text,
                total_workspace_bytes=cur_bytes,
                wave_order=focal.wave_order,
            )
        )

    # Restore original input ordering by focal seed position where wave_order ties.
    input_pos = {n.seed_id: idx for idx, n in enumerate(macro_graph.nodes)}
    bundles.sort(key=lambda b: (b.wave_order, input_pos.get(b.focal_seed_id, 0)))
    return bundles


def build_and_sample_macro_bundles(
    entries: list[dict[str, Any]],
    *,
    config: MacroGraphConfig | None = None,
) -> tuple[CorpusMacroGraph, list[dict[str, Any]]]:
    """Build Level-1 CorpusMacroGraph over manifest entries and attach `member_seeds` & `macro_edges`."""
    nodes = [
        extract_macro_seed_node(e, wave_order=int(e.get("wave_order") or (e.get("raw") or {}).get("wave_order") or 0))
        for e in entries
    ]
    graph = build_corpus_macro_graph(nodes, config=config)
    bundles = sample_connected_bundles(graph)
    raw_by_id: dict[str, dict[str, Any]] = {}
    for node, entry in zip(nodes, entries):
        raw_by_id[node.seed_id] = entry

    bundled_entries: list[dict[str, Any]] = []
    for bnd in bundles:
        orig = raw_by_id.get(bnd.focal_seed_id, {})
        merged = bnd.to_manifest_entry(base_raw=orig.get("raw") if isinstance(orig.get("raw"), dict) else orig)
        # Preserve caller's original seed_id when explicitly set in entry.
        if orig.get("seed_id"):
            merged["seed_id"] = str(orig["seed_id"])
        bundled_entries.append(merged)
    return graph, attach_nfs_paths_to_manifest_entries(bundled_entries)


def curate_part_b_initial_pool(
    workspace_root: Path,
    out_dir: Path,
    *,
    pool_scope: str = "scope_b",
    target_se: int = 160,
    target_paper: int = 90,
    config: MacroGraphConfig | None = None,
    manifest_filename: str = DEFAULT_PART_B_MANIFEST_NAME,
    macro_graph_filename: str = DEFAULT_PART_B_MACRO_GRAPH_NAME,
    report_filename: str = DEFAULT_PART_B_REPORT_NAME,
) -> dict[str, Any]:
    """Extract the closed Part B initial seed pool from SETA Synth+Evol reproduction and build Level-1 bundles.

    Args:
        workspace_root: Repository root containing `data/` and `runs/seta_tier1/`.
        out_dir: Output directory for manifest, macro graph JSON, and pool report JSON.
        pool_scope:
          - `"scope_b"` (default): exact 445 raw seeds (`261 SE + 184 Paper`) from the 4 pre-assembly
            waves (`wave_a`, `wave_b`, `extra_150`, `paper_topup_1`), consisting of SETA's 250 final
            selected tasks (`160 SE + 90 Paper`) plus the 195 genuinely failed/rejected seeds
            (`101 SE + 94 Paper`) from those 4 waves (excluding post-hoc aborted `paper_topup2_80`
            and the 30 surplus PASS seeds sub-sampled out of `seta_synth_250`).
          - `"waves_475"`: all 475 seeds (`290 SE + 185 Paper`) across the 4 pre-assembly waves.
          - `"final_250"`: only the 250 post-filter root seeds in `final/seta_synth_250/manifest.jsonl`.
    """
    if pool_scope not in {"scope_b", "waves_475", "final_250"}:
        raise ValueError(f"Unsupported pool_scope {pool_scope!r}")

    workspace_root = Path(workspace_root).resolve()
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Strictly the 4 pre-assembly waves that produced verified_staging (280) -> final/seta_synth_250 (250).
    # Excludes post-hoc aborted `paper_topup2_80` (which contributed 0 to verified_staging / final_250 / evol).
    wave_sources: list[tuple[int, str, Path]] = [
        (0, "wave_a", workspace_root / "runs/seta_tier1/waves/wave_a_manifest.jsonl"),
        (1, "wave_b", workspace_root / "runs/seta_tier1/waves/wave_b_manifest.jsonl"),
        (2, "extra_150", workspace_root / "runs/seta_tier1/extra_seeds_150/extra_manifest.jsonl"),
        (3, "paper_topup_1", workspace_root / "runs/seta_tier1/paper_topup_1/paper_topup_manifest.jsonl"),
    ]
    if not wave_sources[0][2].is_file():
        wave_sources = [
            (0, "shared_tier1", workspace_root / "data/shared_seeds_tier1/shared_manifest.jsonl"),
            *wave_sources[2:],
        ]

    attempted_ids: set[str] = set()
    for rel_dir in ("runs/seta_tier1/synth/synth_data", "runs/seta_tier1/synth_wave_b/synth_data"):
        root_p = workspace_root / rel_dir
        if not root_p.is_dir():
            continue
        for sdir in sorted(root_p.iterdir()):
            if not sdir.is_dir() or sdir.name.startswith((".", "_")):
                continue
            for tdir in sorted(sdir.iterdir()):
                if tdir.is_dir() and not tdir.name.startswith((".", "_")):
                    attempted_ids.add(f"{sdir.name}--{tdir.name}")

    verified_staging_ids: set[str] = set()
    vs_root = workspace_root / "runs/seta_tier1/verified_staging"
    if vs_root.is_dir():
        for sdir in sorted(vs_root.iterdir()):
            if not sdir.is_dir() or sdir.name.startswith((".", "_")):
                continue
            for tdir in sorted(sdir.iterdir()):
                if tdir.is_dir() or tdir.is_symlink():
                    verified_staging_ids.add(f"{sdir.name}--{tdir.name}")

    final_250_ids: set[str] = set()
    final_manifest = workspace_root / "runs/seta_tier1/final/seta_synth_250/manifest.jsonl"
    if final_manifest.is_file():
        for line in final_manifest.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rec = json.loads(line)
                final_250_ids.add(str(rec.get("flat_id") or f"{rec['source']}--{rec['task_id']}"))

    unselected_surplus_pass_ids = verified_staging_ids - final_250_ids

    evol_root_ids: set[str] = set()
    evol_manifest = workspace_root / "runs/seta_tier1/evol_retained/manifest.jsonl"
    if evol_manifest.is_file():
        for line in evol_manifest.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rec = json.loads(line)
                if rec.get("root_synth_flat_id"):
                    evol_root_ids.add(str(rec["root_synth_flat_id"]))

    raw_entries: list[dict[str, Any]] = []
    seen_flat_ids: set[str] = set()
    for wave_idx, wave_name, mpath in wave_sources:
        if not mpath.is_file():
            continue
        for line in mpath.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            src = str(rec.get("source") or "").strip()
            tid = str(rec.get("task_id") or "").strip()
            flat_id = f"{src}--{tid}"
            if flat_id in seen_flat_ids:
                continue
            if attempted_ids and flat_id not in attempted_ids:
                continue
            if pool_scope == "scope_b" and flat_id in unselected_surplus_pass_ids:
                continue
            if pool_scope == "final_250" and final_250_ids and flat_id not in final_250_ids:
                continue
            seed_folder = Path(str(rec.get("seed_folder") or ""))
            if not seed_folder.is_dir():
                alt = (
                    workspace_root / "data/paper_seeds/papers" / tid
                    if src == "paper_seeds"
                    else workspace_root / "data/se_seeds" / src / tid
                )
                if alt.is_dir():
                    seed_folder = alt
                else:
                    continue
            seen_flat_ids.add(flat_id)
            pillar = "paper" if src == "paper_seeds" else "se"
            enriched = dict(rec)
            enriched.update({
                "seed_id": flat_id,
                "pillar": pillar,
                "seed_dir": str(seed_folder.resolve()),
                "wave": wave_name,
                "wave_order": wave_idx,
                "seta_attempted": flat_id in attempted_ids,
                "in_seta_final_250": flat_id in final_250_ids,
                "in_seta_evol_retained_roots": flat_id in evol_root_ids,
            })
            raw_entries.append(enriched)

    macro_graph, bundled_entries = build_and_sample_macro_bundles(raw_entries, config=config)

    manifest_path = out_dir / manifest_filename
    manifest_text = "\n".join(json.dumps(item, ensure_ascii=False) for item in bundled_entries) + (
        "\n" if bundled_entries else ""
    )
    manifest_sha256 = hashlib.sha256(manifest_text.encode("utf-8")).hexdigest()
    manifest_path.write_text(manifest_text, encoding="utf-8")

    atomic_write_json(out_dir / macro_graph_filename, macro_graph.to_dict())

    se_sizes = Counter(e["bundle_size"] for e in bundled_entries if e["pillar"] == "se")
    pp_sizes = Counter(e["bundle_size"] for e in bundled_entries if e["pillar"] == "paper")
    by_wave_raw = Counter(f"{e.get('wave', 'unknown')}:{e['pillar']}" for e in raw_entries)
    by_wave_bundles = Counter(f"{e.get('wave', 'unknown')}:{e['pillar']}" for e in bundled_entries)

    member_sets = [
        frozenset(str(m["seed_id"]) for m in (e.get("member_seeds") or ()))
        for e in bundled_entries
    ]
    appearance_counts: Counter[str] = Counter()
    for ms in member_sets:
        for sid in ms:
            appearance_counts[sid] += 1
    pairwise_overlap_pairs = 0
    for i in range(len(member_sets)):
        si = member_sets[i]
        for j in range(i + 1, len(member_sets)):
            if si & member_sets[j]:
                pairwise_overlap_pairs += 1

    report = {
        "generated_at": utc_now_iso(),
        "pool_scope": pool_scope,
        "target_quotas": {"se": int(target_se), "paper": int(target_paper), "total": int(target_se) + int(target_paper)},
        "initial_pool_counts": {
            "total": len(raw_entries),
            "se": sum(1 for e in raw_entries if e["pillar"] == "se"),
            "paper": sum(1 for e in raw_entries if e["pillar"] == "paper"),
            "in_seta_final_250": sum(1 for e in raw_entries if e.get("in_seta_final_250")),
            "seta_failed_or_rejected": sum(1 for e in raw_entries if not e.get("in_seta_final_250")),
            "excluded_surplus_pass": len(unselected_surplus_pass_ids) if pool_scope == "scope_b" else 0,
            "in_seta_evol_retained_roots": sum(1 for e in raw_entries if e.get("in_seta_evol_retained_roots")),
        },
        "bundle_pool_counts": {
            "total": len(bundled_entries),
            "se": sum(1 for e in bundled_entries if e["pillar"] == "se"),
            "paper": sum(1 for e in bundled_entries if e["pillar"] == "paper"),
            "disjoint_bundles": bool(macro_graph.config.disjoint_bundles),
            "unique_raw_seeds_covered": len(appearance_counts),
            "max_seed_appearances": max(appearance_counts.values()) if appearance_counts else 0,
            "pairwise_overlap_pairs": pairwise_overlap_pairs,
        },
        "by_wave_and_pillar": dict(sorted(by_wave_raw.items())),
        "bundles_by_wave_and_pillar": dict(sorted(by_wave_bundles.items())),
        "macro_graph_summary": macro_graph.summary(),
        "bundle_size_distribution": {
            "se": {str(k): v for k, v in sorted(se_sizes.items())},
            "paper": {str(k): v for k, v in sorted(pp_sizes.items())},
        },
        "manifest_path": str(manifest_path.resolve()),
        "manifest_sha256": manifest_sha256,
    }
    atomic_write_json(out_dir / report_filename, report)
    return report
