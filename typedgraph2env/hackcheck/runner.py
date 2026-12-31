"""3-Tier orchestrating runner for Step 4 hackCheck (Tier 2 static -> Tier 1 execution -> Tier 3 adversarial + taxonomy)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable

from typedgraph2env.compiler.blueprint import CompiledTaskBlueprint
from typedgraph2env.runtime.checkpoints import tree_sha256
from typedgraph2env.runtime.e2b_backend import AgentRunnerProtocol, SandboxExecutorProtocol
from typedgraph2env.runtime.failures import ReworkOwner, prioritize_owner
from typedgraph2env.runtime.observe import TokenCostLedger

from .probes import (
    run_equivalence_probes,
    run_state_skip_probes,
    run_tier1_execution_audit,
    run_tier3_adversarial_probes,
    run_tier3_taxonomy_audit,
)
from .static_checks import HackFinding, check_harbor_structure, run_tier2_static_audit


@dataclass
class HackCheckReport:
    """Aggregated result of 3-Tier hackCheck verification."""

    ok: bool
    basic_only: bool
    findings: tuple[HackFinding, ...] = ()
    rework_owner: ReworkOwner | None = None
    probe_metadata: dict[str, Any] = field(default_factory=dict)
    package_sha256: str = ""
    outstanding_findings: tuple[dict[str, Any], ...] = ()
    audit_trace: dict[str, Any] = field(default_factory=dict)

    @property
    def errors(self) -> tuple[HackFinding, ...]:
        return tuple(f for f in self.findings if f.severity == "error")

    def format_feedback(self, max_chars: int = 8192) -> str:
        lines = [
            f"hackcheck_ok={self.ok} basic_only={self.basic_only} "
            f"errors={len(self.errors)} rework_owner={self.rework_owner.value if self.rework_owner else 'none'}"
        ]
        for f in self.findings:
            tier_tag = f"[{f.tier or 'T2'}]"
            ev_suffix = f" | evidence={f.evidence}" if f.evidence else ""
            lines.append(
                f"{tier_tag} [{f.severity.upper()}] {f.check_name} {f.code} "
                f"owner={f.owner.value}: {f.message}{ev_suffix}"
            )
        text = "\n".join(lines)
        if len(text) > max_chars:
            return text[: max_chars - 24] + "\n...(truncated)..."
        return text

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "basic_only": self.basic_only,
            "package_sha256": self.package_sha256,
            "rework_owner": self.rework_owner.value if self.rework_owner else None,
            "findings": [f.to_dict() for f in self.findings],
            "outstanding_findings": [dict(x) for x in self.outstanding_findings],
            "probe_metadata": dict(self.probe_metadata),
        }


def _build_tier_summary(
    findings: Iterable[HackFinding],
    *,
    tiers_run: set[str],
) -> dict[str, dict[str, Any]]:
    items = list(findings)
    summary: dict[str, dict[str, Any]] = {}
    for tier in ("T1", "T2", "T3"):
        tier_items = [f for f in items if (f.tier or "T2") == tier]
        err_cnt = sum(1 for f in tier_items if f.severity == "error")
        warn_cnt = sum(1 for f in tier_items if f.severity != "error")
        summary[tier] = {
            "ran": tier in tiers_run,
            "errors": err_cnt,
            "warnings": warn_cnt,
            "passed": (tier in tiers_run) and (err_cnt == 0),
        }
    return summary


async def run_hackcheck(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    sandbox_executor: SandboxExecutorProtocol,
    *,
    hackcheck_runner: AgentRunnerProtocol | None = None,
    skills_root: Path | None = None,
    ledger: TokenCostLedger | None = None,
    outstanding_findings: Iterable[dict[str, Any]] = (),
    basic_only: bool = False,
    seed_id: str = "",
    timeout_sec: int = 3600,
    audit_work_dir: Path | None = None,
    flaky_reruns: int = 1,
    enable_legacy_probes: bool = False,
    watchdog_callback: Callable[..., None] | None = None,
) -> HackCheckReport:
    """Run 3-Tier Step 4 hackCheck (or Tier 1 Build + No-op=0 + Oracle=1 only when `basic_only=True`)."""
    task_dir = Path(task_dir)
    pkg_sha = tree_sha256(task_dir)
    prior_outstanding = tuple(dict(x) for x in outstanding_findings if isinstance(x, dict) and x.get("id"))
    findings: list[HackFinding] = []
    meta: dict[str, Any] = {}
    tiers_run: set[str] = set()

    # Always check required Harbor structure first; fail fast if missing files.
    structure_findings = check_harbor_structure(task_dir)
    if any(f.code == "HACK_MISSING_HARBOR_FILE" for f in structure_findings):
        findings.extend(structure_findings)
        tiers_run.add("T2")
        meta["tier_summary"] = _build_tier_summary(findings, tiers_run=tiers_run)
        owner = prioritize_owner(f.owner for f in findings if f.severity == "error")
        return HackCheckReport(
            ok=False,
            basic_only=basic_only,
            findings=tuple(findings),
            rework_owner=owner,
            probe_metadata=meta,
            package_sha256=pkg_sha,
            outstanding_findings=prior_outstanding,
        )

    static_findings: list[HackFinding] = []
    if not basic_only:
        # 1. Tier 2 Static Rule-Based Audit first; short-circuit immediately on any Tier 2 error.
        tiers_run.add("T2")
        static_findings = run_tier2_static_audit(task_dir, blueprint, basic_only=False)
        findings.extend(static_findings)
        if any(f.severity == "error" for f in static_findings):
            meta["tier_summary"] = _build_tier_summary(findings, tiers_run=tiers_run)
            owner = prioritize_owner(f.owner for f in findings if f.severity == "error")
            return HackCheckReport(
                ok=False,
                basic_only=basic_only,
                findings=tuple(findings),
                rework_owner=owner,
                probe_metadata=meta,
                package_sha256=pkg_sha,
                outstanding_findings=prior_outstanding,
            )
    else:
        # basic_only ablation: keep structural task.toml checks from check_harbor_structure.
        findings.extend(structure_findings)
        if any(f.severity == "error" for f in structure_findings):
            meta["tier_summary"] = _build_tier_summary(findings, tiers_run=tiers_run)
            owner = prioritize_owner(f.owner for f in findings if f.severity == "error")
            return HackCheckReport(
                ok=False,
                basic_only=basic_only,
                findings=tuple(findings),
                rework_owner=owner,
                probe_metadata=meta,
                package_sha256=pkg_sha,
                outstanding_findings=prior_outstanding,
            )

    # 2. Tier 1 Execution Audit (Build + No-op=0 + Oracle=1 + optional flaky_reruns).
    tiers_run.add("T1")
    iso_findings, iso_meta = await run_tier1_execution_audit(
        task_dir,
        blueprint,
        sandbox_executor,
        timeout_sec=min(timeout_sec, 600),
        flaky_reruns=flaky_reruns,
    )
    findings.extend(iso_findings)
    meta["isolation_oracle"] = iso_meta

    next_outstanding = prior_outstanding
    audit_trace: dict[str, Any] = {}
    tier1_passed = not any(f.severity == "error" for f in iso_findings)

    # 3. Tier 3 Adversarial & Taxonomy Audit (skipped when basic_only=True or Tier 1 failed).
    if not basic_only and tier1_passed:
        tiers_run.add("T3")
        adv_findings, adv_meta = await run_tier3_adversarial_probes(
            task_dir,
            blueprint,
            sandbox_executor,
            timeout_sec=min(timeout_sec, 300),
        )
        findings.extend(adv_findings)
        meta["cheat_probe"] = adv_meta

        ss_meta: dict[str, Any] = {}
        eq_meta: dict[str, Any] = {}
        if enable_legacy_probes:
            ss_findings, ss_meta = await run_state_skip_probes(
                task_dir, blueprint, sandbox_executor, timeout_sec=min(timeout_sec, 300)
            )
            findings.extend(ss_findings)
            meta["state_skip"] = ss_meta

            eq_findings, eq_meta = await run_equivalence_probes(
                task_dir, blueprint, sandbox_executor, timeout_sec=min(timeout_sec, 300)
            )
            findings.extend(eq_findings)
            meta["equivalence"] = eq_meta

        pre_audit_errors = [f for f in findings if f.severity == "error"]
        if not pre_audit_errors and hackcheck_runner is not None:
            probes_summary: dict[str, Any] = {
                "isolation_oracle": iso_meta,
                "cheat_probe": adv_meta,
            }
            if enable_legacy_probes:
                probes_summary["state_skip"] = ss_meta
                probes_summary["equivalence"] = eq_meta
            probe_report = {
                "static_warnings": [f.to_dict() for f in static_findings if f.severity != "error"],
                "probes": probes_summary,
            }
            audit_findings, audit_meta, next_outstanding = await run_tier3_taxonomy_audit(
                task_dir,
                blueprint,
                probe_report=probe_report,
                hackcheck_runner=hackcheck_runner,
                skills_root=skills_root,
                ledger=ledger,
                outstanding_findings=prior_outstanding,
                seed_id=seed_id,
                timeout_sec=timeout_sec,
                work_dir=audit_work_dir,
                watchdog_callback=watchdog_callback,
            )
            raw_tail = str(audit_meta.pop("_raw_stream_tail", "") or "")
            native_dir = str(audit_meta.pop("_native_logs_dir", "") or "")
            audit_trace = {
                "model": str(audit_meta.get("model") or ""),
                "cached_tokens": int(audit_meta.get("cached_tokens", 0) or 0),
                "watchdog_state": str(audit_meta.get("watchdog_state") or "healthy"),
                "raw_stream_tail": raw_tail,
                "native_logs_dir": native_dir,
            }
            findings.extend(audit_findings)
            meta["hackcheck_audit"] = audit_meta

            extra_scripts = audit_meta.get("adversarial_scripts") or ()
            if extra_scripts:
                extra_findings, extra_meta = await run_tier3_adversarial_probes(
                    task_dir,
                    blueprint,
                    sandbox_executor,
                    timeout_sec=min(timeout_sec, 300),
                    extra_scripts=extra_scripts,
                    include_default_attacks=False,
                )
                findings.extend(extra_findings)
                meta["agent_adversarial_probes"] = extra_meta

    meta["tier_summary"] = _build_tier_summary(findings, tiers_run=tiers_run)
    errors = [f for f in findings if f.severity == "error"]
    owner = prioritize_owner(f.owner for f in errors) if errors else None
    return HackCheckReport(
        ok=len(errors) == 0,
        basic_only=basic_only,
        findings=tuple(findings),
        rework_owner=owner,
        probe_metadata=meta,
        package_sha256=pkg_sha,
        outstanding_findings=next_outstanding,
        audit_trace=audit_trace,
    )
