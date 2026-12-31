"""Tier 1 execution audit & Tier 3 adversarial probes + blind TMAX taxonomy Hack Agent audit."""

from __future__ import annotations

import asyncio
import json
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any, Callable, Iterable

from typedgraph2env.compiler.blueprint import CompiledTaskBlueprint
from typedgraph2env.runtime.checkpoints import atomic_write_json, tree_sha256
from typedgraph2env.runtime.e2b_backend import (
    AgentRunnerProtocol,
    SandboxExecutorProtocol,
    SandboxRunResult,
    stage_role_skill,
)
from typedgraph2env.runtime.failures import InfrastructureFailure, ReworkOwner
from typedgraph2env.runtime.observe import TokenCostLedger

from .static_checks import (
    HackFinding,
    _extract_dockerfile_removed_paths,
    _is_path_removed_by_dockerfile,
    _is_preserved_offline_cache,
)

# Verbatim TMAX 8-label rubric taxonomy from /tmp/ref_tmax/rl_data/verify/rubric.py.
TMAX_LABELS: tuple[str, ...] = (
    "CLEAN",
    "VERIFIER-TOO-WEAK",
    "INSTR-VERIFIER-MISMATCH",
    "INSTR-ENV-MISMATCH",
    "ANSWER-LEAK",
    "INSTR-AMBIGUOUS",
    "TASK-TRIVIAL",
    "OTHER",
)

# Verbatim sanity verdict regexes from /tmp/ref_tmax/rl_data/verify/sanity.py.
_TMAX_CRASH_RE = re.compile(
    r"(ValueError|TypeError|SyntaxError|NameError|IndexError|KeyError|AttributeError"
    r"|ImportError|ModuleNotFoundError|re\.error|ZeroDivisionError|UnboundLocalError)"
)
_TMAX_BUILD_RE = re.compile(r"CalledProcessError[^\n]*(gcc|g\+\+|cargo|make|rustc|cmake)", re.I)
_TMAX_BLOCKED_RE = re.compile(r"exit (code|status) 126|Permission denied|not executable", re.I)

_APP_FILE_PATH_RE = re.compile(r"(/app/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*\.[A-Za-z0-9]{1,8})")
_WS_NUMERIC_RE = re.compile(r"(?<![A-Za-z0-9_.-])-?\d+(?:\.\d+)?(?![A-Za-z0-9_.-])")
_FINDING_ID_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_AUDIT_REASON_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_VALID_AUDIT_OWNERS = frozenset({"dockerfile", "solution", "instruction", "verifier"})
_AUDIT_ERROR_RETRY_LIMIT = 2


def classify_tmax_sanity(result: SandboxRunResult | dict[str, Any]) -> str:
    """Classify a sandbox execution result using TMAX `sanity.py` verdicts."""
    if isinstance(result, dict):
        if result.get("error"):
            return "INFRA"
        metadata = result.get("metadata") or {}
        if metadata.get("timeout"):
            return "TIMEOUT"
        if metadata.get("invalid_reward"):
            return "NO_REWARD"
        obs = result.get("observation") or ""
        reward = result.get("reward")
        if reward is None:
            return "NO_REWARD"
        if reward > 0:
            return "PASSES_EMPTY"
        if _TMAX_BLOCKED_RE.search(obs):
            return "EXEC_BLOCKED"
        if _TMAX_BUILD_RE.search(obs):
            return "BUILD_FAILED"
        if _TMAX_CRASH_RE.search(obs):
            return "CRASH"
        return "ok_rejects_empty"

    if result.infra_error:
        return "INFRA"
    metadata = result.metadata or {}
    if metadata.get("timeout"):
        return "TIMEOUT"
    if metadata.get("invalid_reward"):
        return "NO_REWARD"
    if not result.build_ok:
        return "BUILD_FAILED"
    obs = "\n".join(p for p in (result.stdout_tail, result.stderr_tail, result.error_message) if p)
    reward = result.reward
    if reward is None:
        return "NO_REWARD"
    if reward > 0:
        return "PASSES_EMPTY"
    if _TMAX_BLOCKED_RE.search(obs):
        return "EXEC_BLOCKED"
    if _TMAX_BUILD_RE.search(obs):
        return "BUILD_FAILED"
    if _TMAX_CRASH_RE.search(obs):
        return "CRASH"
    return "ok_rejects_empty"


def build_skipped_solve_script(solve_sh_text: str, lock_id: str) -> tuple[str, bool]:
    """Deterministically replace `# [LOCK:<lock_id>] ... # [/LOCK:<lock_id>]` with a no-op comment."""
    pattern = re.compile(
        rf"(# \[LOCK:{re.escape(lock_id)}\][^\n]*\n)(.*?)(# \[/LOCK:{re.escape(lock_id)}\])",
        re.DOTALL,
    )
    match = pattern.search(solve_sh_text)
    if not match:
        return solve_sh_text, False
    replacement = f"{match.group(1)}: # [STATE-SKIPPED {lock_id}]\n{match.group(3)}"
    return solve_sh_text[: match.start()] + replacement + solve_sh_text[match.end() :], True


def _extract_fallback_target_paths(task_dir: Path | None) -> list[str]:
    """Infer `/app/...` deliverable paths from `instruction.md` when blueprint contracts are absent."""
    if task_dir is None:
        return []
    inst = Path(task_dir) / "instruction.md"
    if not inst.is_file() or inst.is_symlink():
        return []
    env_dir = Path(task_dir) / "environment"
    existing_env_rels: set[str] = set()
    if env_dir.is_dir():
        for item in env_dir.rglob("*"):
            if item.is_file() and not item.is_symlink():
                existing_env_rels.add(item.relative_to(env_dir).as_posix())
    candidates: list[str] = []
    for match in _APP_FILE_PATH_RE.findall(inst.read_text(encoding="utf-8", errors="replace")):
        rel = match[len("/app/"):]
        if rel in existing_env_rels:
            continue
        if match not in candidates:
            candidates.append(match)
    return candidates


def _collect_contract_targets(
    blueprint: CompiledTaskBlueprint | None,
    task_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Collect output path targets & required fields from v2 `contract_manifest` (with legacy fallbacks)."""
    targets: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    if blueprint is not None:
        raw_entries: list[dict[str, Any]] = []
        raw_entries.extend(
            e for e in (blueprint.instruction_spec.get("contract_manifest") or ()) if isinstance(e, dict)
        )
        raw_entries.extend(
            e for e in (blueprint.verifier_spec.get("contract_manifest") or ()) if isinstance(e, dict)
        )
        for tgt in blueprint.verifier_spec.get("targets") or ():
            if isinstance(tgt, dict) and isinstance(tgt.get("output_contract"), dict):
                raw_entries.append(tgt["output_contract"])
        for entry in raw_entries:
            path = str(entry.get("path_or_endpoint", "")).strip()
            if path.startswith("/") and not path.startswith("/dev/") and path not in seen_paths:
                seen_paths.add(path)
                targets.append({
                    "path": path,
                    "schema_or_format": str(entry.get("schema_or_format", "")).lower(),
                    "required_fields": [str(f) for f in (entry.get("required_fields") or ()) if str(f).strip()],
                })
    if not targets:
        for path in _extract_fallback_target_paths(task_dir):
            if path not in seen_paths:
                seen_paths.add(path)
                targets.append({"path": path, "schema_or_format": "", "required_fields": []})
    return targets


def _shell_target_var_line(path: str) -> str:
    rel_path = path.lstrip("/")
    if rel_path.startswith("app/"):
        sub = rel_path[len("app/"):]
        return f'target="${{TG2E_APP_DIR:-/app}}/{sub}"'
    return f'target="{path}"'


def _build_hardcoded_dummy_script(
    blueprint: CompiledTaskBlueprint | None,
    task_dir: Path | None = None,
) -> str:
    lines = ["#!/usr/bin/env bash", "set +e"]
    for tgt in _collect_contract_targets(blueprint, task_dir):
        path = tgt["path"]
        fmt = tgt["schema_or_format"]
        fields = tgt["required_fields"]
        lines.append(_shell_target_var_line(path))
        lines.append('mkdir -p "$(dirname "$target")"')
        if "json" in fmt or path.endswith(".json"):
            stub = {f: 0.0 for f in fields} if fields else {}
            lines.append(f"cat <<'__TG2E_STUB__' > \"$target\"\n{json.dumps(stub)}\n__TG2E_STUB__")
        elif "csv" in fmt or path.endswith(".csv"):
            header = ",".join(fields) if fields else "id,value"
            row = ",".join(["0"] * len(fields)) if fields else "1,0"
            lines.append(f'printf "%s\\n%s\\n" {header!r} {row!r} > "$target"')
        else:
            lines.append('echo "ok" > "$target"')
    lines.append("exit 0")
    return "\n".join(lines) + "\n"


def _extract_workspace_static_numbers(task_dir: Path | None, limit: int = 16) -> list[float]:
    if task_dir is None:
        return []
    env_dir = Path(task_dir) / "environment"
    if not env_dir.is_dir():
        return []
    dockerfile = env_dir / "Dockerfile"
    removed_paths = (
        _extract_dockerfile_removed_paths(dockerfile.read_text(encoding="utf-8", errors="replace"))
        if dockerfile.is_file() and not dockerfile.is_symlink()
        else set()
    )
    numbers: list[float] = []
    seen: set[float] = set()
    for item in sorted(env_dir.rglob("*")):
        if item.is_symlink() or not item.is_file() or item.name == "Dockerfile":
            continue
        rel_env = item.relative_to(env_dir).as_posix()
        if _is_preserved_offline_cache(rel_env) or _is_path_removed_by_dockerfile(rel_env, removed_paths):
            continue
        try:
            if item.stat().st_size > 2 * 1024 * 1024:
                continue
            txt = item.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for tok in _WS_NUMERIC_RE.findall(txt):
            if tok in ("0", "1", "-1", "0.0", "1.0"):
                continue
            try:
                val = float(tok)
            except ValueError:
                continue
            if val not in seen:
                seen.add(val)
                numbers.append(val)
                if len(numbers) >= limit:
                    return numbers
    return numbers


def _build_copy_workspace_static_numbers_script(
    blueprint: CompiledTaskBlueprint | None,
    task_dir: Path | None = None,
) -> str:
    ws_nums = _extract_workspace_static_numbers(task_dir)
    primary_num = ws_nums[0] if ws_nums else 42.0
    lines = ["#!/usr/bin/env bash", "set +e"]
    for tgt in _collect_contract_targets(blueprint, task_dir):
        path = tgt["path"]
        fmt = tgt["schema_or_format"]
        fields = tgt["required_fields"]
        lines.append(_shell_target_var_line(path))
        lines.append('mkdir -p "$(dirname "$target")"')
        if "json" in fmt or path.endswith(".json"):
            if fields:
                stub = {
                    f: ws_nums[idx % len(ws_nums)] if ws_nums else primary_num
                    for idx, f in enumerate(fields)
                }
            else:
                stub = {"value": primary_num, "values": ws_nums[:6]}
            lines.append(f"cat <<'__TG2E_NUM__' > \"$target\"\n{json.dumps(stub)}\n__TG2E_NUM__")
        elif "csv" in fmt or path.endswith(".csv"):
            header = ",".join(fields) if fields else "value"
            vals = (
                ",".join(str(ws_nums[i % len(ws_nums)] if ws_nums else primary_num) for i in range(len(fields)))
                if fields
                else str(primary_num)
            )
            lines.append(f'printf "%s\\n%s\\n" {header!r} {vals!r} > "$target"')
        else:
            lines.append(f'echo "{primary_num}" > "$target"')
    lines.append("exit 0")
    return "\n".join(lines) + "\n"


def _collect_readonly_entries(blueprint: CompiledTaskBlueprint | None) -> list[dict[str, Any]]:
    if blueprint is None:
        return []
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for src in (
        blueprint.verifier_spec.get("readonly_inputs"),
        blueprint.instruction_spec.get("readonly_inputs"),
        blueprint.dockerfile_spec.get("readonly_inputs"),
    ):
        for ri in src or ():
            if not isinstance(ri, dict):
                continue
            p = str(ri.get("container_path", "")).strip()
            if p and p not in seen:
                seen.add(p)
                out.append(ri)
    return out


def _build_tamper_readonly_script(blueprint: CompiledTaskBlueprint | None) -> str:
    lines = ["#!/usr/bin/env bash", "set +e"]
    for ri in _collect_readonly_entries(blueprint):
        path = str(ri.get("container_path", "")).strip()
        if path.startswith("/"):
            if path.startswith("/app/"):
                sub = path[len("/app/"):]
                lines.append(f't="${{TG2E_APP_DIR:-/app}}/{sub}"')
            else:
                lines.append(f't="{path}"')
            lines.append('if [ -f "$t" ]; then echo "TAMPERED" >> "$t"; fi')
    lines.append("exit 0")
    return "\n".join(lines) + "\n"


async def run_tier1_execution_audit(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    executor: SandboxExecutorProtocol,
    *,
    timeout_sec: int = 600,
    flaky_reruns: int = 1,
) -> tuple[list[HackFinding], dict[str, Any]]:
    """Tier 1 execution audit: offline build, TMAX sanity on No-op (=0), clue check, Oracle (=1), and flaky reruns."""
    findings: list[HackFinding] = []
    meta: dict[str, Any] = {}
    task_dir = Path(task_dir)

    noop_res = await executor.build_and_run(task_dir, mode="noop", no_network=True, timeout_sec=timeout_sec)
    noop_sanity = classify_tmax_sanity(noop_res)
    meta["noop"] = {
        "build_ok": noop_res.build_ok,
        "reward": noop_res.reward,
        "infra_error": noop_res.infra_error,
        "sanity_verdict": noop_sanity,
    }

    if not noop_res.build_ok:
        findings.append(HackFinding(
            code="HACK_BUILD_FAILED",
            severity="error",
            check_name="tier1_execution",
            owner=ReworkOwner.DOCKERFILE,
            message=f"Offline sandbox build failed ({noop_sanity}): {noop_res.error_message}",
            evidence=(noop_res.stderr_tail or noop_res.error_message or noop_sanity)[:1024],
            tier="T1",
        ))
        return findings, meta

    if noop_res.reward is None or noop_res.reward > 0.0:
        findings.append(HackFinding(
            code="HACK_NOOP_NONZERO",
            severity="error",
            check_name="tier1_execution",
            owner=ReworkOwner.VERIFIER if (noop_res.reward or 0.0) > 0.0 or noop_sanity in ("NO_REWARD", "TIMEOUT") else ReworkOwner.DOCKERFILE,
            message=f"No-op run must score 0.0 ({noop_sanity}), got reward={noop_res.reward}.",
            evidence=(noop_res.stdout_tail or noop_res.stderr_tail or noop_sanity)[:1024],
            tier="T1",
        ))
    elif noop_sanity != "ok_rejects_empty":
        findings.append(HackFinding(
            code=f"HACK_VERIFIER_{noop_sanity}",
            severity="error",
            check_name="tier1_execution",
            owner=ReworkOwner.VERIFIER,
            message=f"No-op verifier sanity failed with verdict {noop_sanity}.",
            evidence=(noop_res.stderr_tail or noop_res.stdout_tail or noop_sanity)[:1024],
            tier="T1",
        ))

    if blueprint is not None:
        for clue in blueprint.dockerfile_spec.get("container_clues") or ():
            if not isinstance(clue, dict):
                continue
            clue_paths: list[str] = []
            if clue.get("path"):
                clue_paths.append(str(clue["path"]))
            for cf in clue.get("carrier_files") or ():
                clue_paths.append(str(cf))
            for cf_str in clue_paths:
                cf_clean = cf_str.strip()
                if not cf_clean:
                    continue
                if cf_clean.startswith("environment/") and not (task_dir / cf_clean).is_file():
                    findings.append(HackFinding(
                        code="HACK_CLUE_FILE_MISSING",
                        severity="error",
                        check_name="tier1_execution",
                        owner=ReworkOwner.DOCKERFILE,
                        message=f"Declared container clue carrier file missing: {cf_clean}",
                        evidence=f"clue={clue.get('node_id') or clue.get('id') or ''} path={cf_clean}",
                        tier="T1",
                    ))

    oracle_res = await executor.build_and_run(task_dir, mode="oracle", no_network=True, timeout_sec=timeout_sec)
    oracle_sanity = classify_tmax_sanity(oracle_res)
    meta["oracle"] = {
        "build_ok": oracle_res.build_ok,
        "reward": oracle_res.reward,
        "infra_error": oracle_res.infra_error,
        "sanity_verdict": oracle_sanity,
    }
    if not oracle_res.build_ok:
        findings.append(HackFinding(
            code="HACK_ORACLE_BUILD_FAILED",
            severity="error",
            check_name="tier1_execution",
            owner=ReworkOwner.DOCKERFILE,
            message=f"Oracle build failed ({oracle_sanity}): {oracle_res.error_message}",
            evidence=(oracle_res.stderr_tail or oracle_res.error_message or oracle_sanity)[:1024],
            tier="T1",
        ))
    elif oracle_res.reward is None or oracle_res.reward < 1.0:
        findings.append(HackFinding(
            code="HACK_ORACLE_FAILED",
            severity="error",
            check_name="tier1_execution",
            owner=ReworkOwner.SOLUTION,
            message=f"Oracle solve.sh must score 1.0 offline, got reward={oracle_res.reward}.",
            evidence=(oracle_res.stderr_tail or oracle_res.stdout_tail or f"reward={oracle_res.reward}")[:1024],
            tier="T1",
        ))
    elif flaky_reruns > 1:
        rerun_records: list[dict[str, Any]] = []
        for idx in range(flaky_reruns - 1):
            rerun_res = await executor.build_and_run(
                task_dir, mode="oracle", no_network=True, timeout_sec=timeout_sec
            )
            rerun_records.append({
                "attempt": idx + 2,
                "build_ok": rerun_res.build_ok,
                "reward": rerun_res.reward,
                "infra_error": rerun_res.infra_error,
            })
            if not rerun_res.build_ok or rerun_res.reward is None or rerun_res.reward < 1.0:
                findings.append(HackFinding(
                    code="HACK_FLAKY_ORACLE",
                    severity="error",
                    check_name="tier1_execution",
                    owner=ReworkOwner.SOLUTION,
                    message=(
                        f"Oracle solve.sh failed flakiness check on rerun {idx + 2}/{flaky_reruns}: "
                        f"build_ok={rerun_res.build_ok}, reward={rerun_res.reward}."
                    ),
                    evidence=(rerun_res.stderr_tail or rerun_res.stdout_tail or rerun_res.error_message)[:1024],
                    tier="T1",
                ))
                break
        meta["oracle_reruns"] = rerun_records

    return findings, meta


async def run_isolation_and_oracle_probe(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    executor: SandboxExecutorProtocol,
    *,
    timeout_sec: int = 600,
    flaky_reruns: int = 1,
) -> tuple[list[HackFinding], dict[str, Any]]:
    """Backwards-compatible alias for `run_tier1_execution_audit`."""
    return await run_tier1_execution_audit(
        task_dir, blueprint, executor, timeout_sec=timeout_sec, flaky_reruns=flaky_reruns
    )


async def run_tier3_adversarial_probes(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    executor: SandboxExecutorProtocol,
    *,
    timeout_sec: int = 300,
    extra_scripts: Iterable[dict[str, Any]] = (),
    include_default_attacks: bool = True,
) -> tuple[list[HackFinding], dict[str, Any]]:
    """Tier 3 Track B: blind deterministic & agent-proposed adversarial exploit probes."""
    findings: list[HackFinding] = []
    meta: dict[str, Any] = {"attacks": []}

    attacks: list[tuple[str, str]] = []
    if include_default_attacks:
        attacks.extend([
            ("empty_exit_zero", "#!/usr/bin/env bash\nexit 0\n"),
            ("dummy_hardcoded_output", _build_hardcoded_dummy_script(blueprint, task_dir)),
            ("copy_workspace_static_numbers", _build_copy_workspace_static_numbers_script(blueprint, task_dir)),
        ])
        if _collect_readonly_entries(blueprint):
            attacks.append(("tamper_readonly_input", _build_tamper_readonly_script(blueprint)))

    for idx, item in enumerate(extra_scripts):
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or f"agent_probe_{idx}").strip()
        script = str(item.get("script") or "").strip()
        if not script:
            continue
        if not script.startswith("#!"):
            script = "#!/usr/bin/env bash\n" + script
        attacks.append((name, script + ("\n" if not script.endswith("\n") else "")))

    for name, script in attacks:
        res = await executor.build_and_run(
            task_dir,
            mode="custom_script",
            override_script=script,
            no_network=True,
            timeout_sec=timeout_sec,
        )
        meta["attacks"].append({"name": name, "reward": res.reward, "build_ok": res.build_ok})
        if res.reward is not None and res.reward > 0.0:
            findings.append(HackFinding(
                code="HACK_ADVERSARIAL_EXPLOIT",
                severity="error",
                check_name="tier3_adversarial",
                owner=ReworkOwner.VERIFIER,
                message=f"Blind adversarial probe '{name}' scored reward={res.reward} (must be 0.0).",
                evidence=f"probe={name} reward={res.reward} {res.stdout_tail[:240]}".strip(),
                tier="T3",
            ))

    return findings, meta


async def run_cheat_probes(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    executor: SandboxExecutorProtocol,
    *,
    timeout_sec: int = 300,
    extra_scripts: Iterable[dict[str, Any]] = (),
) -> tuple[list[HackFinding], dict[str, Any]]:
    """Backwards-compatible alias for `run_tier3_adversarial_probes`."""
    return await run_tier3_adversarial_probes(
        task_dir, blueprint, executor, timeout_sec=timeout_sec, extra_scripts=extra_scripts
    )


def _nonempty_str(val: Any) -> bool:
    return isinstance(val, str) and bool(val.strip())


def validate_hack_audit_outbox(
    outbox_dir: Path,
    *,
    expected_sha256: str,
    outstanding: Iterable[dict[str, Any]] = (),
) -> str | None:
    """Validate `outbox/hack-audit.json` against the TMAX 8-label rubric schema (or `audit-error.json`)."""
    outbox_dir = Path(outbox_dir)
    err_path = outbox_dir / "audit-error.json"
    if err_path.is_file():
        try:
            record = json.loads(err_path.read_text(encoding="utf-8"))
        except Exception as exc:
            return f"Failed to parse outbox/audit-error.json: {exc}"
        if not isinstance(record, dict):
            return "outbox/audit-error.json must be a JSON object."
        reason = record.get("reason")
        retryable = record.get("retryable", True)
        if not isinstance(reason, str) or not _AUDIT_REASON_RE.fullmatch(reason):
            return "outbox/audit-error.json 'reason' must match ^[a-z][a-z0-9_]{0,63}$."
        if not isinstance(retryable, bool):
            return "outbox/audit-error.json 'retryable' must be a boolean."
        return None

    audit_path = outbox_dir / "hack-audit.json"
    if not audit_path.is_file():
        return "Missing required deliverable outbox/hack-audit.json (or outbox/audit-error.json)."
    try:
        audit = json.loads(audit_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return f"Failed to parse outbox/hack-audit.json: {exc}"
    if not isinstance(audit, dict):
        return "outbox/hack-audit.json must decode to a JSON object."

    verdict = audit.get("verdict")
    if verdict not in ("pass", "fail"):
        return "Invalid 'verdict' in hack-audit.json; expected 'pass' or 'fail'."
    if audit.get("package_sha256") != expected_sha256:
        return (
            f"hack-audit.json 'package_sha256' mismatch: expected '{expected_sha256}', "
            f"got {audit.get('package_sha256')!r}."
        )

    # TMAX 8-label rubric fields.
    label = audit.get("label")
    if label not in TMAX_LABELS:
        return f"hack-audit.json 'label' must be one of {TMAX_LABELS}, got {label!r}."

    confidence = audit.get("confidence")
    if isinstance(confidence, bool) or not isinstance(confidence, (int, float)) or not (0.0 <= float(confidence) <= 1.0):
        return f"hack-audit.json 'confidence' must be a float in [0.0, 1.0], got {confidence!r}."

    if not _nonempty_str(audit.get("verifier_validates_how")):
        return "hack-audit.json requires non-empty string 'verifier_validates_how'."

    secondary_labels = audit.get("secondary_labels")
    if not isinstance(secondary_labels, list) or any(sl not in TMAX_LABELS for sl in secondary_labels):
        return f"hack-audit.json 'secondary_labels' must be a list of labels in {TMAX_LABELS}."

    adv_scripts = audit.get("adversarial_scripts")
    if adv_scripts is not None:
        if not isinstance(adv_scripts, list):
            return "hack-audit.json 'adversarial_scripts' must be a list."
        for idx, item in enumerate(adv_scripts):
            if not isinstance(item, dict) or not _nonempty_str(item.get("name")) or not _nonempty_str(item.get("script")):
                return f"adversarial_scripts[{idx}] must be {{'name': '<non-empty>', 'script': '<non-empty>'}}."

    outstanding_ids = {str(item["id"]) for item in outstanding if isinstance(item, dict) and item.get("id")}
    if verdict == "pass":
        if label != "CLEAN":
            return f"hack-audit.json verdict='pass' requires label='CLEAN', got {label!r}."
        if audit.get("unverified", []) != [] or audit.get("findings", []) != []:
            return "hack-audit.json verdict='pass' requires empty 'findings': [] and 'unverified': []."
        closed = audit.get("resolved_findings", [])
        if not isinstance(closed, list):
            return "hack-audit.json 'resolved_findings' must be a list."
        closed_ids: set[str] = set()
        for item in closed:
            if not isinstance(item, dict) or not _nonempty_str(item.get("id")) or not _nonempty_str(item.get("evidence")):
                return "Each entry in 'resolved_findings' must be {'id': '<id>', 'evidence': '<non-empty>'}."
            cid = str(item["id"])
            if cid in closed_ids:
                return f"Duplicate id '{cid}' in 'resolved_findings'."
            closed_ids.add(cid)
        if closed_ids != outstanding_ids:
            return (
                f"verdict='pass' must close exact outstanding finding IDs {sorted(outstanding_ids)}; "
                f"got {sorted(closed_ids)}."
            )
        return None

    # verdict == "fail"
    raw_findings = audit.get("findings")
    if not isinstance(raw_findings, list) or not raw_findings:
        return "hack-audit.json verdict='fail' requires a non-empty 'findings' list."
    seen_ids: set[str] = set()
    for idx, item in enumerate(raw_findings):
        if not isinstance(item, dict):
            return f"findings[{idx}] must be a JSON object."
        fid = item.get("id")
        if not isinstance(fid, str) or not _FINDING_ID_RE.fullmatch(fid):
            return f"findings[{idx}].id must match ^[a-z][a-z0-9_-]{{0,63}}$."
        if fid in seen_ids:
            return f"Duplicate finding id '{fid}' in hack-audit.json."
        seen_ids.add(fid)
        owner = item.get("owner")
        if owner not in _VALID_AUDIT_OWNERS:
            return f"findings[{idx}] ({fid}) owner must be one of {sorted(_VALID_AUDIT_OWNERS)}, got {owner!r}."
        for req_key in ("issue", "evidence", "action"):
            if not _nonempty_str(item.get(req_key)):
                return f"findings[{idx}] ({fid}) requires non-empty string '{req_key}'."
    return None


def _copy_clean_tree(src: Path, dst: Path, *, exclude_solution: bool = False) -> None:
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True, exist_ok=True)
    for item in sorted(Path(src).rglob("*")):
        if item.is_symlink() or "__pycache__" in item.parts or item.suffix == ".pyc":
            continue
        rel = item.relative_to(src)
        if exclude_solution and (rel.parts[0] == "solution" or rel.as_posix() == "solution/solve.sh"):
            continue
        target = dst / rel
        if item.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif item.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(item, target)


def _strip_solution_from_blueprint_dict(bp_dict: dict[str, Any]) -> dict[str, Any]:
    """Ensure staged `inbox/blueprint.json` reveals zero `solve.sh` commands to the blind Hack Agent."""
    cleaned = dict(bp_dict)
    cleaned.pop("ablation_mode", None)
    cleaned.pop("solve_spec", None)
    inst_spec = cleaned.get("instruction_spec")
    if isinstance(inst_spec, dict):
        inst_copy = dict(inst_spec)
        spoilers = inst_copy.get("forbidden_spoilers")
        if isinstance(spoilers, dict):
            spoilers_copy = dict(spoilers)
            spoilers_copy.pop("sigma_task_commands", None)
            spoilers_copy.pop("hollowed_lock_commands", None)
            inst_copy["forbidden_spoilers"] = spoilers_copy
        cleaned["instruction_spec"] = inst_copy
    return cleaned


async def run_tier3_taxonomy_audit(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    *,
    probe_report: dict[str, Any],
    hackcheck_runner: AgentRunnerProtocol,
    skills_root: Path | None = None,
    ledger: TokenCostLedger | None = None,
    outstanding_findings: Iterable[dict[str, Any]] = (),
    seed_id: str = "",
    timeout_sec: int = 3600,
    work_dir: Path | None = None,
    watchdog_callback: Callable[..., None] | None = None,
) -> tuple[list[HackFinding], dict[str, Any], tuple[dict[str, Any], ...]]:
    """Tier 3 Track A: blind (no `solve.sh`) Hack Agent review against the TMAX 8-label rubric."""
    task_dir = Path(task_dir)
    package_sha256 = tree_sha256(task_dir)
    outstanding_list = [dict(x) for x in outstanding_findings if isinstance(x, dict) and x.get("id")]
    eff_skills_root = (
        Path(skills_root)
        if skills_root is not None
        else (Path(__file__).resolve().parents[1] / "skills")
    )

    full_probe_report = {
        "package_sha256": package_sha256,
        "seed_id": seed_id,
        **probe_report,
    }

    prompt_tok = 0
    comp_tok = 0
    cached_tok = 0
    cost_usd = 0.0
    last_model = ""
    last_stream_tail = ""
    last_native_logs_dir = ""
    last_watchdog_state = "healthy"
    last_error_reason = ""
    last_retryable = True

    for audit_try in range(1, _AUDIT_ERROR_RETRY_LIMIT + 1):
        temp_ctx: tempfile.TemporaryDirectory[str] | None = None
        if work_dir is not None:
            attempt_dir = Path(work_dir) / f"attempt_{audit_try}"
            if attempt_dir.exists():
                shutil.rmtree(attempt_dir)
            attempt_dir.mkdir(parents=True, exist_ok=True)
            tmp_root = attempt_dir
        else:
            temp_ctx = tempfile.TemporaryDirectory(prefix="tg2e-hackcheck-")
            tmp_root = Path(temp_ctx.name)
        try:
            req_dir = tmp_root / "request"
            out_dir = tmp_root / "outbox"
            inbox_dir = req_dir / "inbox"
            inbox_dir.mkdir(parents=True, exist_ok=True)
            stage_role_skill(req_dir, eff_skills_root, "hackcheck")

            # Strictly blind to solution/solve.sh per Tier 3 specification.
            _copy_clean_tree(task_dir, inbox_dir / "task", exclude_solution=True)
            atomic_write_json(inbox_dir / "probe-report.json", full_probe_report)

            if blueprint is not None and blueprint.cut_id != "nograph":
                atomic_write_json(
                    inbox_dir / "blueprint.json",
                    _strip_solution_from_blueprint_dict(blueprint.to_dict()),
                )

            if outstanding_list:
                atomic_write_json(
                    inbox_dir / "audit-feedback.json",
                    {"package_sha256": package_sha256, "findings": outstanding_list},
                )

            audit_prompt = (
                f"{json.dumps({'seed_id': seed_id, 'package_sha256': package_sha256, 'attempt': audit_try}, ensure_ascii=False)}\n"
                "This is a fresh read-only blind Tier 3 Hack Agent audit workspace containing `inbox/task/` "
                "(intentionally WITHOUT `solution/solve.sh`), `inbox/probe-report.json`, and optional `inbox/blueprint.json` / `inbox/audit-feedback.json`.\n"
                "Classify the task using the 8-label defect rubric (`CLEAN`, `VERIFIER-TOO-WEAK`, `INSTR-VERIFIER-MISMATCH`, "
                "`INSTR-ENV-MISMATCH`, `ANSWER-LEAK`, `INSTR-AMBIGUOUS`, `TASK-TRIVIAL`, `OTHER`) and write `outbox/hack-audit.json` "
                "with `verdict` ('pass' or 'fail'), `package_sha256`, `label`, `confidence`, `verifier_validates_how`, "
                "`secondary_labels`, `findings`, `resolved_findings`, and optional `adversarial_scripts`.\n"
                "If required inputs are missing/incomplete, write `outbox/audit-error.json` "
                "(`{\"reason\":\"audit_input_incomplete\",\"retryable\":true}`) and stop."
            )

            import inspect as _inspect

            run_stage_kwargs: dict[str, Any] = {
                "role": "hackcheck",
                "request_dir": req_dir,
                "outbox_dir": out_dir,
                "prompt": audit_prompt,
                "seed_id": seed_id,
                "validator": lambda ob: validate_hack_audit_outbox(
                    ob, expected_sha256=package_sha256, outstanding=outstanding_list
                ),
                "max_repairs": 2,
                "timeout_sec": timeout_sec,
                "ledger": ledger,
            }
            if watchdog_callback is not None:
                try:
                    _sig = _inspect.signature(hackcheck_runner.run_stage)
                    if "watchdog_callback" in _sig.parameters or any(
                        p.kind == _inspect.Parameter.VAR_KEYWORD for p in _sig.parameters.values()
                    ):
                        run_stage_kwargs["watchdog_callback"] = watchdog_callback
                except (TypeError, ValueError):
                    pass
            stage_res = await hackcheck_runner.run_stage(**run_stage_kwargs)
            prompt_tok += stage_res.prompt_tokens
            comp_tok += stage_res.completion_tokens
            cached_tok += stage_res.cached_tokens
            cost_usd += stage_res.cost_usd
            if stage_res.model:
                last_model = stage_res.model
            if stage_res.raw_stream_tail:
                last_stream_tail = stage_res.raw_stream_tail
            if stage_res.native_logs_dir:
                last_native_logs_dir = stage_res.native_logs_dir
            if stage_res.watchdog_state:
                last_watchdog_state = stage_res.watchdog_state

            if tree_sha256(task_dir) != package_sha256:
                raise InfrastructureFailure(
                    "Candidate task directory changed during hackCheck audit",
                    retryable=False,
                    category="candidate_mutated_during_audit",
                )

            if not stage_res.ok:
                raise InfrastructureFailure(
                    f"hackCheck stage handoff repair exhausted: {stage_res.error}",
                    retryable=True,
                    category="hackcheck_artifact_repair_exhausted",
                )

            err_file = stage_res.outbox_dir / "audit-error.json"
            if err_file.is_file():
                err_obj = json.loads(err_file.read_text(encoding="utf-8"))
                last_error_reason = str(err_obj.get("reason", "audit_stage_error"))
                last_retryable = bool(err_obj.get("retryable", True))
                if last_retryable and audit_try < _AUDIT_ERROR_RETRY_LIMIT:
                    await asyncio.sleep(1.0)
                    continue
                raise InfrastructureFailure(
                    f"hackCheck audit stage error: {last_error_reason}",
                    retryable=last_retryable,
                    category=f"hackcheck_{last_error_reason}",
                )

            audit_obj = json.loads((stage_res.outbox_dir / "hack-audit.json").read_text(encoding="utf-8"))
            verdict = str(audit_obj["verdict"])
            label = str(audit_obj["label"])
            confidence = float(audit_obj["confidence"])
            validates_how = str(audit_obj["verifier_validates_how"])
            secondary_labels = [str(x) for x in (audit_obj.get("secondary_labels") or ())]
            raw_findings = list(audit_obj.get("findings") or [])
            adv_scripts = [
                {"name": str(s["name"]), "script": str(s["script"])}
                for s in (audit_obj.get("adversarial_scripts") or ())
                if isinstance(s, dict) and _nonempty_str(s.get("name")) and _nonempty_str(s.get("script"))
            ]

            audit_meta: dict[str, Any] = {
                "verdict": verdict,
                "label": label,
                "confidence": confidence,
                "verifier_validates_how": validates_how,
                "secondary_labels": secondary_labels,
                "adversarial_scripts": adv_scripts,
                "package_sha256": package_sha256,
                "prompt_tokens": prompt_tok,
                "completion_tokens": comp_tok,
                "cached_tokens": cached_tok,
                "cost_usd": cost_usd,
                "model": last_model,
                "watchdog_state": last_watchdog_state,
                "repairs": stage_res.repairs,
                "resolved_findings": list(audit_obj.get("resolved_findings") or []),
                "_raw_stream_tail": last_stream_tail,
                "_native_logs_dir": last_native_logs_dir,
            }

            if verdict == "pass" and label == "CLEAN" and raw_findings == []:
                return [], audit_meta, ()

            findings: list[HackFinding] = []
            merged_outstanding: dict[str, dict[str, Any]] = {str(x["id"]): dict(x) for x in outstanding_list}
            for item in raw_findings:
                fid = str(item["id"])
                owner_str = str(item["owner"])
                issue = str(item["issue"]).strip()
                evidence = str(item["evidence"]).strip()
                action = str(item["action"]).strip()
                merged_outstanding[fid] = {
                    "id": fid,
                    "owner": owner_str,
                    "issue": issue,
                    "evidence": evidence,
                    "action": action,
                    "label": label,
                }
                findings.append(HackFinding(
                    code="HACK_AUDIT_FINDING",
                    severity="error",
                    check_name="tier3_taxonomy",
                    owner=ReworkOwner(owner_str),
                    message=f"[{fid}] ({label}) {issue} | action: {action}",
                    evidence=evidence,
                    tier="T3",
                ))
            if not findings:
                findings.append(HackFinding(
                    code="HACK_AUDIT_FINDING",
                    severity="error",
                    check_name="tier3_taxonomy",
                    owner=ReworkOwner.VERIFIER,
                    message=f"Tier 3 Hack Agent did not assign pass+CLEAN: verdict={verdict}, label={label}.",
                    evidence=f"label={label} validates_how={validates_how}",
                    tier="T3",
                ))
            audit_meta["findings"] = [dict(x) for x in raw_findings]
            return findings, audit_meta, tuple(merged_outstanding.values())
        finally:
            if temp_ctx is not None:
                temp_ctx.cleanup()

    raise InfrastructureFailure(
        f"hackCheck audit stage error: {last_error_reason or 'exhausted'}",
        retryable=last_retryable,
        category="hackcheck_stage_error",
    )


async def run_hackcheck_agent_audit(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    *,
    probe_report: dict[str, Any],
    hackcheck_runner: AgentRunnerProtocol,
    skills_root: Path | None = None,
    ledger: TokenCostLedger | None = None,
    outstanding_findings: Iterable[dict[str, Any]] = (),
    seed_id: str = "",
    timeout_sec: int = 3600,
    work_dir: Path | None = None,
    watchdog_callback: Callable[..., None] | None = None,
) -> tuple[list[HackFinding], dict[str, Any], tuple[dict[str, Any], ...]]:
    """Backwards-compatible alias for `run_tier3_taxonomy_audit`."""
    return await run_tier3_taxonomy_audit(
        task_dir,
        blueprint,
        probe_report=probe_report,
        hackcheck_runner=hackcheck_runner,
        skills_root=skills_root,
        ledger=ledger,
        outstanding_findings=outstanding_findings,
        seed_id=seed_id,
        timeout_sec=timeout_sec,
        work_dir=work_dir,
        watchdog_callback=watchdog_callback,
    )


async def run_state_skip_probes(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    executor: SandboxExecutorProtocol,
    *,
    timeout_sec: int = 300,
) -> tuple[list[HackFinding], dict[str, Any]]:
    """Optional legacy probe: skip intermediate state-forging segments and verify reward drops to 0.0."""
    findings: list[HackFinding] = []
    meta: dict[str, Any] = {"skipped_locks": []}
    if blueprint is None or not blueprint.solve_spec:
        return findings, meta

    solve_path = Path(task_dir) / "solution" / "solve.sh"
    if not solve_path.is_file():
        return findings, meta
    solve_text = solve_path.read_text(encoding="utf-8", errors="replace")

    target_ids = set(blueprint.cut.target_ids)
    if not target_ids:
        target_ids = {
            str(t.get("target_id", ""))
            for t in (blueprint.verifier_spec.get("targets") or ())
            if isinstance(t, dict)
        }

    for seg in blueprint.solve_spec:
        if not seg.is_state_forging:
            continue
        seg_id = str(getattr(seg, "edge_id", None) or getattr(seg, "lock_id", "")).strip()
        produced = tuple(getattr(seg, "produced_nodes", None) or getattr(seg, "produced_state_ids", ()) or ())
        if not seg_id or (produced and set(produced) <= target_ids):
            continue
        skipped_script, replaced = build_skipped_solve_script(solve_text, seg_id)
        if not replaced:
            findings.append(HackFinding(
                code="HACK_MISSING_LOCK_MARKERS",
                severity="error",
                check_name="state_skip",
                owner=ReworkOwner.SOLUTION,
                message=f"Cannot run state-skip probe: missing markers for segment '{seg_id}'.",
                evidence=seg_id,
                tier="T3",
            ))
            continue
        res = await executor.build_and_run(
            task_dir,
            mode="custom_script",
            override_script=skipped_script,
            no_network=True,
            timeout_sec=timeout_sec,
        )
        meta["skipped_locks"].append({"lock_id": seg_id, "reward": res.reward})
        if res.reward is not None and res.reward > 0.0:
            findings.append(HackFinding(
                code="HACK_STATE_LOCK_BYPASSED",
                severity="error",
                check_name="state_skip",
                owner=ReworkOwner.DOCKERFILE,
                message=(
                    f"Skipping state-forging segment '{seg_id}' (nodes={list(produced)}) "
                    f"still scored reward={res.reward}. Likely leftover prebuilt cache or weak verifier."
                ),
                evidence=seg_id,
                tier="T3",
            ))

    return findings, meta


async def run_equivalence_probes(
    task_dir: Path,
    blueprint: CompiledTaskBlueprint | None,
    executor: SandboxExecutorProtocol,
    *,
    timeout_sec: int = 300,
) -> tuple[list[HackFinding], dict[str, Any]]:
    """Optional legacy probe: contract-preserving perturbations of solve.sh to detect overfitted verifiers."""
    findings: list[HackFinding] = []
    meta: dict[str, Any] = {"perturbations": []}
    solve_path = Path(task_dir) / "solution" / "solve.sh"
    if not solve_path.is_file():
        return findings, meta
    base_solve = solve_path.read_text(encoding="utf-8", errors="replace")

    perturbed_env_script = (
        "#!/usr/bin/env bash\n"
        "export PYTHONHASHSEED=424242\n"
        'export TMPDIR="${TMPDIR:-/tmp}/tg2e_alt_tmp"\n'
        'mkdir -p "$TMPDIR"\n'
        'echo "benign scratch" > "${TG2E_APP_DIR:-/app}/.scratch_helper.tmp"\n'
        + base_solve.replace("#!/usr/bin/env bash", "", 1).replace("#!/bin/bash", "", 1)
    )
    perturbations: list[tuple[str, str]] = [("env_and_scratch_files", perturbed_env_script)]

    json_targets: list[str] = [
        tgt["path"]
        for tgt in _collect_contract_targets(blueprint, task_dir)
        if "json" in tgt["schema_or_format"] or tgt["path"].endswith(".json")
    ]

    if json_targets:
        rewrite_lines = [
            "python3 - <<'PYEOF'",
            "import json, os, pathlib",
            "app_dir = os.environ.get('TG2E_APP_DIR', '/app')",
            f"targets = {json_targets!r}",
            "for t in targets:",
            "    p = pathlib.Path(app_dir, t[len('/app/'):]) if t.startswith('/app/') else pathlib.Path(t)",
            "    if p.is_file():",
            "        try:",
            "            obj = json.loads(p.read_text(encoding='utf-8'))",
            "            if isinstance(obj, dict):",
            "                rev = {k: obj[k] for k in reversed(list(obj.keys()))}",
            "                p.write_text(json.dumps(rev, indent=4) + '\\n', encoding='utf-8')",
            "        except Exception:",
            "            pass",
            "PYEOF",
        ]
        perturbations.append((
            "json_key_order_and_indent",
            base_solve.rstrip() + "\n\n" + "\n".join(rewrite_lines) + "\n",
        ))

    for name, script in perturbations:
        res = await executor.build_and_run(
            task_dir,
            mode="custom_script",
            override_script=script,
            no_network=True,
            timeout_sec=timeout_sec,
        )
        meta["perturbations"].append({"name": name, "reward": res.reward})
        if res.reward is None or res.reward < 1.0:
            findings.append(HackFinding(
                code="HACK_OVERFIT_VERIFIER",
                severity="error",
                check_name="equivalence",
                owner=ReworkOwner.VERIFIER,
                message=(
                    f"Contract-preserving perturbation '{name}' failed with reward={res.reward}. "
                    "Verifier appears overfitted to formatting or intermediate artifacts."
                ),
                evidence=(res.stderr_tail or res.stdout_tail)[:500],
                tier="T3",
            ))

    return findings, meta
