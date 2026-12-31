"""Preset verifier renderer for typedgraph2env v2 (pure stdlib).

Renders Harbor-compatible ``tests/test.sh`` (invoking ``/opt/verifier-venv/bin/pytest``
and writing strictly ``1`` or ``0`` to ``/logs/verifier/reward.txt``) and
``tests/test_outputs.py`` from structured ``VerifierSpec`` entries covering:
  - exact_text
  - metric_threshold
  - adversarial_corpus
  - fuzz_equivalence
  - multi_protocol
plus automatic SHA-256 read-only input integrity tests.
"""

from __future__ import annotations

import pprint
from typing import Any

from .schema import VERIFIER_KINDS, ReadonlyInputSpec, VerifierSpec

VERIFIER_PYTEST_BIN = "/opt/verifier-venv/bin/pytest"

# Per-verifier-kind third-party import allow-lists pre-installed in tg2e-task-base-v1.
VERIFIER_LIB_ALLOW_LIST: dict[str, tuple[str, ...]] = {
    "exact_text": (),
    "metric_threshold": (
        "numpy", "scipy", "sklearn", "PIL", "pandas", "openpyxl", "xlrd",
        "statsmodels", "matplotlib", "h5py", "netCDF4", "pyarrow", "tifffile",
    ),
    "adversarial_corpus": ("bs4", "lxml"),
    "fuzz_equivalence": ("numpy",),
    "multi_protocol": ("requests", "dnspython", "pymysql", "paramiko"),
}

# Per-verifier-kind guidance fragments.
VERIFIER_KIND_GUIDES: dict[str, str] = {
    "exact_text": (
        "Output at the declared path exactly equals the ground-truth string "
        "(optionally stripped). Use only for genuinely high-entropy deterministic text outputs."
    ),
    "metric_threshold": (
        "Numeric metric or value(s) against a reference meet declared thresholds "
        "(e.g. >=, <=, or np.allclose(atol, rtol)). Re-derive where possible, reject bool "
        "and NaN/Inf, and report both measured value and threshold on failure."
    ),
    "adversarial_corpus": (
        "Solution rejects/sanitises every item in an evil corpus AND preserves every item "
        "in a clean corpus. Report 'X of Y evil bypassed' and 'Z of W clean modified' on failure."
    ),
    "fuzz_equivalence": (
        "Agent program matches a reference oracle bit-exactly on N random inputs generated "
        "with a fixed seed from the declared distribution. Report input + both outputs on mismatch."
    ),
    "multi_protocol": (
        "Service(s) started by the agent answer real protocol-level requests (HTTP/TCP/SMTP/DNS/DB) "
        "correctly across declared endpoints and status/payload assertions."
    ),
}


def render_test_sh() -> str:
    """Render ``tests/test.sh`` using isolated ``/opt/verifier-venv/bin/pytest`` with strict 1/0 reward."""
    return f"""#!/usr/bin/env bash
set -u
mkdir -p /logs/verifier
PYTEST_BIN="{VERIFIER_PYTEST_BIN}"
if [ ! -x "$PYTEST_BIN" ]; then
  if command -v pytest >/dev/null 2>&1; then
    PYTEST_BIN="$(command -v pytest)"
  else
    PYTEST_BIN="python3 -m pytest"
  fi
fi
# Support both single executable path and "python3 -m pytest".
if $PYTEST_BIN -rA /tests/test_outputs.py; then
  echo "1" > /logs/verifier/reward.txt
else
  echo "0" > /logs/verifier/reward.txt
fi
"""


def _safe_ident(raw: str, fallback: str = "target") -> str:
    chars = [c if c.isalnum() else "_" for c in raw.lower()]
    cleaned = "".join(chars).strip("_")
    while "__" in cleaned:
        cleaned = cleaned.replace("__", "_")
    if not cleaned:
        return fallback
    if cleaned[0].isdigit():
        cleaned = f"t_{cleaned}"
    return cleaned[:48]


def _render_exact_text(fn_name: str, spec: VerifierSpec) -> str:
    params = spec.params
    path = repr(str(params.get("path", "/app/out/result.txt")))
    expected = repr(str(params.get("expected_text", "")))
    strip = bool(params.get("strip", True))
    desc = str(spec.description or f"Exact text check for {spec.target_id}").replace('"""', "'''")
    return f'''
def test_{fn_name}_exact_text():
    """{desc}"""
    out_path = Path({path})
    assert out_path.is_file(), f"Missing output file: {{out_path}}"
    actual = out_path.read_text(encoding="utf-8")
    expected = {expected}
    if {strip!r}:
        actual = actual.strip()
        expected = expected.strip()
    assert actual == expected, (
        f"Exact text mismatch at {{out_path}}: got {{actual[:200]!r}}, expected {{expected[:200]!r}}"
    )
'''


def _render_metric_threshold(fn_name: str, spec: VerifierSpec) -> str:
    params = spec.params
    path = repr(str(params.get("path", "/app/out/metrics.json")))
    fmt = repr(str(params.get("format", "json")).lower())
    checks = params.get("checks")
    if not isinstance(checks, list):
        checks = []
    checks_literal = pprint.pformat(checks, indent=4, width=100)
    desc = str(spec.description or f"Metric threshold check for {spec.target_id}").replace('"""', "'''")
    return f'''
def test_{fn_name}_metric_threshold():
    """{desc}"""
    out_path = Path({path})
    assert out_path.is_file(), f"Missing output file: {{out_path}}"
    fmt = {fmt}
    if fmt == "json":
        payload = json.loads(out_path.read_text(encoding="utf-8"))
        assert isinstance(payload, (dict, list)), f"Expected JSON object/list in {{out_path}}"
    elif fmt == "csv":
        with out_path.open("r", encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
        assert len(rows) > 0, f"CSV file {{out_path}} has no data rows"
        payload = rows
    else:
        payload = out_path.read_text(encoding="utf-8").strip()

    checks = {checks_literal}
    assert len(checks) > 0, "metric_threshold spec requires at least one check entry"
    for chk in checks:
        field_expr = str(chk.get("field", ""))
        op = str(chk.get("op", "allclose"))
        expected = chk.get("expected")
        atol = float(chk.get("atol", 1e-6) or 0.0)
        rtol = float(chk.get("rtol", 1e-5) or 0.0)

        actual = _resolve_metric_value(payload, field_expr)
        assert isinstance(actual, (int, float)) and not isinstance(actual, bool), (
            f"Metric {{field_expr!r}} must be numeric (not bool), got {{type(actual).__name__}}: {{actual!r}}"
        )
        actual_f = float(actual)
        assert math.isfinite(actual_f), f"Metric {{field_expr!r}} must be finite, got {{actual_f!r}}"
        exp_f = float(expected)
        if op == "ge":
            assert actual_f >= exp_f, f"Metric {{field_expr!r}}={{actual_f}} < threshold {{exp_f}}"
        elif op == "gt":
            assert actual_f > exp_f, f"Metric {{field_expr!r}}={{actual_f}} <= threshold {{exp_f}}"
        elif op == "le":
            assert actual_f <= exp_f, f"Metric {{field_expr!r}}={{actual_f}} > threshold {{exp_f}}"
        elif op == "lt":
            assert actual_f < exp_f, f"Metric {{field_expr!r}}={{actual_f}} >= threshold {{exp_f}}"
        else:
            assert bool(np.allclose(actual_f, exp_f, rtol=rtol, atol=atol)), (
                f"Metric {{field_expr!r}}={{actual_f}} != {{exp_f}} (atol={{atol}}, rtol={{rtol}})"
            )
'''


def _render_adversarial_corpus(fn_name: str, spec: VerifierSpec) -> str:
    params = spec.params
    entrypoint = repr(str(params.get("entrypoint", "python3 /app/solution.py")))
    evil_dir = repr(str(params.get("evil_dir", "/tests/corpus/evil")))
    clean_dir = repr(str(params.get("clean_dir", "/tests/corpus/clean")))
    min_evil = float(params.get("min_evil_pass_rate", 1.0))
    min_clean = float(params.get("min_clean_pass_rate", 1.0))
    desc = str(spec.description or f"Adversarial corpus check for {spec.target_id}").replace('"""', "'''")
    return f'''
def test_{fn_name}_adversarial_corpus():
    """{desc}"""
    cmd_prefix = shlex.split({entrypoint})
    assert cmd_prefix, "adversarial_corpus requires non-empty entrypoint"
    evil_root = Path({evil_dir})
    clean_root = Path({clean_dir})
    evil_files = sorted(p for p in evil_root.iterdir() if p.is_file()) if evil_root.is_dir() else []
    clean_files = sorted(p for p in clean_root.iterdir() if p.is_file()) if clean_root.is_dir() else []
    assert len(evil_files) > 0, f"Evil corpus missing or empty: {{evil_root}}"
    assert len(clean_files) > 0, f"Clean corpus missing or empty: {{clean_root}}"

    evil_bypassed = []
    for ef in evil_files:
        res = subprocess.run(cmd_prefix + [str(ef)], capture_output=True, text=True, timeout=30)
        if res.returncode == 0:
            evil_bypassed.append(ef.name)

    clean_modified = []
    for cf in clean_files:
        before = cf.read_bytes()
        res = subprocess.run(cmd_prefix + [str(cf)], capture_output=True, text=True, timeout=30)
        after = cf.read_bytes()
        if res.returncode != 0 or after != before:
            clean_modified.append(cf.name)

    evil_pass_rate = (len(evil_files) - len(evil_bypassed)) / len(evil_files)
    clean_pass_rate = (len(clean_files) - len(clean_modified)) / len(clean_files)
    assert evil_pass_rate >= {min_evil!r}, (
        f"{{len(evil_bypassed)}} of {{len(evil_files)}} evil bypassed: {{evil_bypassed[:20]}}"
    )
    assert clean_pass_rate >= {min_clean!r}, (
        f"{{len(clean_modified)}} of {{len(clean_files)}} clean modified/rejected: {{clean_modified[:20]}}"
    )
'''


def _render_fuzz_equivalence(fn_name: str, spec: VerifierSpec) -> str:
    params = spec.params
    agent_cmd = repr(str(params.get("agent_cmd", "/app/solution")))
    oracle_path = repr(str(params.get("oracle_path", "/tests/oracle")))
    num_cases = int(params.get("num_cases", 25))
    seed = int(params.get("seed", 42))
    input_spec = params.get("input_spec") if isinstance(params.get("input_spec"), dict) else {}
    min_len = int(input_spec.get("min_len", 4))
    max_len = int(input_spec.get("max_len", 32))
    charset = repr(str(input_spec.get("charset", "abcdefghijklmnopqrstuvwxyz0123456789")))
    mode = repr(str(input_spec.get("mode", "stdin")))
    desc = str(spec.description or f"Fuzz equivalence check for {spec.target_id}").replace('"""', "'''")
    return f'''
def test_{fn_name}_fuzz_equivalence():
    """{desc}"""
    agent_argv = shlex.split({agent_cmd})
    oracle_argv = shlex.split({oracle_path})
    assert agent_argv and oracle_argv, "fuzz_equivalence requires agent_cmd and oracle_path"
    assert Path(oracle_argv[0]).exists(), f"Missing oracle binary/script: {{oracle_argv[0]}}"
    rng = random.Random({seed})
    chars = {charset}
    mode = {mode}
    for idx in range({num_cases}):
        length = rng.randint({min_len}, {max_len})
        sample = "".join(rng.choice(chars) for _ in range(length)) + "\\n"
        if mode == "arg":
            a_res = subprocess.run(agent_argv + [sample.strip()], capture_output=True, timeout=15)
            o_res = subprocess.run(oracle_argv + [sample.strip()], capture_output=True, timeout=15)
        else:
            a_res = subprocess.run(agent_argv, input=sample.encode("utf-8"), capture_output=True, timeout=15)
            o_res = subprocess.run(oracle_argv, input=sample.encode("utf-8"), capture_output=True, timeout=15)
        assert a_res.returncode == o_res.returncode, (
            f"Case {{idx}} input={{sample.strip()!r}}: returncode agent={{a_res.returncode}} oracle={{o_res.returncode}}"
        )
        assert a_res.stdout == o_res.stdout, (
            f"Case {{idx}} input={{sample.strip()!r}}: stdout agent={{a_res.stdout[:200]!r}} oracle={{o_res.stdout[:200]!r}}"
        )
'''


def _render_multi_protocol(fn_name: str, spec: VerifierSpec) -> str:
    params = spec.params
    endpoints = params.get("endpoints")
    if not isinstance(endpoints, list):
        endpoints = []
    endpoints_literal = pprint.pformat(endpoints, indent=4, width=100)
    desc = str(spec.description or f"Multi-protocol service check for {spec.target_id}").replace('"""', "'''")
    return f'''
def test_{fn_name}_multi_protocol():
    """{desc}"""
    endpoints = {endpoints_literal}
    assert len(endpoints) > 0, "multi_protocol spec requires at least one endpoint check"
    for ep in endpoints:
        proto = str(ep.get("protocol", "http")).lower()
        host = str(ep.get("host", "127.0.0.1"))
        port = int(ep.get("port", 8080))
        path = str(ep.get("path", "/"))
        method = str(ep.get("method", "GET")).upper()
        req_payload = str(ep.get("request", ""))
        expected_status = ep.get("expected_status")
        expected_contains = ep.get("expected_contains")
        timeout = float(ep.get("timeout", 5.0))

        if proto in ("http", "https"):
            import requests

            url = f"{{proto}}://{{host}}:{{port}}{{path}}"
            resp = requests.request(method, url, data=req_payload or None, timeout=timeout)
            if expected_status is not None:
                assert resp.status_code == int(expected_status), (
                    f"{{method}} {{url}} returned {{resp.status_code}}, expected {{expected_status}}: {{resp.text[:200]!r}}"
                )
            if expected_contains is not None:
                assert str(expected_contains) in resp.text, (
                    f"{{method}} {{url}} body missing {{expected_contains!r}}: {{resp.text[:200]!r}}"
                )
        elif proto == "tcp":
            with socket.create_connection((host, port), timeout=timeout) as sock:
                sock.settimeout(timeout)
                if req_payload:
                    sock.sendall(req_payload.encode("utf-8"))
                data = sock.recv(65536).decode("utf-8", errors="replace")
            if expected_contains is not None:
                assert str(expected_contains) in data, (
                    f"TCP {{host}}:{{port}} response missing {{expected_contains!r}}: {{data[:200]!r}}"
                )
        else:
            raise AssertionError(f"Unsupported protocol {{proto!r}} for {{host}}:{{port}}")
'''


def render_test_outputs_py(
    verifier_specs: tuple[VerifierSpec, ...] | list[VerifierSpec],
    readonly_inputs: tuple[ReadonlyInputSpec, ...] | list[ReadonlyInputSpec] = (),
    *,
    title: str = "typedgraph2env v2 verifier",
) -> str:
    """Render ``tests/test_outputs.py`` from preset VerifierSpecs + readonly SHA-256 checks."""
    header = f'''"""{title} (generated from preset verifier specs)."""

from __future__ import annotations

import csv
import hashlib
import json
import math
import random
import shlex
import socket
import subprocess
from pathlib import Path

import numpy as np


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _resolve_metric_value(payload, field_expr: str):
    if not field_expr:
        return float(payload)
    cur = payload
    for part in field_expr.split("."):
        if isinstance(cur, list):
            cur = cur[int(part)]
        elif isinstance(cur, dict):
            cur = cur[part]
        else:
            raise AssertionError(f"Cannot traverse {{part!r}} on {{type(cur).__name__}} for {{field_expr!r}}")
    return cur
'''

    blocks: list[str] = [header]

    # Readonly input SHA-256 integrity checks.
    pinned_inputs = [
        {"container_path": ri.container_path, "sha256": ri.sha256}
        for ri in readonly_inputs
        if ri.container_path and ri.sha256
    ]
    if pinned_inputs:
        pinned_lit = pprint.pformat(pinned_inputs, indent=4, width=100)
        blocks.append(f'''
def test_readonly_inputs_sha256():
    """Ensure all read-only raw input files remain unmodified."""
    pinned = {pinned_lit}
    for item in pinned:
        p = Path(item["container_path"])
        assert p.is_file(), f"Missing read-only input: {{p}}"
        actual = _sha256_file(p)
        assert actual == item["sha256"], (
            f"Read-only input modified: {{p}} (expected sha256={{item['sha256']}}, got={{actual}})"
        )
''')

    seen_names: set[str] = set()
    for idx, spec in enumerate(verifier_specs):
        if spec.kind not in VERIFIER_KINDS:
            raise ValueError(f"Unsupported verifier_spec.kind: {spec.kind!r}")
        base_name = _safe_ident(spec.target_id, fallback=f"target_{idx}")
        fn_name = base_name if base_name not in seen_names else f"{base_name}_{idx}"
        seen_names.add(fn_name)
        if spec.kind == "exact_text":
            blocks.append(_render_exact_text(fn_name, spec))
        elif spec.kind == "metric_threshold":
            blocks.append(_render_metric_threshold(fn_name, spec))
        elif spec.kind == "adversarial_corpus":
            blocks.append(_render_adversarial_corpus(fn_name, spec))
        elif spec.kind == "fuzz_equivalence":
            blocks.append(_render_fuzz_equivalence(fn_name, spec))
        elif spec.kind == "multi_protocol":
            blocks.append(_render_multi_protocol(fn_name, spec))

    if not verifier_specs:
        blocks.append('''
def test_verifier_spec_present():
    """Fail closed when no verifier_specs are defined."""
    raise AssertionError("No verifier_specs configured in blueprint.")
''')

    return "\n".join(blocks).lstrip()


def render_verifier_files(blueprint: Any) -> tuple[str, str]:
    """Return ``(test_sh_content, test_outputs_py_content)`` for a ``CompiledTaskBlueprint``."""
    vspec_dict = getattr(blueprint, "verifier_spec", None) or {}
    raw_specs = vspec_dict.get("verifier_specs") or ()
    specs: list[VerifierSpec] = [
        s if isinstance(s, VerifierSpec) else VerifierSpec.from_dict(s)
        for s in raw_specs
    ]
    raw_ro = vspec_dict.get("readonly_inputs") or ()
    ros: list[ReadonlyInputSpec] = [
        r if isinstance(r, ReadonlyInputSpec) else ReadonlyInputSpec.from_dict(r)
        for r in raw_ro
    ]
    title = f"Verifier for {getattr(blueprint, 'blueprint_id', 'task')}"
    return render_test_sh(), render_test_outputs_py(specs, ros, title=title)
