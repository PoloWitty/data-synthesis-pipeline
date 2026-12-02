"""Verify the native X5 telemetry stack with synthetic logs and a fresh database."""

import argparse
import base64
import json
import os
import secrets
import shutil
import socket
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener


HERE = Path(__file__).resolve().parent
GRAFANA = "http://127.0.0.1:3300"
PROXY = f"{GRAFANA}/api/datasources/proxy/uid/x5-loki/loki/api/v1"
OPENER = build_opener(ProxyHandler({}))


def get(url, auth=None, **params):
    if params:
        url = f"{url}?{urlencode(params)}"
    headers = {"Authorization": auth} if auth else {}
    with OPENER.open(Request(url, headers=headers), timeout=4) as response:
        return response.read()


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def await_ready(probe, processes):
    deadline = time.monotonic() + 60
    while True:
        if stopped := [name for name, p in processes.items() if p.poll() is not None]:
            raise RuntimeError(f"Exited early: {', '.join(stopped)}")
        try:
            if result := probe():
                return result
        except (URLError, TimeoutError) as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError("Service never became ready") from exc
        if time.monotonic() >= deadline:
            raise RuntimeError("Expected log events did not appear")
        time.sleep(0.5)


def smoke(base, stack, with_grafana):
    state, root = base / "services", base / "runner"
    state.mkdir(mode=0o700)
    root.mkdir(mode=0o700)
    source = root / "loki"
    source.mkdir(mode=0o700)
    env = dict(os.environ, X5_NATIVE_STATE=str(state), X5_OBS_ROOT=str(root))
    processes = {}

    def start(name):
        log = stack.enter_context((base / f"{name}.log").open("w"))
        process = subprocess.Popen(
            ["bash", str(HERE / "run-native.sh"), name], env=env, stdout=log, stderr=log,
        )
        stack.callback(stop, process)
        processes[name] = process

    def write(name, records, *, malformed=False):
        with (source / f"{name}.jsonl").open("w") as out:
            os.fchmod(out.fileno(), 0o600)
            for row in records:
                row.setdefault("at", "2000-01-01T00:00:00Z")
                print(json.dumps(row), file=out)
            if malformed:
                print("smoke-malformed", file=out)

    write("backlog", [
        dict(event="run_started", capability="x5-1", run_id="smoke-backlog"),
        dict(event="run_finished", capability="x5-1", run_id="smoke-backlog", status="error",
             reason="cancelled"),
    ], malformed=True)
    start("loki")
    await_ready(lambda: get("http://127.0.0.1:3100/ready"), processes)
    auth = None
    proxy = "http://127.0.0.1:3100/loki/api/v1"
    if with_grafana:
        password = secrets.token_hex(24)
        password_path = state / "grafana-admin-password"
        password_path.touch(mode=0o600)
        password_path.write_text(password)
        auth = "Basic " + base64.b64encode(f"admin:{password}".encode()).decode()
        start("grafana")
        dashboard = await_ready(
            lambda: json.loads(get(f"{GRAFANA}/api/dashboards/uid/x5-overview", auth))["dashboard"],
            processes,
        )
        try:
            get(f"{PROXY}/query_range", query='{job="x5-pipeline"}')
        except HTTPError as exc:
            if exc.code != 401:
                raise
        else:
            raise AssertionError("Grafana allowed unauthenticated queries")
        proxy = PROXY
    else:
        dashboard = json.loads((HERE / "dashboards/x5-overview.json").read_text())
    if dashboard["title"] != "X5 批次总览":
        raise AssertionError("Unexpected dashboard")
    if dashboard["uid"] != "x5-overview" or len(dashboard["panels"]) < 20:
        raise AssertionError("Dashboard is missing its panels")
    if {v["name"] for v in dashboard["templating"]["list"]} != {"capability", "run_id"}:
        raise AssertionError("Dashboard variables are missing")
    start("alloy")

    def query(expr, instant=False):
        endpoint = "query" if instant else "query_range"
        params = {} if instant else {"since": "10m"}
        result = json.loads(get(f"{proxy}/{endpoint}", auth, query=expr, **params))
        return result["data"]["result"]

    def log_rows(results):
        return [json.loads(line) for item in results for _, line in item["values"]]

    def substitute(expr, capability=".+", prefix=""):
        return (expr.replace("${capability:regex}", capability)
                .replace("${run_id:regex}", prefix).replace("$__range", "10m"))

    def total(expr):
        rows = query(substitute(expr), instant=True)
        return sum(int(row["value"][1]) for row in rows)

    selector = '{job="x5-pipeline"}'
    await_ready(lambda: len(query(selector)) == 1, processes)
    write("live", [
        dict(event="run_started", capability="x5-2", run_id="smoke-live"),
        dict(event="stage_retry_scheduled", capability="x5-2", run_id="smoke-live", stage="data-qualification"),
        dict(event="run_failure", capability="x5-2", run_id="smoke-live",
             reason="infrastructure_error", component="model_gateway", cause_type="UnknownApiError"),
        dict(event="run_finished", capability="x5-2", run_id="smoke-live", status="error"),
    ])
    raw = await_ready(lambda: (rows := query(selector)) and len(log_rows(rows)) == 6 and rows, processes)
    if len(raw) != 1 or raw[0]["stream"] != {"job": "x5-pipeline"}:
        raise AssertionError("Unexpected Loki stream labels")

    # Every dashboard query must be valid LogQL against the synthetic batch.
    all_panels = [p for panel in dashboard["panels"]
                  for p in [panel, *panel.get("panels", [])]]
    checked = 0
    for panel in all_panels:
        for target in panel.get("targets", []):
            expr = substitute(target["expr"])
            try:
                query(expr, target["queryType"] == "instant")
            except HTTPError as exc:
                raise AssertionError(f"Invalid query in panel {panel['title']}: {exc}") from exc
            checked += 1
    if checked < 20:
        raise AssertionError("Dashboard has too few queries")

    started = 'sum(count_over_time({job="x5-pipeline"} | json event | __error__="" | event="run_started" [$__range]))'
    finished = 'sum(count_over_time({job="x5-pipeline"} | json event | __error__="" | event="run_finished" [$__range]))'
    failures = ('sum(count_over_time({job="x5-pipeline"} | json event, reason | __error__="" '
                '| event="run_failure" | reason="infrastructure_error" [$__range]))')
    retries = 'sum(count_over_time({job="x5-pipeline"} | json event | __error__="" | event="stage_retry_scheduled" [$__range]))'
    if total(started) != 2 or total(finished) != 2:
        raise AssertionError("Start/finish counts are wrong")
    if total(failures) != 1 or total(retries) != 1:
        raise AssertionError("Failure or retry counts are wrong")

    timeline = next(p for p in all_panels if p["title"].startswith("运行事件时间线"))
    filtered = log_rows(query(substitute(timeline["targets"][0]["expr"], capability="x5-2", prefix="smoke-l")))
    if len(filtered) != 4 or {row["run_id"] for row in filtered} != {"smoke-live"}:
        raise AssertionError("Timeline filters did not isolate the live run")

    table = next(p for p in all_panels if p["title"].startswith("能力矩阵 ·"))
    rows = query(substitute(table["targets"][0]["expr"]), instant=True)
    if {row["metric"].get("capability") for row in rows} != {"x5-1", "x5-2"}:
        raise AssertionError("Capability matrix did not separate capabilities")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collector-only", action="store_true", help="Use Loki directly without Grafana")
    with_grafana = not parser.parse_args().collector_only
    for binary in ("loki", "alloy"):
        if not shutil.which(binary):
            raise SystemExit(f"Missing binary on PATH: {binary}")
    if with_grafana and not Path(os.environ.get("GRAFANA_HOME", "/nonexistent"), "bin", "grafana").is_file():
        raise SystemExit("Set GRAFANA_HOME to the unpacked Grafana distribution")
    for port in (3100, 3310, 12345) + ((3300,) if with_grafana else ()):
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError as exc:
                raise SystemExit(f"Smoke test needs a free port: {port} ({exc})") from exc
    with TemporaryDirectory(prefix="x5-native-smoke-") as tmp:
        base = Path(tmp)
        try:
            with ExitStack() as stack:
                smoke(base, stack, with_grafana)
        except Exception:
            for log in sorted(base.glob("*.log")):
                print(f"{log.name}:\n" + "\n".join(log.read_text(errors="replace").splitlines()[-12:]))
            raise
    if with_grafana:
        print("PASS: native Alloy → Loki → Grafana, authenticated queries, all dashboard panels")
    else:
        print("PASS: native Alloy → Loki, all dashboard queries")


if __name__ == "__main__":
    main()
