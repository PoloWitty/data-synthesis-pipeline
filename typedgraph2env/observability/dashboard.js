"use strict";

(() => {
  const POLL_INTERVAL_MS = 3000;
  const STAGE_DEFS = [
    { key: "graph_build", label: "构图", aliases: ["graph_build", "graph", "构图"] },
    { key: "compile_sample", label: "编译采样", aliases: ["compile_sample", "compile", "cut", "编译采样"] },
    { key: "task_build", label: "构建", aliases: ["task_build", "build", "构建"] },
    { key: "hackcheck", label: "hackCheck", aliases: ["hackcheck", "hack_check"] },
    { key: "calibration", label: "校准", aliases: ["calibration", "calibrate", "rollout", "校准"] },
  ];

  const expandedRuns = new Set();
  const renderedCards = new Map();
  let latestPayload = null;
  let pollInFlight = false;

  const els = {
    live: document.getElementById("live"),
    running: document.getElementById("running"),
    watch: document.getElementById("watch"),
    passed: document.getElementById("passed"),
    failed: document.getElementById("failed"),
    yieldRate: document.getElementById("yield"),
    cost: document.getElementById("cost"),
    controlStatus: document.getElementById("control-status"),
    syncStatus: document.getElementById("sync-status"),
    search: document.getElementById("search"),
    filter: document.getElementById("filter"),
    pillarFilter: document.getElementById("pillar-filter"),
    ablationFilter: document.getElementById("ablation-filter"),
    runs: document.getElementById("runs"),
  };

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function fmtInt(val) {
    const num = Number(val);
    if (!Number.isFinite(num)) {
      return "0";
    }
    return Math.round(num).toLocaleString("en-US");
  }

  function fmtTokens(val) {
    const num = Number(val);
    if (!Number.isFinite(num) || num === 0) {
      return "0";
    }
    if (num >= 1_000_000) {
      return `${(num / 1_000_000).toFixed(2)}M`;
    }
    if (num >= 1_000) {
      return `${(num / 1_000).toFixed(1)}k`;
    }
    return String(Math.round(num));
  }

  function fmtCost(val) {
    const num = Number(val);
    if (!Number.isFinite(num)) {
      return "$0.0000";
    }
    return `$${num.toFixed(4)}`;
  }

  function fmtDuration(sec) {
    const num = Number(sec);
    if (!Number.isFinite(num) || num < 0) {
      return "—";
    }
    if (num < 60) {
      return `${num.toFixed(1)}s`;
    }
    const mins = Math.floor(num / 60);
    const rem = Math.round(num % 60);
    return `${mins}m${String(rem).padStart(2, "0")}s`;
  }

  function fmtTime(iso) {
    if (!iso) {
      return "—";
    }
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) {
      return String(iso);
    }
    return d.toLocaleTimeString("zh-CN", { hour12: false });
  }

  function fmtYield(rate) {
    if (rate === null || rate === undefined || rate === "") {
      return "—";
    }
    const num = Number(rate);
    if (!Number.isFinite(num)) {
      return String(rate);
    }
    const pct = num <= 1 ? num * 100 : num;
    return `${pct.toFixed(1)}%`;
  }

  function fmtControlState(state) {
    if (!state) {
      return "未启用";
    }
    if (typeof state === "string") {
      return state;
    }
    const parts = [];
    if (state.status) {
      parts.push(String(state.status));
    }
    if (state.sandbox_id || state.id) {
      parts.push(String(state.sandbox_id || state.id));
    }
    if (state.healthy === true) {
      parts.push("healthy");
    } else if (state.healthy === false) {
      parts.push("unhealthy");
    }
    return parts.length > 0 ? parts.join(" · ") : JSON.stringify(state);
  }

  function fmtTraceSync(sync) {
    if (!sync) {
      return "未配置";
    }
    if (typeof sync === "string") {
      return sync;
    }
    const parts = [];
    if (sync.status) {
      parts.push(String(sync.status));
    }
    if (sync.file_count !== undefined && sync.file_count !== null) {
      parts.push(`${fmtInt(sync.file_count)} 文件`);
    } else if (sync.synced_count !== undefined) {
      const pending = sync.pending_count !== undefined ? ` / 待传 ${sync.pending_count}` : "";
      parts.push(`已同步 ${sync.synced_count}${pending}`);
    }
    if (sync.last_summary && typeof sync.last_summary === "object") {
      const uploaded = sync.last_summary.uploaded ?? sync.last_summary.synced;
      if (uploaded !== undefined) {
        parts.push(`上传 ${uploaded}`);
      }
    }
    const ts = sync.last_sync_at || sync.updated_at;
    if (ts) {
      parts.push(fmtTime(ts));
    }
    return parts.length > 0 ? parts.join(" · ") : JSON.stringify(sync);
  }

  function normalizeStatusBucket(status) {
    const raw = String(status || "").toLowerCase();
    if (["running", "active", "in_progress", "queued", "pending", "retrying"].includes(raw)) {
      return "running";
    }
    if (["watch", "warning", "warn", "stale", "runner_stale", "watchdog_alert", "suspected_stall"].includes(raw)) {
      return "watch";
    }
    if (["passed", "pass", "published", "completed", "complete", "success", "succeeded", "ok", "done"].includes(raw)) {
      return "passed";
    }
    if (["failed", "fail", "error", "rejected", "blocked", "timeout", "aborted"].includes(raw)) {
      return "failed";
    }
    return "idle";
  }

  function badgeClassForBucket(bucket) {
    if (bucket === "passed") return "badge-ok";
    if (bucket === "watch") return "badge-warn";
    if (bucket === "failed") return "badge-err";
    if (bucket === "running") return "badge-run";
    return "badge-idle";
  }

  function normalizeStageKey(stageName) {
    const norm = String(stageName || "").trim().toLowerCase();
    for (const def of STAGE_DEFS) {
      if (def.aliases.some((a) => a.toLowerCase() === norm)) {
        return def.key;
      }
    }
    return norm;
  }

  function normalizeStageState(state) {
    const raw = String(state || "").toLowerCase();
    if (["passed", "pass", "done", "completed", "complete", "success", "ok"].includes(raw)) {
      return { code: "passed", symbol: "✓" };
    }
    if (["failed", "fail", "error", "rejected", "blocked", "timeout"].includes(raw)) {
      return { code: "failed", symbol: "✗" };
    }
    if (["running", "active", "rework", "retrying", "in_progress", "pending"].includes(raw)) {
      return { code: "running", symbol: "↻" };
    }
    return { code: "idle", symbol: "·" };
  }

  function hasWatchdogAlert(run) {
    if (normalizeStatusBucket(run.status) === "watch") {
      return true;
    }
    if (!Array.isArray(run.executions)) {
      return false;
    }
    return run.executions.some((ex) => {
      if (!ex) return false;
      const wd = String(ex.watchdog || "").toLowerCase();
      return (
        wd === "suspected_stall" ||
        wd.includes("warn") ||
        wd.includes("stale") ||
        wd.includes("stall") ||
        wd.includes("alert") ||
        wd.includes("fail") ||
        wd.includes("dead")
      );
    });
  }

  function matchesFilters(run) {
    const q = (els.search.value || "").trim().toLowerCase();
    const statusFilter = els.filter.value;
    const pillarFilter = els.pillarFilter.value;
    const ablationFilter = els.ablationFilter.value;

    if (pillarFilter && String(run.pillar || "") !== pillarFilter) {
      return false;
    }
    if (ablationFilter && String(run.ablation_mode || "") !== ablationFilter) {
      return false;
    }
    if (statusFilter) {
      const bucket = normalizeStatusBucket(run.status);
      if (statusFilter === "watch") {
        if (!hasWatchdogAlert(run)) {
          return false;
        }
      } else if (bucket !== statusFilter && String(run.status || "").toLowerCase() !== statusFilter) {
        return false;
      }
    }
    if (q) {
      const haystack = [
        run.run_id,
        run.seed_id,
        run.phase,
        run.status,
        run.pillar,
        run.ablation_mode,
        run.release_digest,
      ]
        .filter(Boolean)
        .join(" ")
        .toLowerCase();
      if (!haystack.includes(q)) {
        return false;
      }
    }
    return true;
  }

  function syncSelectOptions(selectEl, values) {
    const current = selectEl.value;
    const existing = new Set(Array.from(selectEl.options).map((o) => o.value));
    for (const val of values) {
      if (val && !existing.has(val)) {
        const opt = el("option", null, val);
        opt.value = val;
        selectEl.appendChild(opt);
        existing.add(val);
      }
    }
    selectEl.value = current;
  }

  function renderSummary(payload) {
    const counts = payload.counts || {};
    els.running.textContent = fmtInt(counts.running);
    els.watch.textContent = fmtInt(counts.watch);
    els.passed.textContent = fmtInt(counts.passed);
    els.failed.textContent = fmtInt(counts.failed);

    els.yieldRate.textContent = fmtYield(counts.yield_rate);

    const totals = (payload.cost_ledger && payload.cost_ledger.totals) || {};
    const promptCount = Number(totals.prompt_tokens || 0);
    const compCount = Number(totals.completion_tokens || 0);
    const totalCount = Number(totals.total_tokens || 0);
    const costUsd = fmtCost(totals.cost_usd);
    if (promptCount === 0 && compCount === 0 && totalCount > 0) {
      els.cost.textContent = `${fmtTokens(totalCount)} tok · ${costUsd}`;
    } else {
      const promptTok = fmtTokens(totals.prompt_tokens);
      const compTok = fmtTokens(totals.completion_tokens);
      els.cost.textContent = `in ${promptTok} / out ${compTok} · ${costUsd}`;
    }

    els.controlStatus.textContent = fmtControlState(payload.control_state);
    els.syncStatus.textContent = fmtTraceSync(payload.trace_sync);

    const stamp = payload.updated_at ? fmtTime(payload.updated_at) : fmtTime(new Date().toISOString());
    els.live.dataset.state = "ok";
    els.live.textContent = `实时同步 · ${stamp}`;
  }

  function renderStageChain(stages, executions) {
    const chain = el("div", "stage-chain");
    const byKey = new Map();
    if (Array.isArray(stages)) {
      for (const st of stages) {
        if (st && st.stage) {
          byKey.set(normalizeStageKey(st.stage), st);
        }
      }
    }
    if (Array.isArray(executions)) {
      for (const ex of executions) {
        if (ex && ex.stage && ex.status === "running") {
          const key = normalizeStageKey(ex.stage);
          if (!byKey.has(key) || normalizeStageState(byKey.get(key).state).code !== "passed") {
            byKey.set(key, {
              stage: ex.stage,
              state: "running",
              rework_round: ex.rework_round,
              calibration_round: ex.calibration_round,
              duration_sec: ex.duration_sec,
            });
          }
        }
      }
    }

    STAGE_DEFS.forEach((def, idx) => {
      if (idx > 0) {
        chain.appendChild(el("span", "stage-sep", "→"));
      }
      const info = byKey.get(def.key);
      const norm = normalizeStageState(info ? info.state : "idle");
      const pill = el("span", "stage-pill");
      pill.dataset.state = norm.code;

      let labelText = `${norm.symbol} ${def.label}`;
      if (info && info.mean_reward !== null && info.mean_reward !== undefined) {
        const rewardNum = Number(info.mean_reward);
        if (Number.isFinite(rewardNum)) {
          labelText += ` (${rewardNum.toFixed(2)})`;
        }
      }
      pill.textContent = labelText;

      if (info) {
        const tipParts = [];
        if (info.state) tipParts.push(`state=${info.state}`);
        if (info.duration_sec !== undefined && info.duration_sec !== null) tipParts.push(`dur=${fmtDuration(info.duration_sec)}`);
        if (info.rework_round) tipParts.push(`rework=${info.rework_round}`);
        if (info.calibration_round) tipParts.push(`calib=${info.calibration_round}`);
        if (info.summary) tipParts.push(String(info.summary));
        if (tipParts.length > 0) {
          pill.title = tipParts.join(" | ");
        }
      }

      chain.appendChild(pill);
    });

    return chain;
  }

  function fmtPct(ratio) {
    if (ratio === undefined || ratio === null || !Number.isFinite(Number(ratio))) {
      return "—";
    }
    return `${Math.round(Number(ratio) * 1000) / 10}%`;
  }

  function renderDifficultyBadge(profile) {
    if (!profile) {
      return null;
    }
    const comp =
      profile.composite_difficulty !== undefined && profile.composite_difficulty !== null
        ? Number(profile.composite_difficulty)
        : NaN;
    const isV2 =
      profile.min_critical_depth !== undefined ||
      profile.topology_tier !== undefined ||
      profile.sigma_pre_len !== undefined;

    if (isV2) {
      const depth = profile.min_critical_depth ?? "—";
      const tierTag =
        profile.topology_tier !== undefined && profile.topology_tier !== null
          ? `T${profile.topology_tier} `
          : "";
      const topo = `${tierTag}${profile.topology_label || "—"}`;
      const pre = profile.sigma_pre_len ?? 0;
      const pub = fmtPct(profile.public_static_ratio);
      const trunc = fmtPct(profile.target_truncation_ratio);
      const opacity =
        profile.clue_opacity !== undefined && profile.clue_opacity !== null
          ? Number(profile.clue_opacity)
          : profile.public_static_ratio !== undefined && profile.public_static_ratio !== null
            ? Math.max(0, Math.min(1, 1 - Number(profile.public_static_ratio)))
            : null;
      const locks =
        profile.state_lock_count !== undefined || profile.knowledge_lock_count !== undefined
          ? ` / 锁 S${profile.state_lock_count ?? 0}·K${profile.knowledge_lock_count ?? 0}`
          : "";
      const compText = Number.isFinite(comp) ? ` · 综合 ${comp.toFixed(2)}` : "";
      const text = `深度 ${depth} / 拓扑 ${topo} / 隐蔽 ${fmtPct(opacity)}${compText}（切面 pre=${pre}·trunc=${trunc}${locks}）`;
      const badge = el("span", "badge badge-diff", text);
      badge.title =
        `正交三维难度: D_min=${depth} (50%, 平滑饱和) | 拓扑=${topo} (30%) | 线索隐蔽度=${fmtPct(opacity)} (20%)` +
        ` => 综合=${Number.isFinite(comp) ? comp.toFixed(4) : "—"}\n` +
        `切面溯源(不重复计入综合分): 起点预置 σ_pre=${pre}, 静态公开率=${pub}, 目标截断比=${trunc}, ` +
        `状态锁=${profile.state_lock_count ?? "—"}, 知识锁=${profile.knowledge_lock_count ?? "—"}`;
      return badge;
    }

    const depth = profile.critical_path_depth ?? "—";
    const topo = profile.topology_label || "—";
    const mod = profile.modality_crossings ?? "—";
    let text = `深度 ${depth} / 拓扑 ${topo} / 模态 ${mod}`;
    if (Number.isFinite(comp)) {
      text += ` · 综合 ${comp.toFixed(2)}`;
    }
    return el("span", "badge badge-diff", text);
  }

  function formatStepTool(step) {
    if (Array.isArray(step.tool_calls) && step.tool_calls.length > 0) {
      return step.tool_calls
        .map((tc) => {
          const name = tc.function_name || tc.name || tc.tool || "tool";
          let argsText = "";
          if (tc.arguments !== undefined && tc.arguments !== null) {
            argsText = typeof tc.arguments === "string" ? tc.arguments : JSON.stringify(tc.arguments);
          }
          return argsText ? `${name}(${argsText})` : name;
        })
        .join("; ");
    }
    if (step.tool || step.command) {
      return [step.tool, step.command].filter(Boolean).join(": ");
    }
    return "";
  }

  function formatStepOutput(step) {
    const chunks = [];
    if (step.reasoning_content) {
      chunks.push(`[reasoning] ${String(step.reasoning_content)}`);
    }
    if (step.message) {
      chunks.push(String(step.message));
    }
    if (step.content && step.content !== step.message) {
      chunks.push(String(step.content));
    }
    if (step.output !== undefined && step.output !== null) {
      chunks.push(typeof step.output === "string" ? step.output : JSON.stringify(step.output, null, 2));
    }
    if (step.observation && Array.isArray(step.observation.results)) {
      for (const res of step.observation.results) {
        if (res && res.content !== undefined && res.content !== null) {
          chunks.push(typeof res.content === "string" ? res.content : JSON.stringify(res.content, null, 2));
        }
      }
    }
    return chunks.join("\n").trim();
  }

  function renderTraceDrawer(runId, traceState) {
    const drawer = el("div", "trace-drawer");

    const head = el("div", "trace-header");
    const title = el("span", "trace-title", `ATIF 轨迹 · ${runId} / ${traceState.execId}`);
    head.appendChild(title);

    const closeBtn = el("button", "btn-close", "收起");
    closeBtn.type = "button";
    closeBtn.addEventListener("click", () => {
      openTraces.delete(runId);
      renderRuns();
    });
    head.appendChild(closeBtn);
    drawer.appendChild(head);

    if (traceState.loading) {
      drawer.appendChild(el("div", "event-meta", "正在加载 ATIF 轨迹…"));
      return drawer;
    }

    if (traceState.error) {
      const errNode = el("div", "badge badge-err", `轨迹加载失败: ${traceState.error}`);
      drawer.appendChild(errNode);
      return drawer;
    }

    const payload = traceState.data || {};
    const steps = Array.isArray(payload.steps)
      ? payload.steps
      : Array.isArray(payload.trajectory && payload.trajectory.steps)
        ? payload.trajectory.steps
        : [];

    if (steps.length === 0) {
      drawer.appendChild(el("div", "event-meta", "暂无步骤数据"));
      return drawer;
    }

    const stepsBox = el("div", "trace-steps");
    steps.forEach((step, idx) => {
      const card = el("div", "trace-step");
      const stepHead = el("div", "trace-step-head");

      const stepIdx = step.step_id !== undefined ? `#${step.step_id}` : `#${idx + 1}`;
      stepHead.appendChild(el("span", null, stepIdx));

      const role = step.role || step.source || step.actor || "unknown";
      stepHead.appendChild(el("span", "trace-step-role", role));

      const toolText = formatStepTool(step);
      if (toolText) {
        stepHead.appendChild(el("span", "trace-step-tool", toolText));
      }

      if (step.timestamp) {
        stepHead.appendChild(el("span", null, fmtTime(step.timestamp)));
      }

      card.appendChild(stepHead);

      const bodyText = formatStepOutput(step);
      if (bodyText) {
        card.appendChild(el("pre", "trace-step-body", bodyText));
      }

      stepsBox.appendChild(card);
    });

    drawer.appendChild(stepsBox);
    return drawer;
  }

  async function openTraceForExecution(runId, execId) {
    const existing = openTraces.get(runId);
    if (existing && existing.execId === execId && !existing.error) {
      openTraces.delete(runId);
      renderRuns();
      return;
    }

    openTraces.set(runId, { execId, loading: true, error: null, data: null });
    renderRuns();

    try {
      const url = `/api/tg2e/traces/${encodeURIComponent(runId)}/${encodeURIComponent(execId)}`;
      const resp = await fetch(url, { headers: { Accept: "application/json" } });
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status}`);
      }
      const data = await resp.json();
      const current = openTraces.get(runId);
      if (current && current.execId === execId) {
        openTraces.set(runId, { execId, loading: false, error: null, data });
        renderRuns();
      }
    } catch (err) {
      const current = openTraces.get(runId);
      if (current && current.execId === execId) {
        openTraces.set(runId, {
          execId,
          loading: false,
          error: err && err.message ? err.message : "请求失败",
          data: null,
        });
        renderRuns();
      }
    }
  }

  function renderExecutionsTable(run) {
    const section = el("div");
    section.appendChild(el("h3", "section-title", "分阶段执行明细"));

    const executions = Array.isArray(run.executions) ? run.executions : [];
    if (executions.length === 0) {
      section.appendChild(el("div", "event-meta", "暂无执行记录"));
      return section;
    }

    const wrap = el("div", "table-wrap");
    const table = el("table", "exec-table");

    const thead = el("thead");
    const headRow = el("tr");
    ["阶段", "Sandbox", "Rework / 校准", "状态 / Phase", "耗时", "Watchdog / Probe", "Tokens / Cost", "轨迹"].forEach((col) => {
      headRow.appendChild(el("th", null, col));
    });
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = el("tbody");
    for (const exec of executions) {
      const tr = el("tr");

      tr.appendChild(el("td", "mono", exec.stage || "—"));
      tr.appendChild(el("td", "mono", exec.sandbox || "—"));

      const rRound = exec.rework_round ?? 0;
      const cRound = exec.calibration_round ?? 0;
      tr.appendChild(el("td", "mono", `R${rRound} / C${cRound}`));

      const statusTd = el("td");
      const bucket = normalizeStatusBucket(exec.status);
      const statusBadge = el("span", `badge ${badgeClassForBucket(bucket)}`, exec.status || "—");
      statusTd.appendChild(statusBadge);
      if (exec.phase) {
        statusTd.appendChild(el("span", "event-meta", ` ${exec.phase}`));
      }
      tr.appendChild(statusTd);

      tr.appendChild(el("td", "mono", fmtDuration(exec.duration_sec)));

      const wdParts = [];
      if (exec.watchdog) wdParts.push(`WD:${exec.watchdog}`);
      if (exec.probe) wdParts.push(`Probe:${exec.probe}`);
      if (exec.last_signal) wdParts.push(`Sig:${exec.last_signal}`);
      tr.appendChild(el("td", "mono", wdParts.length > 0 ? wdParts.join(" · ") : "—"));

      const tokText = `${fmtTokens(exec.tokens)} / ${fmtCost(exec.cost_usd)}`;
      tr.appendChild(el("td", "mono", tokText));

      const traceTd = el("td");
      if (exec.trace_archived && exec.id) {
        const link = el("a", "btn-trace", "Harbor ATIF ↗");
        link.href = `/jobs/${encodeURIComponent(String(run.run_id || ""))}/trials/${encodeURIComponent(exec.id)}`;
        link.target = "_blank";
        link.rel = "noopener";
        traceTd.appendChild(link);
      } else {
        traceTd.appendChild(el("span", "event-meta", "—"));
      }
      tr.appendChild(traceTd);

      tbody.appendChild(tr);
    }

    table.appendChild(tbody);
    wrap.appendChild(table);
    section.appendChild(wrap);
    return section;
  }

  function renderEventsList(events) {
    const section = el("div");
    section.appendChild(el("h3", "section-title", "滚动事件日志"));

    const items = Array.isArray(events) ? events : [];
    if (items.length === 0) {
      section.appendChild(el("div", "event-meta", "暂无事件"));
      return section;
    }

    const ol = el("ol", "events-list");
    for (const ev of items) {
      const li = el("li", "event-item");
      const timeSpan = el("span", "event-meta", `[${fmtTime(ev.at)}] `);
      li.appendChild(timeSpan);

      const mainText = [ev.event, ev.phase ? `(${ev.phase})` : ""].filter(Boolean).join(" ");
      li.appendChild(el("span", null, mainText || "event"));

      const extras = Object.entries(ev)
        .filter(([k, v]) => !["at", "event", "phase"].includes(k) && v !== undefined && v !== null && v !== "")
        .map(([k, v]) => `${k}=${typeof v === "object" ? JSON.stringify(v) : String(v)}`);
      if (extras.length > 0) {
        li.appendChild(el("span", "event-meta", ` · ${extras.join(" ")}`));
      }

      ol.appendChild(li);
    }

    section.appendChild(ol);
    return section;
  }

  function renderRunCard(run) {
    const runId = String(run.run_id || "unknown");
    const details = el("details", "run-card");
    details.dataset.runId = runId;
    details.open = expandedRuns.has(runId);

    details.addEventListener("toggle", () => {
      if (details.open) {
        expandedRuns.add(runId);
      } else {
        expandedRuns.delete(runId);
      }
    });

    const summary = el("summary", "run-summary");
    const topRow = el("div", "run-top");

    const identity = el("div", "run-identity");
    identity.appendChild(el("span", "caret", "▶"));
    identity.appendChild(el("span", "run-id", runId));
    if (run.seed_id) {
      identity.appendChild(el("span", "seed-id", `seed:${run.seed_id}`));
    }
    if (run.pillar) {
      identity.appendChild(el("span", "badge badge-neutral", run.pillar));
    }
    if (run.ablation_mode) {
      identity.appendChild(el("span", "badge badge-neutral", run.ablation_mode));
    }

    const bucket = normalizeStatusBucket(run.status);
    const statusLabel = run.phase ? `${run.status || "—"} · ${run.phase}` : (run.status || "—");
    identity.appendChild(el("span", `badge ${badgeClassForBucket(bucket)}`, statusLabel));

    topRow.appendChild(identity);

    const metrics = el("div", "run-metrics");
    if (run.rework_rounds !== undefined && run.rework_rounds !== null) {
      metrics.appendChild(el("span", null, `rework:${run.rework_rounds}`));
    }
    if (run.segment_index !== undefined && run.segment_index !== null) {
      metrics.appendChild(el("span", null, `seg:${run.segment_index}`));
    }
    metrics.appendChild(el("span", null, `${fmtTokens(run.tokens_used)} tok`));
    metrics.appendChild(el("span", null, fmtCost(run.cost_usd)));
    topRow.appendChild(metrics);

    summary.appendChild(topRow);

    const bottomRow = el("div", "run-bottom");
    bottomRow.appendChild(renderStageChain(run.stages, run.executions));

    const diffBadge = renderDifficultyBadge(run.difficulty_profile);
    if (diffBadge) {
      bottomRow.appendChild(diffBadge);
    }

    summary.appendChild(bottomRow);
    details.appendChild(summary);

    const body = el("div", "run-body");

    const metaRow = el("div", "meta-row");
    metaRow.appendChild(el("span", null, `started: ${fmtTime(run.started_at)}`));
    metaRow.appendChild(el("span", null, `heartbeat: ${fmtTime(run.heartbeat_at)}`));
    metaRow.appendChild(el("span", null, `finished: ${fmtTime(run.finished_at)}`));
    if (run.release_digest) {
      metaRow.appendChild(el("span", null, `digest: ${run.release_digest}`));
    }
    if (run.reason) {
      metaRow.appendChild(el("span", null, `reason: ${run.reason}`));
    }
    body.appendChild(metaRow);

    body.appendChild(renderExecutionsTable(run));

    body.appendChild(renderEventsList(run.events));
    details.appendChild(body);
    return details;
  }

  function captureViewportAnchor() {
    const scrollY = window.scrollY || 0;
    if (scrollY <= 0) {
      return { runId: null, top: 0, scrollY: 0 };
    }
    const vh = window.innerHeight || document.documentElement.clientHeight || 0;
    for (const child of els.runs.children) {
      if (!child.classList || !child.classList.contains("run-card")) {
        continue;
      }
      const rect = child.getBoundingClientRect();
      if (rect.bottom > 0 && rect.top < vh) {
        return { runId: child.dataset.runId || null, top: rect.top, scrollY };
      }
    }
    return { runId: null, top: 0, scrollY };
  }

  function restoreViewportAnchor(anchor) {
    if (!anchor || anchor.scrollY <= 0) {
      return;
    }
    if (anchor.runId && renderedCards.has(anchor.runId)) {
      const targetNode = renderedCards.get(anchor.runId).node;
      if (targetNode && targetNode.isConnected) {
        const delta = targetNode.getBoundingClientRect().top - anchor.top;
        if (Math.abs(delta) >= 1) {
          window.scrollBy(0, delta);
        }
        return;
      }
    }
    const curY = window.scrollY || 0;
    if (Math.abs(curY - anchor.scrollY) >= 1) {
      window.scrollTo(window.scrollX || 0, anchor.scrollY);
    }
  }

  function captureInnerScrollState(card) {
    const oldEvents = card.querySelector(".events-list");
    const eventsTop = oldEvents ? oldEvents.scrollTop : 0;
    const tableLefts = Array.from(card.querySelectorAll(".table-wrap"), (n) => n.scrollLeft || 0);
    return { eventsTop, tableLefts };
  }

  function applyInnerScrollState(card, scrollState) {
    if (!scrollState) {
      return;
    }
    if (scrollState.eventsTop > 0) {
      const newEvents = card.querySelector(".events-list");
      if (newEvents) {
        newEvents.scrollTop = scrollState.eventsTop;
      }
    }
    const newTables = card.querySelectorAll(".table-wrap");
    for (let i = 0; i < Math.min(scrollState.tableLefts.length, newTables.length); i += 1) {
      if (scrollState.tableLefts[i] > 0) {
        newTables[i].scrollLeft = scrollState.tableLefts[i];
      }
    }
  }

  function renderRuns() {
    if (!latestPayload) {
      return;
    }
    const allRuns = Array.isArray(latestPayload.runs) ? latestPayload.runs : [];
    const filtered = allRuns.filter(matchesFilters);

    if (filtered.length === 0) {
      const emptyMsg = allRuns.length === 0 ? "当前暂无管线运行记录" : "没有匹配当前筛选条件的运行记录";
      if (
        els.runs.children.length === 1 &&
        els.runs.firstElementChild.classList.contains("empty-state") &&
        els.runs.firstElementChild.textContent === emptyMsg
      ) {
        return;
      }
      clearNode(els.runs);
      renderedCards.clear();
      els.runs.appendChild(el("div", "empty-state", emptyMsg));
      return;
    }

    const anchor = captureViewportAnchor();

    // Remove any placeholder empty-state nodes before reconciling run cards.
    for (const child of Array.from(els.runs.children)) {
      if (child.classList && child.classList.contains("empty-state")) {
        els.runs.removeChild(child);
      }
    }

    const keepIds = new Set();
    filtered.forEach((run, idx) => {
      const runId = String(run.run_id || "unknown");
      keepIds.add(runId);
      const sig = JSON.stringify(run);

      let entry = renderedCards.get(runId);
      if (entry) {
        if (entry.sig !== sig) {
          const innerScroll = captureInnerScrollState(entry.node);
          const newCard = renderRunCard(run);
          if (entry.node.isConnected) {
            entry.node.replaceWith(newCard);
          }
          applyInnerScrollState(newCard, innerScroll);
          entry = { node: newCard, sig };
          renderedCards.set(runId, entry);
        } else if (entry.node.open !== expandedRuns.has(runId)) {
          entry.node.open = expandedRuns.has(runId);
        }
      } else {
        const newCard = renderRunCard(run);
        entry = { node: newCard, sig };
        renderedCards.set(runId, entry);
      }

      const refNode = els.runs.children[idx] || null;
      if (refNode !== entry.node) {
        els.runs.insertBefore(entry.node, refNode);
      }
    });

    while (els.runs.children.length > filtered.length) {
      els.runs.removeChild(els.runs.lastElementChild);
    }
    for (const runId of Array.from(renderedCards.keys())) {
      if (!keepIds.has(runId)) {
        renderedCards.delete(runId);
      }
    }

    restoreViewportAnchor(anchor);
  }

  function applyPayload(payload) {
    latestPayload = payload || {};
    const allRuns = Array.isArray(latestPayload.runs) ? latestPayload.runs : [];

    syncSelectOptions(
      els.pillarFilter,
      allRuns.map((r) => r && r.pillar).filter(Boolean)
    );
    syncSelectOptions(
      els.ablationFilter,
      allRuns.map((r) => r && r.ablation_mode).filter(Boolean)
    );

    renderSummary(latestPayload);
    renderRuns();
  }

  async function pollRuns() {
    if (pollInFlight) {
      return;
    }
    pollInFlight = true;
    try {
      const resp = await fetch("/api/tg2e/runs", {
        cache: "no-store",
        headers: { Accept: "application/json" },
      });
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status}`);
      }
      const data = await resp.json();
      applyPayload(data);
    } catch (_err) {
      els.live.dataset.state = "error";
      els.live.textContent = "连接中断，重试中";
    } finally {
      pollInFlight = false;
    }
  }

  els.search.addEventListener("input", renderRuns);
  els.filter.addEventListener("change", renderRuns);
  els.pillarFilter.addEventListener("change", renderRuns);
  els.ablationFilter.addEventListener("change", renderRuns);

  pollRuns();
  setInterval(pollRuns, POLL_INTERVAL_MS);
})();
