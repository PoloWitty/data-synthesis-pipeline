"use strict";
const $ = id => document.getElementById(id);
const stage = {
  "data-qualification":"数据检验", "task-construction":"出题",
  "blind-solve":"盲算试做", "spec-reconcile":"对账定稿",
  "verifier-authoring":"verifier 打包", "reward-hack-audit":"hackCheck", "difficulty-calibration":"难度校准",
};
const phase = {
  starting:"准备中", sandbox_setup:"启动沙箱", sandbox_cleanup:"清理沙箱",
  staging_inputs:"准备输入", input_upload:"上传输入", agent_execution:"Agent 执行", agent_repair:"Agent 修复交付",
  output_download:"下载产物", trajectory_export:"归档轨迹", stage_validation:"校验阶段结果",
  execution_finished:"执行结束", release_cleaning:"清理候选包", harbor_lint:"Harbor lint",
  harbor_regression:"Harbor verifier 实跑", "difficulty-calibration":"5 路盲跑", finished:"已结束",
};
const status = {
  running:"运行中", passed:"已发布", failed:"未通过", error:"运行异常",
  runner_stale:"Runner 心跳中断", completed:"已执行", timeout:"超时", cancelled:"已取消",
};
const probe = {command_running:"命令仍在运行", command_not_listed:"未查到对应命令", probe_unavailable:"探测暂不可用"};
const short = {
  "data-qualification":"检验", "task-construction":"出题",
  "blind-solve":"盲算", "spec-reconcile":"对账",
  "verifier-authoring":"打包", "reward-hack-audit":"hackCheck", "difficulty-calibration":"校准",
};
const verdict = {accept:"接受", reject:"拒绝", ready:"就绪", revise:"需修订", pass:"通过", fail:"未通过", completed:"完成"};
const loopStages = {
  "task-construction":[["calibration_round","大"],["outer","中"],["inner","小"]],
  "blind-solve":[["inner","小"]],
  "spec-reconcile":[["inner","小"]],
  "verifier-authoring":[["inner","小"]],
  "reward-hack-audit":[["outer","中"]],
  "difficulty-calibration":[["calibration_round","大"]],
};
function loops(item, compact = false) {
  return (loopStages[item.stage] || [])
    .filter(([key]) => item[key] != null)
    .map(([key, label]) => compact ? `${label}${item[key]}` : `${label}循环 ${item[key]}`);
}
function loopText(context) {
  if (!context) return "—";
  if (context.medium == null) return `大循环 ${context.big}`;
  if (context.inner == null) return `大循环 ${context.big} · 中循环 ${context.medium}`;
  return `大循环 ${context.big} · 中循环 ${context.medium} · 小循环 ${context.inner}`;
}
function loopStarts(rows) {
  const state = { big: null, medium: null, inner: null };
  let previous = null;
  let previousLevel = 0;
  let level = 0;
  for (const row of rows) {
    const item = row.stage || row.execution;
    const role = item.stage;
    let context = null;
    if (role === "difficulty-calibration") {
      const big = item.calibration_round ?? state.big;
      context = big == null ? null : { big, medium: null, inner: null };
    } else if (role !== "data-qualification") {
      context = {
        big: item.calibration_round ?? state.big ?? 1,
        medium: item.outer ?? state.medium ?? 1,
        inner: item.inner ?? (role === "task-construction" ? (state.inner ?? 1) : null),
      };
    }
    if (context) {
      if (role === "difficulty-calibration") state.big = context.big + 1;
      else if (context.big != null) state.big = context.big;
      if (context.medium != null) state.medium = context.medium;
      if (context.inner != null) state.inner = context.inner;
    }
    row.startLevel = null;
    row.context = null;
    const startsRound = context && (
      role === "task-construction"
      || ((role === "spec-reconcile" || role === "verifier-authoring")
          && (!previous || previous.big !== context.big || previous.medium !== context.medium))
    );
    if (startsRound) {
      row.context = context;
      if (!previous || previous.big !== context.big) {
        row.startLevel = 0;
      } else if (previous.medium !== context.medium) {
        row.startLevel = 1;
      } else if (previous.inner !== context.inner) {
        row.startLevel = 2;
      } else {
        row.startLevel = previousLevel;
      }
      previous = context;
      previousLevel = row.startLevel;
      level = row.startLevel;
    } else if (role === "difficulty-calibration" || role === "data-qualification") {
      level = 0;
    }
    row.level = level;
  }
  return rows;
}
const tone = value => ["accept","ready","pass","completed"].includes(value) ? "ok" :
  ["revise","timeout"].includes(value) ? "warn" :
  ["reject","fail","error"].includes(value) ? "bad" : "";
function stageChain(stages) {
  return stages.map(item => {
    const mark = ["accept","ready","pass","completed"].includes(item.state) ? "✓" :
      ["reject","fail","error"].includes(item.state) ? "✗" : "↻";
    const mean = Number.isFinite(item.mean_reward) ? ` ${item.mean_reward.toFixed(2)}` : "";
    const rounds = loops(item, true);
    return `${short[item.stage] || item.stage}${rounds.length ? `[${rounds.join("·")}]` : ""}${mark}${mean}`;
  }).join(" → ");
}
const expanded = new Set();
let lastRuns = [];
let first = true;

function node(tag, text, className) {
  const el = document.createElement(tag);
  if (text != null) el.textContent = text;
  if (className) el.className = className;
  return el;
}
function badge(value, label = status[value] || value) {
  const tone = ["completed","passed"].includes(value) ? "ok" :
    ["runner_stale","warning","timeout"].includes(value) ? "warn" :
    ["error","failed","cancelled"].includes(value) ? "bad" : "";
  return node("span", label, `tag ${tone}`);
}
function duration(total) {
  if (!Number.isFinite(total)) return "—";
  total = Math.max(0, Math.floor(total));
  if (total < 60) return `${total} 秒`;
  if (total < 3600) return `${Math.floor(total / 60)} 分 ${total % 60} 秒`;
  return `${Math.floor(total / 3600)} 小时 ${Math.floor(total % 3600 / 60)} 分`;
}
function elapsed(start, end) {
  return duration(((end ? Date.parse(end) : Date.now()) - Date.parse(start)) / 1000);
}
function clock(value) {
  return value ? new Date(value).toLocaleTimeString() : "—";
}
function watch(run) {
  return run.status === "runner_stale" || (run.status === "running" &&
    run.executions.some(item => item.status === "running" && item.watchdog === "suspected_stall"));
}
function sameRound(execution, stage) {
  return execution.status === "completed" &&
    execution.stage === stage.stage &&
    (execution.outer ?? null) === (stage.outer ?? null) &&
    (execution.inner ?? null) === (stage.inner ?? null) &&
    (!execution.decision || !stage.state || execution.decision === stage.state);
}
function mergedRows(run) {
  const executions = run.executions || [];
  const stages = run.stages || [];
  const rows = stages.map(stage => ({ stage, execution: null }));
  const used = new Set();
  // Match from the end: a resumed run may only retain its latest executions.
  for (let row = rows.length - 1; row >= 0; row--) {
    const stage = rows[row].stage;
    if (stage.stage === "difficulty-calibration") continue;
    for (let index = executions.length - 1; index >= 0; index--) {
      if (used.has(index) || !sameRound(executions[index], stage)) continue;
      used.add(index);
      rows[row].execution = executions[index];
      break;
    }
  }
  const unmatched = executions
    .map((execution, index) => ({ execution, index }))
    .filter(item => !used.has(item.index))
    .sort((a, b) => Date.parse(a.execution.started_at) - Date.parse(b.execution.started_at));
  for (const { execution } of unmatched) {
    const started = Date.parse(execution.started_at);
    let insert = rows.length;
    for (let index = 0; index < rows.length; index++) {
      const later = rows[index].execution && Date.parse(rows[index].execution.started_at);
      if (Number.isFinite(later) && later > started) {
        insert = index;
        break;
      }
    }
    rows.splice(insert, 0, { stage: null, execution });
  }
  return loopStarts(rows);
}
function calibrationScores(item) {
  const trials = item.trials || [];
  if (trials.length) {
    return `${trials.length} 次：${trials.map(trial => {
      const reward = Number.isFinite(trial.reward) ? trial.reward.toFixed(2) : "—";
      return `${reward}${trial.valid === false ? "✗" : ""}`;
    }).join(" / ")}`;
  }
  const rewards = (item.rewards || []).filter(Number.isFinite);
  return rewards.length ? `${rewards.length} 次：${rewards.map(value => value.toFixed(2)).join(" / ")}` : "";
}
function segmentOf(row, run) {
  if (row.execution) return Number.isInteger(run.segment_index) ? run.segment_index : null;
  const index = row.stage && row.stage.origin_segment;
  return Number.isInteger(index) ? index : null;
}
function resumeSegments(rows, run) {
  const segments = new Map();
  for (const row of rows) {
    const index = segmentOf(row, run);
    if (!Number.isInteger(index)) continue;
    const id = row.execution ? run.run_id : row.stage?.origin_run_id;
    if (typeof id !== "string" || !id || segments.has(id)) continue;
    segments.set(id, { id, index, current: id === run.run_id });
  }
  return [...segments.values()].sort((a, b) => a.index - b.index);
}
function segmentClass(index) {
  return `seg-${(index - 1) % 6}`;
}
function statusCell(row, run) {
  const cell = node("td");
  const execution = row.execution;
  if (row.stage) {
    const stage = row.stage;
    cell.append(node("span", verdict[stage.state] || stage.state, `tag ${tone(stage.state)}`));
    const detail = [];
    if (stage.stage === "difficulty-calibration") {
      const scores = calibrationScores(stage);
      if (scores) detail.push(scores);
    }
    if (Number.isFinite(stage.mean_reward)) detail.push(`平均 reward ${stage.mean_reward.toFixed(3)}`);
    if (stage.reason) detail.push(stage.reason);
    if (execution && execution.last_progress_at) detail.push(`最近进展 ${clock(execution.last_progress_at)}`);
    if (detail.length) cell.append(node("div", detail.join(" · "), "detail"));
    return cell;
  }
  if (!execution) {
    cell.textContent = "—";
    return cell;
  }
  const suspicious = execution.status === "running" && execution.watchdog === "suspected_stall";
  cell.append(run.status === "runner_stale" && execution.status === "running" ?
    badge("runner_stale") : suspicious ? badge("warning", "疑似停滞") : badge(execution.status));
  const hint = [
    execution.decision || (execution.status === "running" && phase[execution.phase]),
    suspicious && (probe[execution.probe] || "等待探测"),
    execution.last_progress_at && `最近进展 ${clock(execution.last_progress_at)}`,
    execution.error_phase && phase[execution.error_phase],
    execution.error_type,
  ].filter(Boolean).join(" · ");
  if (hint) cell.append(node("div", hint, "detail"));
  return cell;
}
function traceCell(run, execution, stage) {
  const cell = node("td", "—");
  const historical = !execution && stage && stage.origin_trial;
  const trial = execution ? execution.trial : stage?.origin_trial;
  const job = execution ? run.run_id : stage?.origin_run_id;
  const traceStatus = execution ? execution.trace_status : stage?.trace_status;
  if (trial && job && (!execution || execution.status !== "running")) {
    const label = historical ?
      (traceStatus === "partial" ? "上一段部分 ATIF ↗" : "上一段 ATIF ↗") :
      (traceStatus === "partial" ? "部分 ATIF ↗" : "Harbor ATIF ↗");
    const link = node("a", label);
    link.href = `/jobs/${encodeURIComponent(job)}/trials/${encodeURIComponent(trial)}`;
    link.target = "_blank";
    link.rel = "noopener";
    if (execution) link.dataset.execution = `${run.run_id}/${execution.id}`;
    cell.replaceChildren(link);
  } else if (!execution && traceStatus === "unavailable") {
    cell.textContent = "轨迹不可用";
  }
  return cell;
}
function buildRun(run) {
  const details = node("details");
  details.open = expanded.has(run.run_id);
  const summary = node("summary");
  summary.addEventListener("click", () => {
    if (details.open) expanded.delete(run.run_id);
    else expanded.add(run.run_id);
  });
  const bar = node("div");
  const left = node("div");
  left.append(node("strong", `${run.paper_id} · ${run.capability}`));
  const latest = run.executions.at(-1);
  left.append(node("div", [
    Number.isInteger(run.segment_index) && `第 ${run.segment_index} 段`,
    latest && stage[latest.stage], phase[run.phase] || run.phase,
    elapsed(run.started_at, run.finished_at || (run.status === "runner_stale" ? run.heartbeat_at : null)),
    run.reason,
  ].filter(Boolean).join("  ·  "), "meta"));
  if (run.stages && run.stages.length) {
    left.append(node("div", stageChain(run.stages), "meta code"));
  }
  bar.append(left, watch(run) && run.status === "running" ?
    badge("warning", "疑似停滞") : badge(run.status));
  summary.append(bar);
  details.append(summary);
  const body = node("div", null, "body");
  body.append(node("div", `Run ID: ${run.run_id} · 最后心跳 ${clock(run.heartbeat_at)}`, "meta code"));
  if (run.package_sha256) body.append(node("div", `发布 SHA-256: ${run.package_sha256}`, "meta code"));
  if (run.calibration) {
    const mean = run.calibration.mean_reward;
    const parts = [run.calibration.verdict, Number.isFinite(mean) && `平均 reward ${mean.toFixed(3)}`];
    body.append(node("div", `难度校准: ${parts.filter(Boolean).join(" · ")}`, "meta"));
  }
  const rows = mergedRows(run);
  if (rows.length) {
    const segments = resumeSegments(rows, run);
    const resumed = segments.length > 1;
    body.append(node("div", "阶段记录含难度校准，按执行顺序排列。轮次仅在出题阶段显示，缩进表示大 / 中 / 小循环。", "meta"));
    if (resumed) {
      const legend = node("div", null, "meta segments");
      legend.append(node("span", "底色区分 resume 段：", "muted"));
      for (const segment of segments) {
        const chip = node("span",
          `第 ${segment.index} 段${segment.current ? "（当前）" : ""}`,
          `segment ${segmentClass(segment.index)}`);
        chip.title = segment.id;
        legend.append(chip);
      }
      body.append(legend);
    }
    const wrap = node("div", null, "table");
    const table = node("table");
    if (Number.isInteger(run.segment_index)) table.className = segmentClass(run.segment_index);
    const heading = node("tr");
    for (const label of ["阶段记录", "轮次", "执行状态", "耗时", "轨迹"]) heading.append(node("th", label));
    table.append(node("thead"));
    table.tHead.append(heading);
    const tbody = node("tbody");
    for (const row of rows) {
      const item = row.stage;
      const execution = row.execution;
      const role = item ? item.stage : execution.stage;
      const line = node("tr");
      if (resumed) {
        const index = segmentOf(row, run);
        if (Number.isInteger(index)) line.className = segmentClass(index);
      }
      const stageCell = node("td", stage[role] || role);
      if (row.level) stageCell.style.paddingLeft = `${row.level * 24}px`;
      const sandbox = execution?.sandbox || (typeof item?.sandbox === "string" ? item.sandbox : null);
      if (sandbox) stageCell.append(node("div", sandbox, "detail code"));
      line.append(stageCell);
      const loopCell = node("td");
      if (row.startLevel != null) {
        const loopLabel = node("span", loopText(row.context), "loop");
        if (row.startLevel) loopLabel.style.paddingLeft = `${row.startLevel * 24}px`;
        loopCell.append(loopLabel);
      }
      line.append(loopCell);
      line.append(statusCell(row, run));
      const took = execution
        ? elapsed(execution.started_at, execution.finished_at ||
          (run.status === "runner_stale" ? run.heartbeat_at : null))
        : item && Number.isFinite(item.duration_sec) ? duration(item.duration_sec) : "—";
      line.append(node("td", took));
      line.append(traceCell(run, execution, item));
      tbody.append(line);
    }
    table.append(tbody);
    wrap.append(table);
    body.append(wrap);
  }
  const events = node("div", null, "events");
  events.append(node("strong", "最近事件"));
  const list = node("ol");
  for (const event of run.events.slice(-6).reverse()) {
    const li = node("li");
    li.append(node("time", clock(event.at)), node("span", [event.event, event.stage || event.execution, event.reason || event.error_type].filter(Boolean).join(" · ")));
    list.append(li);
  }
  events.append(list);
  body.append(events);
  details.append(body);
  return details;
}

function render(runs) {
  const focused = document.activeElement?.dataset.execution;
  if (first && runs.length) {
    expanded.add(runs[0].run_id);
    first = false;
  }
  const failed = run => ["error","failed"].includes(run.status);
  $("running").textContent = runs.filter(run => run.status === "running").length;
  $("watch").textContent = runs.filter(watch).length;
  $("passed").textContent = runs.filter(run => run.status === "passed").length;
  $("failed").textContent = runs.filter(failed).length;
  const query = $("search").value.toLowerCase().trim();
  const filter = $("filter").value;
  const selected = runs.filter(run =>
    (!query || [run.paper_id, run.capability, run.run_id].join(" ").toLowerCase().includes(query)) &&
    (!filter || (filter === "watch" ? watch(run) : filter === "failed" ? failed(run) : run.status === filter)));
  $("runs").replaceChildren(...(selected.length ? selected.map(buildRun) :
    [node("p", runs.length ? "没有匹配的运行。" : "还没有运行。启动管线后，这里会自动显示进度。", "empty")]));
  if (focused) {
    for (const link of $("runs").querySelectorAll("a[data-execution]")) {
      if (link.dataset.execution === focused) {
        link.focus({preventScroll:true});
        break;
      }
    }
  }
}
async function refresh() {
  try {
    const response = await fetch("/api/x5/runs", {cache:"no-store", signal:AbortSignal.timeout(8000)});
    if (!response.ok) throw new Error("request failed");
    lastRuns = (await response.json()).runs;
    render(lastRuns);
    $("live").textContent = `实时 · ${clock(new Date())} · v15`;
  } catch {
    $("live").textContent = "连接中断 · 自动重试";
  } finally {
    setTimeout(refresh, 2000);
  }
}
$("search").addEventListener("input", () => render(lastRuns));
$("filter").addEventListener("change", () => render(lastRuns));
refresh();
