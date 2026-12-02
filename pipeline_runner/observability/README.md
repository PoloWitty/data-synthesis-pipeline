# X5 批次总览：Alloy → Loki → Grafana

控制机上的 Alloy 采集 runner 写入的 `<root>/loki/*.jsonl`，以及托管批次的 `<workspace>/intermediates/*/observability/loki/*.jsonl`，Loki 存储，Grafana 查询。这套服务不影响 runner 或内置的 `pipeline_runner observe`，也不依赖 8092。不要把提示词、论文、原始 provider 日志、`state/` 或 Harbor jobs/ATIF 放进采集目录；Alloy 校验 JSON 格式，不负责脱敏。

## Linux 原生启动

只在**信任本机其他用户**的主机上采集真实日志：所有端口都只监听 `127.0.0.1`，但本机其他用户也能连到无认证的 Loki。不要把 Loki 或 Alloy 端口转发出去。不要以 root 运行。

从官方渠道获取适合系统架构的 Linux 发布版：[Loki](https://github.com/grafana/loki/releases)、[Alloy](https://github.com/grafana/alloy/releases)、[Grafana OSS](https://grafana.com/grafana/download?edition=oss)。配置以 Loki 3.5、Alloy 1.11、Grafana 12.1 为基准，部署时请选择受维护且已打安全补丁的版本。将解压得到的 Loki、Alloy 二进制以 `loki`、`alloy` 为名放进 `PATH`，Grafana 则保留完整解压目录。

如果 Grafana 发行包未内置 Loki 数据源（例如 Homebrew 的 Grafana 13.3.1），先从 [Grafana 插件目录](https://grafana.com/grafana/plugins/loki/) 下载并校验与平台、Grafana 版本兼容的官方 Loki 插件，将其解压到私有的 `$X5_NATIVE_STATE/grafana-data/plugins/`。本部署不启用自动安装插件，也不放宽签名校验。

在仓库根目录设置以下变量，并让三个服务进程使用同样的值：

```bash
export GRAFANA_HOME="/absolute/path/to/unpacked-grafana"
export X5_OBS_ROOT="$(pwd -P)/.x5-observability"
export X5_BATCH_WORKSPACE="/absolute/path/to/agent_workspace"  # 托管批次，可选
export X5_NATIVE_STATE="${XDG_STATE_HOME:-$HOME/.local/state}/x5-observability"
```

独立运行（`--run-dir`）的 `X5_OBS_ROOT` 要和 runner 的 `--observability-dir` 一致；使用 `--workspace` 的托管批次则设置 `X5_BATCH_WORKSPACE`，Alloy 会同时采集 `<workspace>/intermediates/*/observability/loki/*.jsonl`，新批次无需改配置。两者可以同时设置。数据目录需用本机文件系统及可信父目录；脚本要求目录归当前用户所有、权限为 `0700`，日志文件应为 `0600`。`X5_BATCH_WORKSPACE` 本身只要求绝对路径、非符号链接且归当前用户所有，其下由 runner 创建的 `observability/` 仍应为 `0700`。不要用放宽权限的方式解决采集失败。修改这些变量后需重启 Alloy。

仅在首次配置时，为 Grafana 写入一个独立强密码。密码不应出现在命令行、日志或仓库里：

```bash
(
  set +x
  set -eu
  umask 077
  mkdir -p -m 0700 -- "$X5_NATIVE_STATE"
  test ! -L "$X5_NATIVE_STATE"
  test "$(stat -c '%a:%u' -- "$X5_NATIVE_STATE")" = "700:$(id -u)"
  read -rsp 'Grafana bootstrap admin password: ' password
  printf '\n'
  test -n "${password//[[:space:]]/}"
  set -o noclobber
  printf '%s\n' "$password" > "$X5_NATIVE_STATE/grafana-admin-password"
)
```

在三个终端分别前台运行下列命令，或将同样的命令交给用户级服务管理器：

```bash
bash pipeline_runner/observability/run-native.sh loki
bash pipeline_runner/observability/run-native.sh alloy
bash pipeline_runner/observability/run-native.sh grafana
```

Loki HTTP、gRPC 分别使用 `3100`、`3310`，Alloy 管理端口为 `12345`，Grafana 为 `3300`。Grafana 会自动载入 **X5 Loki** 数据源（UID `x5-loki`）和看板。用 `admin` 与初始化密码登录后打开 [X5 批次总览](http://127.0.0.1:3300/d/x5-overview)，也可在 **Dashboards → X5** 中找到。远程访问时，只转发 Grafana：

```bash
ssh -N -L 127.0.0.1:3300:127.0.0.1:3300 <trusted-host>
```

初始化密码不覆盖已有 Grafana 数据库的密码；请在 Grafana 内修改已有账号密码。匿名访问、自助注册、公开看板和快照均关闭。已有 Grafana 实例也可以手动导入 [`dashboards/x5-overview.json`](dashboards/x5-overview.json)，只需配置 UID 为 `x5-loki` 的 Loki 数据源。

## 如何看这个看板

**顶部时间范围就是批次窗口。** 把范围对准批次起止，所有面板即只统计该批次；跨批次查看时不要比较绝对数。看板是批次宏观视图，逐 case 详情仍用 8092 的「运行列表」或 Harbor viewer。托管批次的 8092 服务用 `python -m pipeline_runner observe --port 8092 --workspace <agent_workspace> --batch <batch>` 启动。

- **顶部 KPI**：`在飞` = 最近 10 分钟仍有 `agent_progress` 心跳的 run；`已启动` = 窗口内 `run_started` 次数（重试会新建 run）；`已结束` = `run_finished`；`完成率 = 已结束 ÷ 已启动`；`通过` = `status=passed`；`终态故障` = `run_failure + reason=infrastructure_error`。时间窗没有覆盖批次起点时，已启动会偏小、完成率会高估。
- **批次进程**：完成节奏是每 5 分钟新增的终态运行（按结果堆叠，不重叠，可相加）；在飞趋势是每个点最近 10 分钟有 agent 心跳的 run 数；能力 × 终态构成按能力拆分结果。
- **能力矩阵**：每行一个能力，横向对比已启动、在飞、已结束、通过、业务未通过、基础设施故障和取消。空白表示窗口内没有该类事件，不等于 0。
- **阶段与卡点**：阶段漏斗是进入各阶段的 `execution_started` 次数（含重试）；阶段决策区分推进与阻塞/审计未通过；阶段重试表按阶段与异常类型列出已安排的重试，重试不等于恢复成功。
- **故障归因**：`终态故障归因` 只统计 `run_failure` 的组件/异常类型；`RPC 失败趋势` 统计 `rpc_failed`，包含会自动重试的依赖故障，不能当作终态失败数。`UnknownApiError` 不能直接算成 403；`http_status` 出现在事件里时才可判断。
- **实时运行**：在飞运行表列出最近 10 分钟有心跳的 run、所在阶段和心跳数；最近阶段事件排除高频 `agent_progress`，用于判断是否卡住。
- **无数据不等于零或正常。** 本看板只统计已启动的 run；排队中、尚未启动的批次组合不在 Loki 事件里，需看批次驱动的 `status.json`。当前日志也不含调度器心跳和完整网关请求总量。

默认看最近 6 小时（浏览器时区）。Grafana 时间窗和 Loki 保留期按 **Alloy 采集时间**，不是 JSON 的原始 `at`。首次补采旧文件时，历史事件会以采集时间成批出现（例如 `rpc_failed` 在几分钟内出现一个尖峰），这不代表当时真的发生了这些故障；判断原始发生时间要看 JSON 的 `at`。采集追上实时写入后，时间轴恢复正常。

清理 `agent_workspace/intermediates/` 不会删除 Loki 中已经采集的事件。清理后复用同一个 batch 名称重跑时，旧轮次事件仍会按保留期留在 Loki，默认时间窗会同时包含新旧两轮；此时把时间范围起点设在旧轮次最后一次采集之后，才能只看到当前轮次。

Grafana → **Explore → X5 Loki → Code** 可自由查询。索引标签只有 `job="x5-pipeline"`，其他字段在查询时解析：

```logql
{job="x5-pipeline"} | json | run_id = "your-run-id"
{job="x5-pipeline"} | json | event = "run_failure" | component = "model_gateway"
{job="x5-pipeline"} | json | operation != "" | request_id = "your-request-id"
```

## 检查与维护

- 原生冒烟测试：从仓库根目录运行 `python3 pipeline_runner/observability/smoke_native.py`。需要上述二进制和 `GRAFANA_HOME`，以及空闲的上述端口；如仅测试采集和查询，可加 `--collector-only`，不启动 Grafana。测试使用临时私有目录和合成数据，不读取真实运行日志，退出后清理测试进程及目录。
- 没有数据时，先查服务输出，再检查 `X5_OBS_ROOT`、`X5_BATCH_WORKSPACE` 和权限：托管批次的 JSONL 应在 `<workspace>/intermediates/<batch>/observability/loki/` 下持续写入，且 Alloy 日志里应出现该路径的 `tail routine: started`。Loki 就绪端点是 `http://127.0.0.1:3100/ready`，Grafana 健康端点是 `http://127.0.0.1:3300/api/health`。
- Loki 数据保留 **168 小时（7 天）**，物理删除是异步的。原始 JSONL、状态快照和 Harbor 归档不会随 Loki 到期删除，需另行管理磁盘空间。
- 保留 `X5_NATIVE_STATE` 下的 Loki 数据、Grafana 数据库和 Alloy 读取位置。重置位置可能重放旧文件，位置也不代表 Loki 确认收到了日志。只归档已完成且确认采集的 JSONL，不要截断正在写入的文件。
