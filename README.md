# kevin-yum-agent-to-agent

单主机 WebSocket Hub + 跨机（Mac / BOE-CN Devbox）多角色 Agent-to-Agent 协同引擎与全局 `agent-to-agent` Skill。

核心特点：
- **单主机一套监听（Single WebSocket Hub）**：全机仅 1 个常驻 `tmux a2a_hub` 进程 + 1 条 `lark-cli event consume im.message.receive_v1 --as bot` 长连接，**0 每群轮询、0 孤儿进程、闲置/暂停群严格 0 消耗**，断线自动重连并补漏。
- **灵活拓扑（`1 Coordinator + 0–N Worker + 0–1 Auditor`）**：支持纯 Coordinator 常驻群（如 `A2A 总控台`，`patrol=0m`，可直接查代码/答问题/改简单文件），也支持随时用 `attach-role` 热挂载/卸载多个并行 Worker（`worker` / `worker-1` / `worker-fe`）与 Auditor。
- **原生飞书群语音输入（方案 3 · 飞书 `speech_to_text`）**：在群里直接按住发语音条，自动经 `lark-cli` 下载 → `uv` 缓存的 `imageio-ffmpeg` 解码 16kHz PCM → 飞书开放平台 ASR（>55s 自动按 50s 分片）→ 蓝卡顶部回显转写原文并缓存归档。
- **即时表情确认 + 人类对话零 debounce 抢占**：收到消息 `<300ms` 自动贴 `OnIt` 表情确认、回复完成后自动撤销；连发消息直接 `SIGINT` 打断 Coordinator 的人类对话轮次，基于 `agy` `stream-json` 的 `user_input DONE` 精确 ACK 合并 Confirm 回显。巡检/Worker 交棒轮次不被普通消息误杀，排队后立即处理；`/new /pause /stop /close` 仍立即抢占。
- **置顶实时状态与收口提醒**：每群一张原位刷新的状态活卡，列清启用角色、模型@主机、运行态与 `始于 HH:MM`；仅状态变更和 `/status` 刷新，无定时推送。底部直接聚合 `model-health.jsonl` 的错误率、fair-share/排队/重连与慢步峰值。`NEED_INPUT` / `DONE_PAUSED` 自动 `@owner`；一次性群全部交付与合入完成才标 `[SOLVED]`，待拍板合入/推送时用 `NEED_INPUT`，恢复时移除前缀。
- **双模式通信 + 统一运行目录**：支持 `feishu`（默认）与 `local`（零飞书文件总线）双模式；所有任务与常驻群运行态统一存放在本仓被 `.gitignore` 忽略的 `tasks/` 目录下。

---

## 架构总览

```text
Feishu Groups (1..N rooms, text & voice)
        │
        │  1x App-wide WebSocket Push (im.message.receive_v1 --as bot, 0 polling)
        ▼
┌──────────────────────────────────────────────────────────┐
│  BOE-CN: tmux `a2a_hub` (single process: src/a2a/hub.py) │
│  ├─ Instant `OnIt` Reaction ACK -> auto-clear on reply   │
│  ├─ Voice Pipeline: download -> ffmpeg PCM -> Feishu ASR │
│  ├─ Fast Commands: /help /status /new /pause /resume     │
│  ├─ Per-Room Lazy Slots (0 idle threads for quiet rooms) │
│  │   ├─ Coordinator (agy stream-json + SIGINT/ACK)       │
│  │   └─ 0..N Workers (codex / agy, in-process handoff)   │
│  └─ Persistent State: <repo>/tasks/<slug>/manifest.json  │
└──────────────────────────────────────────────────────────┘
```

---

## 运行期进程清单（A2A v2 Go 控制面 · 详见 [docs/architecture-v2.md](docs/architecture-v2.md)）

A2A v2 将控制面（`BOE-CN` 唯一）与执行节点（`BOE-CN` + `Mac`）彻底解耦，**零每群轮询进程、默认零定时 LLM 巡检**，整套体系在两台机器上的全部进程如下：

| 主机 | 进程 / 任务 | 托管方式 | 数量 | 职责 | 异常恢复 |
| --- | --- | --- | --- | --- | --- |
| **`BOE-CN`** | `a2a hub` | `tmux a2a_hub` | **全局唯一 1 个** | 唯一飞书 Bot WS（`oapi-sdk-go/v3`）、SQLite WAL 账本、单一 Reconciler、Node Broker、Admin Unix Socket | `a2a-guardian` 自动拉起；重启**零中断**在途 Turn |
| **`BOE-CN`** | `a2a node` (`boe-cn`) | `tmux a2a_node_boe` | **1 个** | 执行派给 `boe-cn` 的 CLI 子进程、本地 `runs.jsonl` 与结果 outbox 缓存、孤儿清理 | 独立于 Hub，重连自动对账接续 |
| **`BOE-CN`** | `a2a-guardian` | `tmux a2a_guardian` | **全局唯一 1 个** | 纯标准库零耦合看门狗：liveness 探活、承接安全重启、10m `last_good` 晋升与回滚、Webhook 红卡告警 | `cron` 每分钟 + `@reboot` `flock` 保活 |
| **`BOE-CN`** | `cron` 保活项 | 用户 crontab | 1 条 | 保活 `a2a-guardian` 与 `a2a_node_boe`（`BOE-CN` `systemd --user` `Linger=no`） | OS 级兜底 |
| **`BOE-CN`** | `agy` / `codex` | 按轮临时子进程 | 0..N | 执行单个 Turn（独立 `pgid`），结束即退出 | 由 `a2a node` 追踪与清理 |
| **`Mac`** | `a2a node` (`mac`) | `launchd` / `tmux` | **0 或 1 个** | **仅需调度 Mac 角色时启动**：直连 `BOE-CN` WSS（证书指纹固定 + Bearer Token，`Proxy: nil` 绕过公网代理）、10s 心跳、执行本机 CLI | 合盖/断 VPN 自动离线，恢复后重连对账 |
| **`Mac`** | `claude-proxy` / `agy` / `codex` | 按轮临时子进程 | 0..N | 执行单个 Mac Turn（独立 `pgid`），结束即退出 | 由 `a2a node` 追踪与清理 |

---

## 安装与双机部署

### Go v2 内置只读实时控制台

在 `a2a hub --config <私有配置文件>` 的 JSON 中按需加入：

```json
{
  "console_listen": "0.0.0.0:18790",
  "console_url": "http://10.37.204.87:18790",
  "console_secret": ""
}
```

`console_listen` 留空则不启动；监听失败只记录日志、不终止 Hub。`console_url` 是浏览器可达的地址，总控群（concierge）的「🌐 全局控制台」置顶卡自动附带「🖥️ 打开实时控制台」按钮；按钮不携带访问口令。

控制台顶部展示 Hub、Nodes 在线灯和 SSE 心跳，下方为可快速筛选的 **Tasks / Coordinators / Workers / Models** 四个一等板块与最近 50 条 Events；移动端单列、桌面端双列，无前端构建链、无外部资源、无新增 Go 依赖。`/api/state` 保留原 `hub/nodes/rooms/health/events` 字段，新增 `tasks/coordinators/workers/models`。快照只查询 SQLite 只读连接及内存状态，SSE 每 2s 推送，每连接单槽队列、5s 写超时，慢客户端独立断开重连。运行计时取 `TurnStarted` 事件（缺失显示 N/A），排队计时取 Turn 创建时间；健康统计沿用小时桶，起始桶可能覆盖 24h 边界前不足一小时的数据。

Models 按 `(runner, provider, model)` 跨节点聚合：有 errors / HTTP / timeouts 为 `alert`，仅 fair-share / queue / reconnect / 慢步（>45s）为 `degraded`，否则为 `healthy`。`model_hub` 优先展示排队与慢步，其他 provider 优先展示错误与超时。Schema 4 为健康桶增加 provider 维度；旧桶保留为空 provider，不推断历史归属，升级后不支持旧版写入器回退。

所有端点只接受 GET：`/`、`/api/state`、`/events`、`/enter?code=...`。`console_secret` 留空允许内网直开；配置后从输入页输入口令，校验成功设置 `HttpOnly; SameSite=Strict; Path=/` 会话 Cookie，再 `302 /` 清除地址栏中的口令。这里只读，不暴露任何控制/写入接口；访问口令仍应保存在私有配置中。HTTP 适合可信内网，非可信网络请通过 HTTPS 反向代理访问，并避免代理记录 `/enter` 查询串。

### Go v2 派发与异常回传

`ctl --socket` 默认取 `A2A_ADMIN_SOCKET`，未设置回退 `tasks/admin.sock`；`--room` 默认取 `A2A_ROOM_ID`。新建房间 Coordinator 默认 `boe-cn / agy / gemini-4-neon-high`，Worker 默认 `boe-cn / codex / gpt-6-astra / model_hub`；`--runner agy|claude` 不自动配置 provider，可用 `--provider` 显式覆盖。

```bash
a2a ctl room create --room-id t_demo --slug "示例任务" --workdir /workspace/demo
a2a ctl role attach --role worker-dev --workdir /workspace/demo-worker
a2a ctl dispatch --role worker-dev --text "完成实现并回报验证结果"
a2a ctl artifact publish --room "$A2A_ROOM_ID" --file report.md
```

子进程接收 `A2A_ADMIN_SOCKET / A2A_ROOM_ID / A2A_ROLE_ID / A2A_TURN_ID`，不继承节点令牌与飞书密钥。Unix socket 必须在执行节点可访问。`dispatch` 从当前 Turn 继承 CauseID / ParentTurnID；外部调用无 Turn 时建立新 CauseID，不允许 Coordinator 自派发。Coordinator 首次会话带精简操作引导，自由聊天回复中的独立 `NEXT_TARGET: @worker-dev` 行会被剥离并派发（支持多个目标），控制行之外无正文时发送确认卡。

Coordinator 单轮硬超时为 900 秒；Worker 无固定硬超时，默认每 20 分钟软巡检（`A2A_WORKER_CHECK_INTERVAL`，`<=0` 关闭），优先唤醒 worker-auditor，否则 Coordinator。巡检只检查进展，确认卡死才用 `a2a ctl turn cancel --room <id> --turn-id <id>`（或 `--role <role>`、群内 `/cancel <role>`）显式取消；DAG 节点停在失败，需 `/retry` 或 `/skip`，不会自动循环重启。详见 [工作流执行与恢复](docs/workflow-v2.md)。恢复会话失效时清空会话，下一轮重新建立、不当轮自动重试。自由派单 Worker 的终态通过 `[WORKER_RESULT] role=… phase=… reason=…` 回传 Coordinator；暂停房间保留待处理回调，关闭房间不再启动新轮次。失败红卡携带角色、阶段、Turn 与 stderr 末行摘要，Coordinator 失败时提示重试或 `/new`。

### 标准任务工作流（RFC-002 v2.1）

新任务默认 `dev-ship` 草稿（设计确认 → worker-coder 实现 → 验收），可选 `batch-case`、`quick-fix` 或 `--template none`；总控默认无工作流。`/approve` 激活或批准门，`/retry <step>` 重跑，`/skip <step>` 跳过，`/workflow` 查看。门不暂停房间，Worker 默认静默，任务置顶卡及 Web Tasks 展示实时 DAG。CLI、状态隔离、自审批护栏和 Schema 5 回退要求见 [工作流说明](docs/workflow-v2.md)；隔离试验用 `python3 scripts/workflow_trial.py`。

### 1. Mac 与 `BOE-CN` 软链全局 Skill `agent-to-agent`
```bash
REPO="$HOME/workspace/kevin-yum-agent-to-agent"
mkdir -p ~/.agents/skills ~/.codex/skills ~/.claude/skills
ln -sfn "$REPO/skills/agent-to-agent" ~/.agents/skills/agent-to-agent
ln -sfn "../../.agents/skills/agent-to-agent" ~/.codex/skills/agent-to-agent
ln -sfn "../../.agents/skills/agent-to-agent" ~/.claude/skills/agent-to-agent
```

### 2. 飞书 Bot 应用与权限（仅记录非敏感 App ID，严禁入库 App Secret）

| 环境 | Bot 名称 | App ID | 控制台直达（基础信息 / 权限 / 事件 / 版本） |
| --- | --- | --- | --- |
| **生产** | `生产埃尔文`（原 `俞文康的飞书 CLI`） | `cli_a97c5685d978dbd6` | [baseinfo](https://open.larkoffice.com/app/cli_a97c5685d978dbd6/baseinfo) · [auth](https://open.larkoffice.com/app/cli_a97c5685d978dbd6/auth) · [event](https://open.larkoffice.com/app/cli_a97c5685d978dbd6/event) · [version](https://open.larkoffice.com/app/cli_a97c5685d978dbd6/version) |
| **测试** | `阿尔敏`（A2A v2 联调隔离专用，`lark-cli --profile armin-test`） | `cli_ab9863c054b85cc9` | [baseinfo](https://open.larkoffice.com/app/cli_ab9863c054b85cc9/baseinfo) · [auth](https://open.larkoffice.com/app/cli_ab9863c054b85cc9/auth) · [event](https://open.larkoffice.com/app/cli_ab9863c054b85cc9/event) · [version](https://open.larkoffice.com/app/cli_ab9863c054b85cc9/version) |

> **安全边界**：`App Secret` 与看门狗 Webhook URL 仅存本机 `0600` 配置文件，严禁写入代码或提交 Git；测试与生产严禁共用同一 `App ID`（飞书同 App 多 WS 会负载均衡抢消息）。

必需权限（飞书开放平台 Bot 应用）：
- `im:message`、`im:message:send_as_bot`（发消息与卡片）
- `im:message.group_msg`（接收群内全部消息，含不 `@Bot` 的文字与语音条）
- `im:resource`（下载语音附件）
- `speech_to_text:speech`（调用飞书语音识别）
- `im:message:update`、`im:message.pins:write_only`（状态卡原位刷新与置顶）
- `im:message.reactions:write_only`（贴/撤 `OnIt` 表情确认）
- `im:chat:update`（一次性任务完成/恢复时同步群名）
- 事件订阅：长连接模式 + `im.message.receive_v1`

### 3. 启动 / 查看 / 重启单机全局 Hub
```bash
A2A=~/.agents/skills/agent-to-agent/scripts/a2a.py

python3 "$A2A" hub start --host BOE-CN
python3 "$A2A" hub status --host BOE-CN
python3 "$A2A" hub restart --host BOE-CN
python3 "$A2A" voice-probe --all-hosts
```

---

## 常用命令速查

```bash
A2A=~/.agents/skills/agent-to-agent/scripts/a2a.py

# 1. Step 0 预检并生成确认单（纯只读）
python3 "$A2A" plan my-task \
  --chat-name "我的任务" \
  --repo /data00/home/wenkangyu/workspace/procurement-rl \
  --coord-agent antigravity --coord-host BOE-CN --coord-model agy-cli:gemini-4-neon-high \
  --worker-agent codex --worker-host BOE-CN --worker-model codex-modelhub \
  --auditor-agent none

# 2. 用户确认后建群并接入全局 Hub
python3 "$A2A" summon my-task --yes-user-confirmed ...

# 3. 长期常驻总控群（0 Worker、persistent 防误关、patrol=0m）
python3 "$A2A" summon a2a-concierge --yes-user-confirmed \
  --chat-name "A2A 总控台" --kind concierge --persistent \
  --worker-agent none --auditor-agent none \
  --repo /data00/home/wenkangyu/workspace

# 4. 在任意已有群里动态热挂载 / 卸载 0..N 个 Worker 或 Auditor
python3 "$A2A" attach-role <task_id> --role worker-1 --agent codex --host BOE-CN --model codex-modelhub --post-feishu
python3 "$A2A" attach-role <task_id> --role worker-1 --agent none --post-feishu

# 5. 跨任务查看与旁路同步
python3 "$A2A" list --active --all-hosts
python3 "$A2A" inspect <task_id|slug|中文群名关键词>
python3 "$A2A" say <query> --body "现在进度如何？" --wait 90

# 6. 单测与语音测试
python3 -m unittest discover -s tests -p "test_*.py" -v
python3 "$A2A" transcribe-audio /path/to/sample.opus

# 7. 发布产物到飞书 A2A 产物/YYYY-MM-DD/
python3 "$A2A" publish-artifact /path/to/report.md --name "调研报告"
python3 "$A2A" publish-artifact /path/to/report.pdf --date 2026-12-04
```

飞书模式下，所有面向用户的报告/调研产物必须先发布，再在卡片附真实飞书链接，严禁只给本机路径。`publish-artifact` 使用 user 身份；`.md` 导入云文档，其他格式上传文件；默认本机日期，根/日期目录 token 缓存在 `tasks/.artifact-folders.json`（全局 `--root` / `A2A_TASKS_ROOT` 可覆盖，不入 Git）。同目录批量导入串行执行；若导入仍在处理中，按报错提示查询原 ticket，不重复上传。`--mode local` 不强制发布，保持零飞书调用。

同机交棒不依赖 Bot 自发卡片的 WebSocket 回声：人类或 `say` 触发 Worker 后，即使已回复绿卡，只要回复目标是 Coordinator，仍由 Hub 直接唤醒；同轮 `attach-role` 后先刷新 manifest 再派活。

### 飞书群内快捷命令
- 直接发文字 / 🎤 语音：发给 Coordinator（连发打断人类对话轮，巡检/交棒轮排队；`<300ms` 贴 `OnIt` 表情、完成自动取消）
- `/worker` / `/worker-<名>`：直接向指定 Worker 发指令
- `/auditor <内容>`：直接向 Auditor 提问
- `/new`：零延迟归档当前 `cli_session_id` 并开启全新上下文（群与 Hub 不断）
- `/status` / `/help`：零大模型秒回当前状态或速查表
- `/pause` / `/resume`：暂停 / 恢复自动巡检
- `/stop` / `/close`：仅限一次性工程 Task 群结项归档（`persistent` 常驻群已禁用防误关）
