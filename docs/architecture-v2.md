# RFC: A2A v2 架构设计（个人双机 Go 控制面 + 极简调谐状态机）

> 后续扩展：RFC-002 v2.1 增加任务 DAG（Schema 6）、节点级确认/重试及语义卡片，执行规则与兼容回退见 [工作流说明](workflow-v2.md)。本文 v0.3 保留为基础架构设计。
>
> 执行面扩展：[GPT 动态来源路由](gpt-router.md) 在 Node 进程内实现 ModelHub AIMD/熔断与单次流前 Ferry 回退；沿用既有请求指标协议，无新 Hub、监听进程或数据库迁移。

> **状态**：Draft **v0.3**（已吸收 **Astra 6 Ferry** & **Claude Opus** 双独立架构评审 + `BOE-CN` 实机探针验真；成熟后转正进入 `docs/architecture.md`）  
> **定位**：纯粹个人使用的双机（`BOE-CN` Devbox + `Mac` 笔记本）多 Agent 协同控制面与执行系统  
> **实现基准**：**Go** 静态二进制（`linux/amd64` + `darwin/arm64` 交叉编译）+ 明确声明的少量外部工具  
> **评审留档**：[review-astra6-ferry.md](review-astra6-ferry.md) ｜ [review-claude-opus.md](review-claude-opus.md)  
> **日期**：2026-12-04

---

## 0. v0.2 → v0.3 双评审关键收敛摘要

两位独立架构师（Astra 6 Ferry & Claude Opus）高度一致地指出了 v0.2 的 7 处高危隐患，v0.3 已全部吸收修正并完成 `BOE-CN` 实机核验：

| # | v0.2 原方案缺陷 | v0.3 收敛方案（已定案） |
| --- | --- | --- |
| **1** | `BOE-CN` 执行器内置在 Hub 进程里，Hub 重启/升级会杀掉所有本地在跑 Worker 并诱发二次自杀 | **拆出独立的 `BOE-CN` `a2a node` 进程**（通过 loopback 连 Hub）。Hub 重启零中断本地/远端所有在跑 Turn，本地与 Mac 共用**唯一一套**执行与对账协议。 |
| **2** | 只有“4 对象”，缺少可靠投递账本与 WS 重连补偿 | 明确区分 **4 个领域概念（Node 配置、Room、Agent、Turn 5 态）** + **5 张基础设施表（Inbox、Outbox、Events、Timers、ModelHealth）**；入站 `message_id` 唯一约束 + WS 重连 `catchup`，出站飞书 `uuid` 参数幂等去重。 |
| **3** | 跨机抢占只用布尔 `committed_ack`，混淆“未提交”与“ACK 丢失”；Lease 超时容易被误用作重跑依据 | 明确**四类确认**（事件收妥 / 执行接单 / 输入提交 / 结果落库）；抢占改用 **Inbox 消息级游标（`committed_input_ids[]` + `session_epoch`）**，以节点进程退出后的终态报告为准，无证据视为 `Unknown` 不盲补发；**Lease 仅作失联检测，绝不据此自动重跑或迁移 Running Turn**。 |
| **4** | Guardian 把 `ws_connected=false` 纳入重启/回滚判据，且额外做“拉群消息破熔断”第二套控制面 | **严格分离 Liveness vs Readiness**：回滚与重启仅看进程存活与 `/healthz`；飞书断连由适配层自重连不杀 Hub。**删掉拉群消息破熔断**，改为永不彻底停机的有上限退避（上限 5m）+ 自定义群 Webhook 发红卡（零 token 依赖）；版本化二进制 `bin/a2a-<sha>` 稳定 10 分钟后才晋升 `last_good`。 |
| **5** | Web Console 放 P0 且用 HTTP URL `?token=` 写操作，风险大且范围膨胀 | **Layer A（总控群置顶摘要卡）留 P0**（单写者 + 3s 防抖 + 最大等待上限 + 14 天自动轮换 + 绝对时间戳）；**Layer B（内置 Web Console）降级为 P1/P2 只读观测台**（删除 URL 长期 token 与写按钮，写操作统一走已鉴权的群聊/CLI 命令）。 |
| **6** | 漏掉防无限回调环、owner 白名单、测试 App 隔离与真实依赖清单 | 补齐 **`owner_open_id` 入站白名单**、**`cause_id` 自动回调预算上限**与同 `worktree` 写互斥；Phase 1 强制使用**独立测试飞书 App ID**；删掉“零外部依赖 / 2k 行 / 秒退 Python”的失真承诺，纳入 **v1 行为契约与 Golden Fixtures** 硬门禁。 |
| **7** | `BOE-CN` 实机环境前提未验证 | **已实机验证 3 项硬事实**：① `BOE-CN` SSH 仅开放 `gssapi-with-mic`（Kerberos，无公钥）；② `tasks/` 在本地 `/dev/vdb (ext4)`（280G 可用，SQLite WAL 100% 安全）；③ `systemd --user` 为 `Linger=no`（SSH 退出即清理，因此 `BOE-CN` 仍需 `tmux` + `cron` 保活）。 |

---

## 1. 背景与 v1 架构债务诊断

当前 v1（Python，约 7,300 行：`botmux.py` 3,574 行 + `bridge.py` 2,106 行 + `hub.py` 842 行 + `voice.py` 539 行 + `artifacts.py` 82 行）虽然已实现单机 WS Hub、无 Worker 零巡检（`bridge.py:58`）和同机直接交棒（`hub.py:542`），但在跨机扩展与可靠性上存在 5 个结构性瓶颈：

1. **角色协议层过度特化**：协议层硬编码 `auditor`（`VALID_ROLES`、`buffer_auditor_notes`、`audit-reports.md`），后加的动态 `worker-<name>` 与旧固定路径割裂。
2. **有 Worker 时默认开启 15m 定时巡检**：大量无意义 LLM 空转、与人类对话抢锁；协同本质应默认纯事件驱动。
3. **控制面与执行面未解耦（跨机死结）**：`BOE-CN` 无法反向连回 NAT/VPN 后的 `Mac`，单 Hub 调不起 Mac；而两台机同时用同一 Bot 起两个 WS Hub 会撞上飞书同 `app_id` 长连接负载均衡投递（非广播），导致双 Hub 互抢并随机丢消息。
4. **重启自杀与进程耦合**：`hub restart` 在调用者所在 tmux 进程树同步 `kill-session`（2026-12-04 20:47 事故根因），且本地 Worker 挂在 Hub 进程树下，Hub 一重启就一锅端。
5. **收件与执行状态混杂**：`hub.py:636` 先持久化 `seen` 再入内存 `deque`，崩溃即丢消息；`a2a say` 发 Bot 卡片但飞书 WS 不回声导致旁路唤醒盲区；飞书卡片承载不了实时心跳与日志。

---

## 2. 技术选型与框架评估（Go 基准）

### 2.1 为什么用 Go，且必须如实声明运行期依赖

- **为什么选 Go**：单一静态控制程序（Mac 交叉编译 `linux/amd64` 到无 Go 的 `BOE-CN`）；原生 goroutine、显式进程组信号管理、`embed.FS` 静态资源与强类型状态机。
- **诚实的规模与依赖预期**（不做虚假承诺）：
  - **现实代码规模**：完整覆盖 v1 全部行为契约 + 故障注入单测约 **6,000–9,000 行 Go**（含测试）；核心 Reconciler 约 400–600 行。
  - **明确声明的外部运行期依赖**：
    1. `ffmpeg`（静态二进制，放 `~/.local/bin/ffmpeg`，用于 Opus → 16kHz PCM 转码；纯 Go 解码器对飞书 Opus 兼容性不足）；
    2. `lark-cli`（**首版仅用于 User 身份飞书云盘/文档导入**，避免与本机 `lark-cli` 互相踢掉轮换 `refresh_token`）；
    3. 各执行器 CLI（`agy`、`codex`、`claude-proxy`）；
    4. `ssh`（仅当 Mac 节点采用 SSH 隧道传输时）。

### 2.2 现成开源框架评估（薄自研 vs 二开）

**结论：没有值得为个人双机交互式 CLI 编排直接 fork 的现成 Go 框架；采用「极薄 Go 自研控制面 + 少量无 CGO 精选库」。**

| 候选 | 准确评估 | 结论 |
| --- | --- | --- |
| **薄 Go 自研 + 精选库（采用）** | `oapi-sdk-go/v3`（Bot WS/API）+ `modernc.org/sqlite`（纯 Go WAL）+ `coder/websocket`（仅节点长连接）+ `golang.org/x/sync/errgroup` + `golang.org/x/time/rate` + 标准库 `net/http` / `embed` / `log/slog` / `flag` / `os/exec` | **采用**（零 CGO、零外部中间件、零第二套状态机） |
| **PocketBase** | 可作为 Go 库嵌入，省 CRUD/Auth/后台页，但省不了跨节点执行协议、进程组 `SIGINT` 抢占与 CLI 会话管理 | 不二开 |
| **River** | 已支持 SQLite driver，优秀后台任务队列，但面向非交互式异步 Job，无法直接表达交互式 CLI 会话抢占与输入 ACK | 不二开（避免维护两套任务状态机） |
| **Dagu** | 单二进制 Go 工作流调度器（带日志/UI），适合批处理 DAG，但与连续人机对话和精准打断模型不匹配 | 不二开 |
| **K3s / Nomad / Temporal** | 集群调度 / 企业工作流平台，对个人 2 机场景运维成本倒挂 | 不二开，只抽取 Spec/Status、Lease、Reconciler、Event 思想 |

### 2.3 飞书接入策略（Bot SDK + User CLI 按生命周期切分）

| 能力 | 首版实现 | 关键工程约束 |
| --- | --- | --- |
| **Bot WS 长连接** | `github.com/larksuite/oapi-sdk-go/v3` | Handler **必须在 3 秒内**仅完成 `INSERT INTO inbox_events ON CONFLICT(message_id) DO NOTHING` 并返回；每次 WS（重）连成功后必跑 `catchup_active_rooms` 按 `last_seen_create_time` 补偿。Phase 1 第一周先用 spike 验证 SDK 连接状态探测（logger hook / pong 时间）。 |
| **消息 / Card 2.0 / Pin / Reaction** | `oapi-sdk-go/v3`（Card 2.0 直接拼结构体/JSON） | 所有发消息经 Outbox 表并携带飞书 **`uuid = hash(turn_id, kind)`** 实现 1h 窗口请求去重；Reaction 的 `reaction_id` 落库，启动对账清理孤儿 `OnIt`。 |
| **语音 ASR** | Bot API + 独立 `ffmpeg` 适配层 | 保留 `voice.py` 55s 分片与 16 位 `file_id` 单测语义；语音下载转写异步化，绝不阻塞文字控制命令；**保留 `source=voice` 标记，语音转写出的 `/stop` 等绝不触发控制命令**。 |
| **User 云盘产物导入** | 独立 `ArtifactPublisher` 封装 `lark-cli` | 发布失败只影响交付状态、不重跑 Worker；导入 pending 持久化 `ticket` 继续轮询，绝不重复上传。 |

---

## 3. 核心架构：借鉴 K8s 精髓，但严守个人双机极简边界

只保留 **4 个领域概念 + 5 张基础设施表 + 单一串行决策 Reconciler**，不造通用 CRD/API Server 框架：

### 3.1 领域模型与存储表结构（SQLite WAL，`tasks/a2a.db`）

**4 个领域概念**：
1. **`Node`**（**配置 + 内存状态，不建重表**）：仅 `boe-cn` 与 `mac` 两台机，静态配置能力与标签，内存保存 `Ready / NotReady` 与 `last_lease_mono`（**以 Hub 本地单调时钟为准，不信节点时间戳**），仅在 `Ready ↔ NotReady` 跃迁时写一条 `events`。
2. **`Room`**（表 `rooms`）：`room_id, slug, chat_id (UNIQUE), kind (concierge|task), persistent, status (active|paused|closed), pinned_card_id, pinned_card_created_at, workdirs_json, last_seen_create_time`。
3. **`Agent`**（表 `agents`）：**协议层只有 `role_type ∈ {coordinator, worker}`**；`room_id, role_id (coordinator|worker|worker-*), role_type, node (boe-cn|mac), runner (agy|codex|claude), model, workdir, worktree_branch, session_id, session_epoch, playbook, enabled`。**删掉冗余的 `Agent.phase` 存储字段**（实时由是否存在未终结 `Turn` 推导，消灭双真相源）。
4. **`Turn`**（表 `turns`）：一次具体执行尝试（**`turn_id` 即尝试 ID，网络重传沿用同 ID，显式重试/续跑建新 ID 并关联 `parent_turn_id`**）；收敛为 **5 个 phase**：`Queued(reason) / Running / Succeeded / Failed / Interrupted`。携带 `cause_id`（源头人类消息 ID，用于防无限回调环）、`session_epoch`、`trigger (human|dispatch|dispatch_result|timer)`、`preemptible`。

**5 张基础设施表**（支撑可靠投递、幂等与可观测）：
- **`inbox_events`**：`message_id (PK), room_id, sender_open_id, source (human|voice|cli|timer), target_role, body, state (pending|committed|superseded), committed_by_turn_id, created_at`。
- **`outbox`**：`outbox_id (PK), room_id, turn_id, kind (reply|alert|status_card|reaction), feishu_uuid (UNIQUE), payload_json, state (pending|sent|failed), attempts, next_retry_at`。
- **`events`**：系统级关键事件流（`NodeReady/NotReady`、`TurnStarted/Preempted/Failed`、`HubRestarted`、`BudgetExceeded`，保留 14 天）。
- **`timers`**：显式一次性/有限次定时器（默认为空；随 Room 暂停/关闭自动失效）。
- **`model_health` / `model_health_1m`**：保留 turn 级历史、诊断次数与慢步峰值；不参与新请求级分母。
- **`model_request_metrics_1m`（Schema 7）**：Node 按进程 epoch、turn、模型和分钟上报累积请求计数；Hub 按字段 MAX 幂等合并，供 10m / 24h 实时错误率读取，保留 48h。

### 3.2 极简二元角色 + 默认零定时 LLM 循环

- **`coordinator`**（每群 1 个，默认放稳定的 `boe-cn`，也支持显式指定 `mac`）：面向用户、贴/撤 `OnIt`、决策、向 `worker` 派单、汇报结果。
- **`worker`**（每群 `0..N` 个，命名如 `worker-dev` / `worker-reviewer` / `worker-qa`）：接单执行并回传结果。`auditor` / `reviewer` 完全下沉为 `skills/agent-to-agent/skill-playbooks/` 下的玩法约束，协议层零特判。
- **默认零定时 LLM 巡检**：Reconciler 仅保留 60 秒内存态兜底扫尾（0 LLM 调用、0 飞书调用）。
- **安全与防失控硬护栏**：
  1. **入站 `owner_open_id` 白名单**：仅本人 `open_id` 可触发 Turn 或执行控制命令，他人消息记录忽略。
  2. **自动回调预算（`cause_id` 上限）**：同一条人类消息触发的 `coordinator ↔ worker` 自动接力默认上限（如 20 个 Turn），超限立即暂停并 `@owner` 介入，彻底堵死无人值守无限烧 token 环。
  3. **同 `workdir/worktree` 写互斥**：同一工作目录同一时刻仅允许 1 个 `Running` Agent（只读角色可显式标记 `readonly=true` 共享）。

### 3.3 单一 Reconciler 的正确边界（串行决策、异步 I/O）

Reconciler 永远只做**毫秒级 SQLite 短事务决策与状态迁移**，绝不在循环内同步等 RPC、CLI、ASR 或飞书 API：

> `接收事件 → 短事务入库(inbox/outbox/turns) → 提交 → 有限并发 Worker 池执行异步 I/O → 结果再作为事件回到 Reconciler`

---

## 4. 全局拓扑与运行期进程清单

### 4.1 架构拓扑图（BOE-CN 独立 Node + Mac 独立 Node）

```mermaid
flowchart TB
    subgraph Feishu["Feishu Open Platform"]
        WS["Bot WebSocket\n(全局唯一 1 条长连接)"]
        API["Feishu OpenAPI\n(Bot SDK + 仅 User 产物 CLI)"]
        HOOK["总控群 Custom Webhook\n(Guardian 零依赖红卡告警)"]
    end

    subgraph BOECN["稳定控制机: BOE-CN Devbox (ext4 本地磁盘, systemd Linger=no)"]
        CRON["User cron (1m + @reboot)\nflock 幂等保活"]
        GUARD["tmux: a2a_guardian\n独立极简看门狗二进制\n(仅看 liveness / 10m 晋升 last_good)"]

        subgraph HUB["tmux: a2a_hub (a2a hub 单进程)"]
            F_ADAPT["Feishu Bot Adapter\n(oapi-sdk-go WS + catchup + Outbox)"]
            RECON["Single Reconciler\n(短事务决策 + 回调预算)"]
            DB[("SQLite WAL\ntasks/a2a.db\n(单写连接 · 仅 Hub 打开)")]
            BROKER["Node Broker & Admin API\n(Unix Socket + Loopback/WSS)"]
            WEBUI["Embedded Web Console (P1/P2)\n(只读 HTTP + SSE)"]
        end

        BOE_NODE["tmux: a2a_node_boe\n独立本地执行节点 (a2a node)\n连 Hub loopback · 本地日志/结果缓存"]
        BOE_CLI["按轮临时子进程\n(agy / codex · 独立 pgid)"]
    end

    subgraph MAC["工作站: Mac (0 飞书 WS · 0 权威状态)"]
        MAC_NODE["launchd: a2a node\n主动出站连 BOE-CN (--hub-url)\n10s Ping · 本地日志/结果缓存"]
        MAC_CLI["按轮临时子进程\n(claude-proxy / agy / codex · 独立 pgid)"]
    end

    WS -->|"唯一 1 条 WS"| F_ADAPT
    F_ADAPT <--> API
    F_ADAPT --> DB
    RECON <--> DB
    RECON -->|"统一下发 node=boe-cn"| BROKER
    RECON -->|"统一下发 node=mac"| BROKER
    BOE_NODE <-->|"loopback WS"| BROKER
    BOE_NODE --> BOE_CLI
    MAC_NODE <-->|"WSS+证书指纹+Token\n(或 SSH -L 隧道)"| BROKER
    MAC_NODE --> MAC_CLI
    WEBUI <--> DB
    CRON -->|"flock 保活"| GUARD
    GUARD -->|"每20s /healthz (liveness)"| HUB
    GUARD -.->|"启动失败/回滚告警"| HOOK
```

### 4.2 运行期进程清单（未来直接沉淀至 `README.md`）

| 主机 | 进程 / 任务 | 托管方式 | 数量 | 职责 | 异常恢复 |
| --- | --- | --- | --- | --- | --- |
| **`BOE-CN`** | `a2a hub` | `tmux a2a_hub` | **全局唯一 1 个** | 唯一飞书 WS、SQLite 账本（唯一打开者）、Reconciler、Node Broker、只读 Web Console | `a2a-guardian` 自动拉起；重启**零中断**在途 Turn |
| **`BOE-CN`** | `a2a node` (`boe-cn`) | `tmux a2a_node_boe` | **1 个** | 执行派给 `boe-cn` 的 CLI 子进程、本地结果 outbox 缓存、孤儿进程清理 | 独立于 Hub；升级走 `ctl fleet upgrade` 持久化排空后由独立 Guardian 切换 |
| **`BOE-CN`** | `a2a-guardian` | `tmux a2a_guardian` | **全局唯一 1 个** | 纯标准库看门狗：liveness 探活、承接安全重启、10m `last_good` 晋升与回滚、Webhook 告警 | `cron` 每分钟 + `@reboot` `flock` 保活 |
| **`BOE-CN`** | `cron` 保活项 | 用户 crontab | 1 条 | 仅确保 `a2a-guardian` 与 `a2a_node_boe` 存活（因 `BOE-CN` 实测 `Linger=no`） | OS 级兜底 |
| **`BOE-CN`** | `agy` / `codex` | 按轮临时子进程 | 0..N | 执行单个 Turn（`Setpgid:true`），结束即退出 | 由 `a2a node` 追踪与清理 |
| **`Mac`** | `a2a node` (`mac`) | `launchd` | **0 或 1 个** | 仅需调度 Mac 角色时启动：主动出站连 Hub、10s 心跳、执行本机 CLI 与孤儿清理 | 合盖/断 VPN 自动离线，恢复后重连对账 |
| **`Mac`** | `claude-proxy` / `agy` / `codex` | 按轮临时子进程 | 0..N | 执行单个 Mac Turn（`Setpgid:true`），结束即退出 | 由 `a2a node` 追踪与清理 |

---

## 5. 最小分布式执行协议与跨机节点设计

### 5.1 明确四类确认（不混用、不猜测）

| 确认类型 | 产生点 | 语义 |
| --- | --- | --- |
| **① 事件收妥** | Hub WS Handler | `inbox_events` 按 `message_id` 唯一入库提交（飞书 3s 内返回）。 |
| **② 执行接单** | Node `StartTurn` | Node 按 `turn_id` 幂等登记本地 `runs.jsonl` 后返回 `accepted`（重传同 `turn_id` 直接返回已有状态，**绝不二次拉进程**）。 |
| **③ 输入提交** | Node 终态报告 | 终态携带 `committed_input_ids[]`（及 `session_id / session_epoch / step_index`）。对 `agy` 来自 `stream-json` `user_input DONE`；对无精确 ACK 的 `codex`/`claude` 记为未确认/未知。 |
| **④ 结果落库** | Hub 结算事务 | Hub 按 `turn_id` 幂等写入结果与下一跳回调并回复 `result_ack`；**收到 `result_ack` 前，Node 永久保留本地结果缓存**。 |

### 5.2 跨节点抢占与 `SIGINT` 取消（封死竞态）

1. **进程组严格取消**：Node 使用 `os/exec` + `SysProcAttr{Setpgid: true}`，**禁止直接依赖 `exec.CommandContext` 默认直杀**，必须显式保留 v1 的 `-pgid` 优雅终止链（`SIGINT` → 宽限期 → `SIGTERM` → `SIGKILL`），并读尽 stdout/stderr 尾部事件再回报终态。
2. **基于 Inbox 游标的通用合并规则**：
   - `CancelTurn(turn_id)` 幂等：若该 Turn 已自然结束，直接回终态。
   - **以节点退出后回报的 `committed_input_ids[]` 为唯一准绳**（不以中途可能丢失的流式事件做判断）。
   - 若断联导致无法确认是否已提交，状态记为 **`Unknown`**，**绝不自动重发或盲开第二轮**，提示用户或等节点重连对账。
   - 排队中的多条未 commit 人类消息自动合并为**同一个新 Turn**。
   - `/new` 递增 `session_epoch`，任何旧 `session_epoch` 的迟到结果一律丢弃，绝不把旧 `session_id` 写回。

### 5.3 失联与重启统一恢复矩阵（`BOE-CN` 与 `Mac` 完全一致）

> **铁律：Lease 超时只证明失联，绝不证明进程已停，严禁据此自动重跑或迁移 Running Turn。**

| 场景 | Hub / Node 动作 | 是否重跑 |
| --- | --- | --- |
| 派发前节点 `NotReady` | `Turn` 保持 `Queued(reason=waiting_node)`，仅置顶卡显示离线，不发群告警；节点恢复后自动派发 | 首次执行 |
| Hub 重启，Node 与 CLI 仍存活 | Node 重连后上报 `running_turns[]` 与本地未 ACK 的已完成结果，Hub 无缝接续/结算 | **不重跑** |
| Node 离线期间本地 Turn 已跑完 | 重连后重放本地 outbox 结果，Hub 按 `turn_id` 去重入库并触发 Coordinator 回调 | **不重跑** |
| Node 自身崩溃重启 | 启动时读本地 `runs.jsonl`，校验 `pid + start_time`（防 PID 复用）清理孤儿进程，上报该 Turn 为 `Interrupted(reason=node_crashed)`；通知 Coordinator 决策，不盲跑 | **不自动盲跑** |
| 发起 `hub restart` 的 Turn 自身 | Hub 收到重启指令进入 `pending_restart`，等该 Turn 结束后再通知 Guardian 执行重启（配合独立 `a2a node`，已彻底消除自杀环） | — |

### 5.4 Mac 节点传输选型（已结合 `BOE-CN` 实机核验）

协议与传输解耦：`a2a node --hub-url <url>` 只认一个 WebSocket URL（自定义 8 种消息信封 `{type, id, turn_id, session_epoch, payload}`，不引重型 JSON-RPC 框架），应用层每 10s Ping、30s 读超时。

已实测确认 **`BOE-CN` SSH 仅开放 `gssapi-with-mic`（Kerberos，不支持公钥）**，因此按合规条件**二选一（不同时养两套 fallback）**：
1. **首选（若公司合规允许 `BOE-CN` 监听内网端口且 Mac VPN 可直达）**：**直连 WSS + 自签证书指纹固定（`VerifyPeerCertificate` ~20 行）+ 每节点独立 Bearer Token**。彻底摆脱 10h Kerberos 票据过期与 SSH 子进程监管；主机地址放配置项不写死 IP。
2. **备选（若不允许开内网端口）**：**Kerberos SSH `-L` 隧道**（非交互认证 `BatchMode=yes`、失败即退由 `launchd` 退避重连，显式接受合盖后跨票据周期需 `kinit` 的已知边界）。明确不引入 Tailscale / FRP 等影子 IT 组网。

**跨机文件与产物边界**：`BOE-CN` 与 `Mac` 不共享磁盘；代码靠 Git（记录具体 commit SHA，而非仅分支名）同步；脏工作区与 `session_id` 绑定所在节点不迁移；Mac 本地产物由 Mac 节点侧直接调用 `ArtifactPublisher` 上传飞书云空间并返回 URL，失败则如实报错。

---

## 6. 总控台置顶卡与 Web 控制台（分期与安全收敛）

### 6.1 Layer A（P0 必做）：总控群置顶「🌐 A2A 全局控制台」卡

总控群（`kind=concierge`）维护唯一 1 张合二为一的置顶全局状态卡（普通任务群仅维护单群状态卡）：
- **展示内容（全部使用绝对时间戳，不写会过期的“10 秒前”）**：
  - Hub / 节点状态 ｜ 以飞书真实群名分组的 coordinator / Workers（status、error/running 数、节点与模型）｜ 默认 10m、可切 24h 的模型请求 `error_rate / err/requests` 与非零异常标签 ｜ 折叠 Recent Events ｜ Web 入口、Owner 刷新/切桶按钮 ｜ 统一最近刷新时间。
- **防限流与防失效工程规则**：
  - **`Cards.Run` 单写者串行更新**：离散状态/异常/10m 错误率跨档事件立即 Request，**5s 防抖 / 最大等待 15s**；正常成功统计与事件滚动 **2m 合刷**；业务 JSON 的 SHA-256 不含底部刷新时间，未变化零 PATCH（重启后同样适用），避免折叠面板频繁收起。手动刷新先返回工作中卡片，再强制原位 PATCH，与自动更新串行且取消旧待发批次。
  - 卡片和 Web 共用 `internal/console` 的只读 Snapshot；新请求级口径统一为 `err/(ok+err)`，异常子类不重复计分。旧节点无 `health_req_v1` 显示待升级，旧 turn 历史独立标识；能力协商、WS 累积快照与 ACK、去重规则详见 `docs/console.md`。
  - 展示态独立于调度 status：error > need_input > active > done/paused，文案不展示 P 前缀，closed 不占卡片配额。同级按完整历史的 last_activity_at（毫秒）倒序，角色按 Error > Running > Idle 后按最近活动排序。角色先判断当前 Running，历史失败仅加重试标注；未运行且最近有效结果失败才显示 Error。
  - 根配置 display_limit 默认 8：error/need_input/active 无条件全显，仅以余量补齐最近 done/paused，省略数链接到全量 Web 视图。活动引起的重新排序不进入 Class 1 离散指纹，仍每 2m 合刷；房间/角色状态改变则即时 Request。分钟桶双写、回调配置及 Pin 升级详见 [控制台交互设计](console.md)。
  - 全局 `x/time/rate` 令牌桶限流，429 按响应退避；**卡片更新失败绝不阻塞或回滚 Turn 结算与 OnIt 撤销**；
  - **14 天自动轮换**：记录 `pinned_card_created_at`，超过 13 天或 `patch` 返回不可编辑错误时，自动发新卡 → 置顶 → 取消旧卡置顶。

### 6.2 Layer B（P1/P2 后置）：Hub 内置**只读**实时 Web 控制台

- **首版严格只读**（所有写/运维操作继续走已有 `owner_open_id` 鉴权的飞书群命令或 `a2a ctl`），避免暴露公网/内网写接口面。
- **删除 URL `?token=` 长期密钥**：SSH 模式下通过本机端口转发访问；内网 HTTPS 模式下使用一次性短时 code 换 `HttpOnly; SameSite=Strict` Cookie。
- SSE 慢客户端设有限发送缓冲，队列满主动断开令前端重拉快照，绝不阻塞 Hub 状态机。
- 手机飞书 Webview 访问内网 HTTP/自签 HTTPS 的可行性在 P1/P2 开工前先做 5 分钟真机实测验证。

---

## 7. 高可用自愈：`a2a-guardian` 与安全升级

1. **独立零耦合二进制 `cmd/a2a-guardian`**：运行依赖仅 Go 标准库及纯标准库的 `internal/version` 身份包，编译期**禁止 import `internal/hub` / `internal/store`**（CI 静态检查）。
2. **严格分离 Liveness 与 Readiness**：
   - **Liveness**（进程存活 + 本地 `/healthz` 200）：只有 Liveness 失败才触发重启或回滚。
   - **Readiness**（`ws_connected`、`mac` 节点在线）：飞书 WS 抖动由 Hub 适配器内部退避重连，**绝不触发 Hub 重启或版本回滚**；仅在 WS 持续断开超 10 分钟发告警并最多尝试一次平滑重启。
3. **永不彻底停机 + 自定义 Webhook 告警**：
   - 删除“Guardian 轮询总控群 3 条消息破熔断”的第二套控制通道；
   - 改为指数退避拉起（`5s → 15s → 60s → 300s` 上限，**无限重试永不死锁**）；连续失败 ≥3 次通过总控群**自定义机器人 Webhook URL**（纯 HTTP POST，零飞书 token 依赖）发红卡附最近 30 行 stderr。
4. **版本化二进制与安全回滚**：
   - 部署采用版本化二进制 `bin/a2a-<sha>` + `current` / `last_good` 软链；
   - 新版本启动且 Liveness 稳定运行 **10 分钟**后才晋升为 `last_good`（`--probation` 可配置）；若 30 秒内无法通过 Liveness，或完整 probation 前崩溃，Guardian 自动切回 `last_good` 并 Webhook 告警。Node 可使用 `--ready-file`，首次握手后 Hub 断连不影响 liveness，退出 75 为无失败计数的升级交接。
   - **SQLite 迁移铁律**：所有 schema 变更严格只允许 **additive（仅加表/加列）**，保留 1 个版本的向下兼容窗口（`compat_min`），每次迁移前执行一致性备份 `VACUUM INTO a2a.db.pre-<sha>`。
5. **SQLite 并发纪律**：**全机只有 `a2a hub` 一个进程打开 DB**（`a2a ctl` / Guardian / Node 一律走 Admin Unix Socket/API）；单写连接（`SetMaxOpenConns(1)` + `_txlock=immediate` + `_pragma=busy_timeout(5000)`），短事务内严禁 I/O；已实测 `tasks/` 位于本地 `/dev/vdb (ext4)`。
6. **本地权威发布**：`scripts/ci.sh` → `scripts/release.sh` → `scripts/deploy.sh` 构建并校验两平台、两二进制 Manifest；禁止 `.github/workflows/`。Hub 复用 Node TLS/Bearer listener 提供 `/releases/`。`ctl fleet upgrade` 的 desired release 与每节点状态只存现有 `meta`，不改 schema；`upgrade_v1` 协商、排空、Hello 重放和失败 operation ID 锁定详见 [操作说明](v2-operations.md)。

---

## 8. 目标 Go 目录结构与分阶段迁移验证

```text
kevin-yum-agent-to-agent/
├── cmd/
│   ├── a2a/              # 主二进制: hub | node | ctl (room/role/say/timer/artifact)
│   └── a2a-guardian/     # 独立零耦合看门狗二进制 (纯 stdlib，禁止 import internal/hub)
├── internal/
│   ├── model/            # Room / Agent / Turn(5态) / Event / Envelope 定义
│   ├── store/            # SQLite WAL (单写连接 + embed.FS additive 迁移 + Inbox/Outbox)
│   ├── reconciler/       # 单一 Reconcile Loop (短事务决策 + 回调预算 + workdir 互斥)
│   ├── feishu/           # oapi-sdk-go/v3 Bot WS/Card/Pin/Reaction/ASR + catchup + 14天轮换
│   ├── artifact/         # ArtifactPublisher (首版封装 lark-cli --as user)
│   ├── runner/           # CLI 执行器 (agy/codex/claude-proxy + Setpgid 信号链 + 拒答/健康解析)
│   ├── broker/           # Node Lease(单调时钟) + WS 双向信封 Broker + Admin Unix Socket
│   ├── node/             # a2a node 客户端 (BOE-CN 与 Mac 共用: 本地 runs.jsonl + 结果 outbox + 孤儿清理)
│   └── console/          # [P1/P2] 只读内置 Web 控制台 (embed.FS HTTP + SSE)
├── testdata/golden/      # 从 v1 tests/test_a2a.py 导出的行为对齐 Golden Fixtures
├── skills/agent-to-agent/# Skill 文档与 Playbooks (含原 auditor/reviewer 玩法)
├── docs/                 # 成熟后转正的 architecture.md
└── wenkang_tmp/          # 当前 RFC 草案与双专家评审存档
```

### 分阶段实施与硬验收门禁（全程零影响在线 `t_abb97a97`）

- **Phase 0（前置核实，0.5 天）**：① 确认公司对 `BOE-CN` 监听内网端口的合规要求（决定 Mac 走 WSS 还是 Kerberos SSH）；② 申请 1 个**独立测试飞书 Bot App**；③ 从 v1 `tests/test_a2a.py` 导出 Golden Fixtures（`stream-json`、拒答识别、ASR 55s 分片、模型健康口径）。
- **Phase 1（Control Plane + BOE-CN 独立 Node + Guardian，用独立测试 App）**：
  - 实现 `store`、`reconciler`、`feishu`（含 WS `catchup`、14 天卡片轮换）、`broker`、`node`、`runner`、`a2a-guardian`；
  - **强制故障注入验收**（不通过绝不进下一阶段）：
    1. 同一飞书 `message_id` 重复投递 & `StartTurn` 接单 ACK 丢失 → 不重复启动进程；
    2. `CancelTurn` ACK 丢失、输入 ACK 迟到、`/new` 后旧 `session_epoch` 迟到 → 状态不污染；
    3. 强杀 `a2a hub` 时 `BOE-CN` / `Mac` Node 上运行中的 Worker 持续存活，Hub 重启后准确接续结果；
    4. 模拟飞书 WS 断开 → 绝不重启正在工作的 Worker；
    5. 模拟卡片持续 429 → 不阻塞 Turn 结算与 `OnIt` 撤销；
    6. **v1 行为契约回归全绿**：持久群 `/stop` 保护、语音不执行命令、暂停态人类消息规则、错误红卡、Claude 拒答清 session、Claude 仅 Mac、`owner_open_id` 白名单、回调预算熔断、模型健康口径。
- **Phase 2（Mac 远端 Node）**：上线 Mac `launchd` `a2a node`，在测试 App 下实测 `coordinator@mac` 与 `worker@mac`、合盖断 VPN 排队、重连对账、远程 `SIGINT` 抢占与 Mac 侧产物发布。
- **Phase 3（灰度切流，保护 `t_abb97a97`）**：
  - 选 `t_abb97a97` 轮次间隙执行原子切流：暂停新派发 → 等在途清空 → 导出迁移必要 `tasks/*/manifest.json` 到 `tasks/a2a.db` → 停旧 v1 Hub 并 `pgrep -f "event consume"` 确认 0 残留 → 启动 v2 `a2a node` + `a2a hub` + `a2a-guardian`（自动 `catchup` 补漏切换窗口消息）。
  - **诚实声明回滚边界**：Go 相邻版本支持 1 个版本的 additive 兼容回滚；**v2 正式接收新任务后不再承诺无损秒退回 Python v1**（保留 `v1-python` tag 仅作紧急止血重启，不反向迁移 SQLite 状态）。
- **Phase 4（P1/P2 只读 Web Console）**：先 5 分钟真机实测手机飞书 Webview 可达性，再上线只读 SSE 控制台（实时心跳、事件流、日志尾查看）。

---

## 9. 已拍板结论（2026-12-04 22:37 用户确认，可进入 Phase 0/1）

1. **Mac 节点传输（已定案）**：已实测 `Mac → BOE-CN` 内网端口直通，确定采用 **直连 WSS + 自签证书指纹固定（`VerifyPeerCertificate`）+ 每节点 Bearer Token**；Go 客户端显式设置 `Proxy: nil` 强制直连内网绕过公网代理（Clash Verge），公网请求照常走代理。
2. **飞书双环境隔离（已定案，已写入 `README.md`）**：
   - **生产 Bot**：`cli_a97c5685d978dbd6`（`生产埃尔文` / 原 `俞文康的飞书 CLI`）
   - **测试 Bot**：`cli_ab9863c054b85cc9`（`armin-test` / `阿尔敏`，Phase 1/2 联调专用，零影响线上 v1）
3. **Guardian 告警通道（已定案）**：在 `A2A 总控台` 配自定义群机器人 Webhook URL（仅存本机 `0600` 文件），`a2a-guardian` 零 token 依赖直发红卡。
4. **飞连波动与切节点**：Mac 节点断连时支持非 Mac 独占角色快速切回 `BOE-CN`；Mac 恢复连线自动重连对账。
