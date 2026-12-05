---
name: agent-to-agent
description: Coordinate multi-role engineering tasks and persistent Devbox concierge rooms (1 Coordinator + 0..N hot-pluggable Workers) across Mac and BOE-CN Devbox over Feishu (Go v2 single-binary `a2a hub` + `a2a node` + pure-stdlib `a2a-guardian` + embedded read-only real-time Web Console with `Tasks / Coordinators / Workers / Models` views, native `oapi-sdk-go` WebSocket, Feishu voice ASR, instant `OnIt` reaction ACK/clear, zero-debounce `agy` preemption, pinned live status card with console button, `/new` context reset) or zero-Feishu local mode (Agent App direct orchestration via `--mode local` or `a2a ctl`). Backed by repo `~/workspace/kevin-yum-agent-to-agent` (tasks stored under its gitignored `tasks/`). Use whenever the user asks for a2a / agent-to-agent coordination, Feishu voice/text rooms, checking or syncing running A2A tasks (`room list`/`say`/`dispatch`), publishing reports to Feishu Drive (`artifact publish` / `publish-artifact`), dynamically attaching Workers (`role attach`), or operating the Hub/Node/Guardian stack.
---

# agent-to-agent（Go v2 跨机多角色协同与实时控制台协议）

本 Skill 源码、单测与运行态统一维护在个人仓库 `~/workspace/kevin-yum-agent-to-agent`（任务运行目录与 SQLite WAL 位于仓库内 `.gitignore` 忽略的 `tasks/` 下），支持 **Feishu（默认，Go v2 `a2a hub` + `a2a node` + `a2a-guardian`）** 与 **Local 模式（不经飞书总控，直接由当前 Agent App 通过 `a2a ctl` 或 Python v1 `--mode local` 编排指挥）** 两种入口。

---

## 一、核心架构与角色模型（统一 `1 Coordinator + 0..N Workers`）

1. **Go v2 控制面与执行面解耦（SQLite WAL + 直连 WSS）**
   - **`a2a hub`**（BOE-CN 唯一控制面）：原生 `oapi-sdk-go/v3` 飞书长连接、SQLite WAL 状态机（单一写连接）、WSS Node Broker（证书 SHA-256 pinning + 每节点 Bearer Token）、Outbox/Pinned Card 调度，以及内置零依赖**只读实时 Web 控制台**（`Tasks / Coordinators / Workers / Models` 四大一等视图 + Nodes 在线灯 + 2s SSE 推流 + 最近事件流）。总控群置顶卡「🌐 全局控制台」原生附带「🖥️ 打开实时控制台」按钮。**所有 `a2a hub` 重启/切流统一由总控群（`concierge`）统筹执行**：子任务群调用 `a2a ctl hub restart --text "<原因>"` 时，Hub 自动拦截直重启并转发 `[HUB_RESTART_REQUEST]` 给总控群，由总控盘点所有活跃任务后统一平滑重启。
   - **`a2a node`**（BOE-CN 与 Mac 各一个无状态执行守护）：本地 `run_journal`、进程组隔离与超时硬清理；Hub 重启/升级绝不中断正在运行的 Worker/Coordinator Turn。
   - **`a2a-guardian`**（纯 Go stdlib 守护进程）：监控 Hub 存活与进程恢复，异常超限时经飞书自定义机器人 Webhook 发红卡告警。
   - **`local` / Agent App 直驱不丢失**：不需要通过飞书总控群时，当前 Agent App 可直接调用 `a2a ctl`（对在线或 `offline: true` Hub 执行 `room create` / `role attach` / `dispatch` / `say`），或继续使用仓内保留的 Python v1 `--mode local` 文件总线脚本。
2. **统一拓扑与默认模型（总控群与子任务群同构）**
   - **`coordinator`（必选，蓝卡，唯一对用户发声）**：默认 `node=boe-cn`、`runner=agy`、`model=gemini-4-neon-high`。
     - 收到用户消息 `<300ms` 贴 `OnIt` 表情并立即回应用户；不阻塞自身，按需 fork 并异步派发 `0..N` 个 Worker，或派生 `0..N` 个独立子任务群（`room create --kind task`）。
     - 自由派单 Worker 终态在同一事务内持久化回调；默认固定 30 秒合批，同房间无其他运行/排队 Worker 则立即释放。单条 `[WORKER_RESULT]`、多条 `[WORKER_RESULTS n=N]` 唤醒 Coordinator，不打断当前轮次；DAG 沿用后继节点，错误红卡不等合批。
     - 非人类轮次默认静默并更新置顶进展；外部 CLI 直接派单和总控台最后一批 Worker 的汇报默认发卡（可显式 SKIP）。里程碑用 `FEISHU_POST: SEND` / `CARD_KIND: milestone`（每房间 10 分钟最多一次），拍板/完工用 `TASK_STATE: NEED_INPUT|DONE_PAUSED` 必达并原生 @owner；所有指令键名严格大写。人类直回不可 SKIP；活跃且未完成任务无后续轮次、待发批次、巡检或进行中工作流时自动转 NEED_INPUT，DONE_PAUSED/SOLVED 和总控台豁免。详见仓库 `docs/workflow-v2.md` 的 ReportingProtocol。
   - **`worker` / `worker-<name>`（0..N 个，随时热挂载/卸载）**：默认 `node=boe-cn`、`runner=codex`、`provider=model_hub`、`model=gpt-6-astra`（重负载干活默认走 `model_hub`）。
     - Review / 15min 巡检等非 GPT 或需直读 BOE-CN 产物且含评测/RL 语义的 Worker（如 `worker-reviewer`、`worker-auditor`）推荐 `node=boe-cn`、`runner=agy`、`model=gemini-4-neon-high`；仅纯软件代码审计需要跨厂商时可选 `node=mac`、`runner=claude`（严禁在 `BOE-CN` 运行，且须用纯软件工程 QA 话术）。
     - Worker 不直接刷屏飞书群聊，结果回传 Coordinator；异常/超时/崩溃时既发清晰红卡告警（带角色、阶段与 stderr 摘要），也同步回传 Coordinator。
3. **异常自愈、语音、抢占与模型健康**
   - **语音输入**：群内直接发语音条 → Hub 经 `ffmpeg` 转 16kHz PCM → 飞书 `speech_to_text` 转写并回显。
   - **零 debounce 抢占**：`agy` 人类轮次可被新人类消息立即抢占（基于 `stream-json` `step_index` 精确 ACK）；`/new`、`/pause`、`/stop`、`/close` 立即生效。
   - **基础异常保护**：Coordinator 单轮硬超时 15m；Worker 默认无固定硬超时（可用 `A2A_WORKER_TIMEOUT_SECONDS` 设置），默认 20m 软巡检（`A2A_WORKER_CHECK_INTERVAL`，`<=0` 关闭），确认卡死才 `a2a ctl turn cancel --room <id> --turn-id <id>` 或 `/cancel <role>`；DAG 节点停在失败等 `/retry`，不自动重启循环。失败附带 stderr 摘要、失效会话下轮自愈、`BudgetExceeded` 防无限互踢。
   - **模型健康监测（仅观测不自动切模型）**：按 `(runner, provider, model)` 同时记录 10m / 24h `turns / errors / http / timeout / max_wait(s)`，统一以 `error_rate` 展示；普通模型为 errors/turns，`model_hub` 为出现 errors 或 quota/insufficient/限流/排队/重连/HTTP/timeout 的去重非中断轮次/turns。旧 model_hub 样本缺失新版采集口径时标 N/A 与覆盖量，不伪装 0%；无样本配置显式显示 `0 turns (暂无样本)`，默认模型显示 `default`。
   - **控制台卡片**：群名优先读取真实飞书名缓存；Worker 与 coordinator 按任务群分组。模型默认 10m，可切 24h，均用请求分钟桶，错误率为 `err/(ok+err)`；旧 Node 无 `health_req_v1` 显示待升级，旧 turn 数据独立标注不混算。离散态/新异常/10m 错误率跨档触发 5s Debounce / 15s MaxWait，正常指标每 2m 合刷，无业务变化零 PATCH。Owner 可点刷新或切桶：已有 WS 需开启 `card.action.trigger` 回调；刷新先显示工作中态，再异步强制 PATCH。保留内网 Web 按钮，统一「最近刷新：… 北京时间」。
   - **展示优先级与配额**：房间 error > need_input > active > done/paused（不展示 P 前缀），同级最近活动优先；角色 Error > Running > Idle 后按最近活动排序。角色当前 Running 优先于历史 Failed，重试标 `Running（上轮失败重试中）` 而非 Error；组标题同时统计 error / running。NEED_INPUT 属于高优活跃，DONE_PAUSED 才是完成待验收。Hub 根配置 `display_limit` 默认 8，所有 error/need_input/active 永不截断，仅用余量展示 done/paused，省略数指向全量 Web。人工 `/pause` 清除旧等待 meta；只有活动重排不触发高频卡片更新。
   - **待拍板与完结提醒**：`NEED_INPUT` / `DONE_PAUSED` / `ROLE_ERROR` 自动原生 `@owner`；完成绿卡仅待验收。群主点完成卡 👍/OK/DONE、发 `/solved` 或批准最终门，才标 `[SOLVED]`；新的人类工作消息自动移除，Agent 不可自验收。
4. **群内快捷命令（零大模型秒回）**
   - 直接发文字 / 🎤 语音 → `coordinator`
   - `/worker <内容>` / `/worker-<名> <内容>` → 指定 Worker
   - `/new` → 递增 `session_epoch` 开启全新上下文；`/pause` / `/resume` → 暂停/恢复；`/stop` / `/close` → 关闭一次性 Task 群（`persistent: true` 常驻群受保护防误关）。

---

## 二、前置门禁与安全红线

1. **业务 Skill 双加载**：工程 Task 命中 [skill-playbooks/README.md](skill-playbooks/README.md)（如 `a2a-self-evolution`、`rl-case-creator`、`mock-service-development`）时，同时加载对应 playbook 与业务 Skill 原文，原样遵守其汇报与清理要求；未经批准严禁直接覆盖业务 Skill（改动一律放 `*-pending` 草案）。
2. **飞书产物交付铁律（不丢历史产物）**：飞书模式下，所有面向用户的报告/调研产物必须经 `a2a ctl artifact publish`（或 `a2a.py publish-artifact`）幂等发布到飞书云空间 `A2A 产物/<YYYY-MM-DD>/`，卡片附可点击飞书链接，严禁只给本机路径；`--mode local` 保持零飞书调用。
3. **严禁私自建群**：新建独立 A2A 任务群默认先确认中文群名、拓扑与首条目标（用户已明确授权发起的除外）。
4. **已知模型防呆**：`claude` 仅限 `mac` 经 `claude-proxy` 且全程用纯软件工程 QA 话术；同仓并行只用原生 `git worktree`；严禁打印或提交任何密钥、Webhook URL 或 Token。
5. **6 类不可逆红线停等确认**：① 未预批准合入 `main`；② 改白名单外外部/上游仓；③ `force-push`/改写历史；④ 删远端分支或共享基础镜像/他人资源；⑤ 改密钥/凭据/安全配置；⑥ 改 `protected_paths` 或向本群外发消息。

---

## 三、标准操作命令

### 1. Go v2 生产命令（`a2a` 位于 `~/.local/bin/a2a`）

工作流感知版本（Schema 8）默认给 task 创建 `dev-ship` 草稿；自由派单用 `--template none`，concierge 无 DAG。每阶段 1–128 节点，每房间最多 16 阶段，单节点 prompt ≤16 KiB、Spec ≤2 MiB。`a2a ctl workflow show|set|activate|approve|retry|skip --room <id>` 用 `--step` 指定步骤、`--wf` 指定阶段，省略为当前；`set` 仅编辑当前草稿。人类批准门，Agent 严禁自批或借 `say "/approve"`、`say "/solved"` 自验收；门不暂停其他分支。挂载模板所需角色，Worker 默认静默，由 DAG 驱动下游，不用 `NEXT_TARGET`，工作流节点禁止 `ctl dispatch` 和 `ctl say --role worker-…` 自由派单。任意节点可发 `NODE_RETRY: <严格上游step> <原因>`；每节点 max_bounces 默认 3，独立于 CLI 重试，第四次转紫卡人工拍板。生产须独立部署验收，不得因文档更新自行切流。

生命周期四个触发：开工先草稿预览等 `/approve`；完成/归档后新任务用 `workflow next`；运行中转向或用户重塑用 `workflow revise --room <id> [--wf <id>] [--expect-rev <N>] --file <候选图.json> [--approve-gate <等待门>] [--summary "..."]`，紫卡预览后 `/approve` 原子生效；工作流房间永不自由派发可写 Worker。修订只改 Pending 节点，冻结已运行/结束/失败/跳过及 waiting_gate 定义，只暂停受影响的 Pending 下游，无关分支照跑；`workflow revise --discard` 取消并释放。待确认期间不能结项、验收或 next。两个置顶槽直接换新图，不叠版本。草稿创建发一次紫卡，超过 10 分钟或被可写派单撞到时最多再提醒一次。

2A 派单边界：只要房间有工作流，任何阶段都拒绝 `dispatch`、`say --role worker-*` 和 `NEXT_TARGET` 派发可写 Worker；只读调研/评审须挂载 `--readonly`，草稿、完成、归档阶段也允许。工作流节点轮次仍连只读都不能派发；timer 与 Hub 长轮次巡检不受影响。派单被拒不回滚原回复。审批来源必须是实际飞书群主人类/语音输入，跨群 CLI 转述不能冒充人类；空 caller TurnID 的终端操作仍受信任。

所有 Coordinator 轮次（含回报、巡检、Done/Archived）都收到最新 `[WORKFLOW_STATE]`，含版本、待确认修订、门与图外活跃角色；普通问答直接回复，新任务再建下一阶段。指南通过 `guide_hash:<room>:<role>` 自动更新，长会话下一轮生效，无须 `/new`。所有 Codex 角色强制双重硬闸门：不得添加指令之外的防御机制/锁/校验包装/冗余仪式层，被指出后立即拆除；面向人类说清现象、影响、体验变化，不堆内部命令与黑话，但用户或业务 Playbook 要求的全量题号、指标与明细表必须完整保留。Coordinator 收到新指令先简短及时确认；收到 Codex/Worker 汇报先核实，再用大白话讲清体验变化与利弊。汇报优先级为「用户要求 > 业务 Playbook > 默认简短」，全量逐题表与必报字段不得省略、折叠或以“其余略/详见文档”替代。Python v1 正式决策前缀同样执行双闸门。

多阶段用 `workflow list`、`workflow next --wf stage-2 --file stage-2.json [--activate]`、`workflow archive`；next 原子归档 Done/Archived 且无在途 DAG turn 的当前阶段并创建下一阶段，不接受 `--approve`。中间 JSON 标 `checkpoint:true`，完成发青卡并唤醒精确的 `[WORKFLOW_CHECKPOINT]` Coordinator turn，只有该原始 turn 或人类可 next --activate，子轮次无权继承。`/retry` 立即作废旧 checkpoint 授权，再完成发新唤醒与历史卡；房间 active 时仅对尚无执行请求、因 `/pause`、`/new` 或 superseded 中断的排队 checkpoint 补建一次新唤醒，不重复历史卡；显式取消、Unknown 原因或输入证据、Failed/Succeeded 均不自动重建。最终阶段未归档且 checkpoint=false，已 Done 或仅剩唯一 waiting_gate 终门时可由人类验收，验收原子完成终门并标 `[SOLVED]`；`/approve` 终门不重复发绿卡。归档只读，`/workflow <stage_id>` 可查历史图，置顶仍严格两张并显示阶段条。`scripts/gen_rl_workflow.py --split-stages auto --max-nodes-per-stage 128` 自动按独立题组拆分且保持 K 路；release 每题 13 节点，21 题输出 93/93/93 节点三阶段，explore 21 题为单阶段 107 节点。审阅/审计并发池各默认 2 席，rework 支持 s2/s3/s4/s5 入口；达标题逐题交付，不等批次汇总，详见业务 Playbook。

任务双置顶：静态 `📌 任务档案`（模板/阶段版本/角色 + 结构图）与动态 `📋 实时进度`（状态图 + 进度/待确认修订/图外运行摘要）；无渲染能力时回退文字 DAG。采购出题等业务只放外部 JSON；[三路并发示例](skill-playbooks/rl-case-creator.workflow.json) 冷启动：

```bash
a2a ctl workflow set --room <id> --file skills/agent-to-agent/skill-playbooks/rl-case-creator.workflow.json
python3 scripts/render_workflow_dag.py --spec skills/agent-to-agent/skill-playbooks/rl-case-creator.workflow.json --out /tmp/cases.png
```

先补充各节点任务 prompt、挂载对应角色/工作目录，再请求人类激活。JSON 可声明 `title` 和仅画边的 `retry_to`（须严格上游）；脚本输出 SVG/PNG，可选依赖 uv/resvg-py，Hub 渲染限时 5s 并缓存 image key。总控仍单卡，Concierge/Console/Runner 不随此改动。

```bash
# 查看 Hub / 节点 / 房间状态（Coordinator 子进程内已自动注入 A2A_ADMIN_SOCKET 与 A2A_ROOM_ID）
a2a ctl hub status
a2a ctl room list

# 创建新任务群（默认 coordinator = boe-cn / agy / gemini-4-neon-high）
a2a ctl room create --room-id t_<id> --slug "<中文或英文任务名>" --workdir /data00/home/wenkangyu/workspace/<repo>

# 动态热挂载 Worker（默认 node=boe-cn, runner=codex, provider=model_hub, model=gpt-6-astra）
a2a ctl role attach --room <room_id> --role worker-1 --workdir <dir>
# 挂载 Neon Reviewer / Auditor
a2a ctl role attach --room <room_id> --role worker-reviewer --runner agy --model gemini-4-neon-high --workdir <dir>

# 无工作流房间异步派发；工作流房间仅限 --readonly 角色（继承 A2A_ROOM_ID / A2A_TURN_ID）
a2a ctl dispatch --room <room_id> --role worker-1 --text "<具体任务指令>"

# 配置周期巡检（例如每 15 分钟唤醒 worker-auditor）
a2a ctl timer set --room <room_id> --role worker-auditor --interval 900 --remaining 32 --text "<巡检指令>"

# 跨房间发送消息 / 暂停 / 恢复 / 关闭
a2a ctl say --room <room_id> --text "<指令或汇报>"
a2a ctl room pause --room <room_id>
a2a ctl room resume --room <room_id>
a2a ctl room close --room <room_id>

# 幂等发布飞书云文档/文件产物（归档至 A2A 产物/<YYYY-MM-DD>/）
a2a ctl artifact publish --room <room_id> --file /path/to/report.md --name "报告标题"

# 迁移 v1 manifest.json（幂等，保留历史 session 与目录）
a2a ctl migrate-v1 --path /data00/home/wenkangyu/workspace/kevin-yum-agent-to-agent/tasks
```

### 2. Local 文件总线兼容命令（无飞书 Agent App 直驱）

```bash
A2A=~/.agents/skills/agent-to-agent/scripts/a2a.py
python3 "$A2A" summon <slug> --mode local --repo <repo> ...
python3 "$A2A" list --active --all-hosts
python3 "$A2A" publish-artifact /path/to/report.md --name "调研报告"
```

---

## 四、参考文档

- **Go v2 架构与运维手册**：`~/workspace/kevin-yum-agent-to-agent/docs/architecture-v2.md`、`docs/v2-operations.md`、`README.md`
- **特定 Skill 协同手册**：[skill-playbooks/README.md](skill-playbooks/README.md)
- **决策标准与通用清理细则**：[references/decision-standards.md](references/decision-standards.md)
- **角色 Prompt 模板**：[references/role-prompts.md](references/role-prompts.md)
