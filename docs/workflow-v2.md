# RFC-002 v2.1：任务 DAG 与语义卡片

Go v2 的任务房间默认创建 `dev-ship` 草稿，常驻总控默认 `none`（不创建工作流）。旧房间、迁移房间及显式 `--template none` 保留自由派单模式。本文描述隔离分支实现，不代表生产已部署。

## 模板与确认

| 模板 | 节点 |
| --- | --- |
| `dev-ship` | `design`（coordinator，确认门）→ `implement`（worker-coder，最多重试 2 次）→ `verify`（coordinator，验收门） |
| `batch-case` | `plan`（coordinator，确认门）→ `item-1`（worker-1，最多重试 2 次）→ `aggregate`（coordinator，验收门） |
| `quick-fix` | `execute`（coordinator，最多重试 1 次，验收门） |
| `none` | 无 DAG |

```bash
a2a ctl room create --room demo --slug demo --template dev-ship --workdir /work
a2a ctl role attach --room demo --role worker-coder --workdir /work-worker
a2a ctl workflow show --room demo
a2a ctl workflow set --room demo --file spec.json
a2a ctl workflow activate --room demo
a2a ctl workflow approve --room demo --step design
a2a ctl workflow retry --room demo --step implement --text "补充边界测试"
a2a ctl workflow skip --room demo --step implement
```

`workflow set` 仅编辑当前草稿，支持互斥的 `--template`、`--file`、`--spec`。自定义 JSON 可带工作流 `title`、`checkpoint`；`nodes` 支持 `id`、`title`、`role`、`depends_on`、`max_retries`、`max_bounces`（每节点默认 3）、`retry_to`、`notify`（`silent|milestone`）、`human_gate`、`prompt`；总节点数 1–128，必须无环。单节点 prompt ≤16 KiB，Spec JSON ≤2 MiB，组装 prompt（含上游与反馈）≤64 KiB，上游摘要总预算 32 KiB，始终保留所有父节点 turn_id。`retry_to` 只能引用严格上游，用于图中打回虚线，不限制运行时合法的上游打回。旧工作流级 bounce 字段保留兼容，但不再决定审阅节点额度。

群内 `/workflow` 查看，`/approve [step]` 激活草稿或批准等待节点，`/retry <step> [原因]` 重跑节点及非跳过的下游，`/skip <step>` 跳过。多门等待时必须指定 step。`activate --approve design` 可在同一事务内确认 DAG 并批准初始根门。门只修改节点状态，不暂停房间，其他就绪分支继续执行。`/pause` 是手动暂停，`/resume` 恢复；关闭房间与总控房间拒绝工作流命令。

`activate`、`approve` 及 `say "/approve …"` 只接受终端操作者（空 caller TurnID）或 `trigger=human` 且非工作流、输入非空且每条都是真实飞书群主文字/语音（`source=human|voice`）的调用轮次。跨群 `ctl say` 的 `source=cli` 不算人类授权，也不与真实人类输入合并到同一轮；工作流、回调、定时器和未知 TurnID 不能自批。`--step` 是 DAG 节点，`--node` 仍表示执行主机。

## 运行中修订

用户中途改变目标或调整后续步骤时，先提交完整候选图，预览后再确认：

```bash
a2a ctl workflow revise --room demo --wf default --expect-rev 0 \
  --file revised.json --approve-gate design --summary "调整后续实现与验收"
# 群内回复 /approve，或终端执行：
a2a ctl workflow approve --room demo
# 不采用方案时释放暂停的步骤：
a2a ctl workflow revise --room demo --discard
```

`--file`、`--template`、`--spec` 互斥；`--expect-rev` 可选，指定时拒绝旧版本提案。草稿改用 `workflow set`；Done 或 Archived 后的新工作改用 `workflow next`，普通问答直接回复。

- Done、Running、Failed、Skipped 或有 ActiveTurnID 的节点必须保留原定义；waiting_gate 的定义与结果也保留。只调整 Pending 节点，可新增、改写、换依赖或删除。整图仍须满足 128 节点、无环、有效引用与严格上游 retry_to 规则。
- 提案只暂停被改动、删除及其下游中当前 Pending 的节点；无关分支继续。紫色预览卡含候选 DAG 和增改删摘要；置顶仍展示已确认的图，进度卡注明待确认修订。
- `/approve` 优先处理待确认修订，并重新检查最新执行状态；如指定 `--step`，必须与提案的 `--approve-gate` 相同。候选图、节点状态、版本号和可选 `--approve-gate` 在同一事务生效；指定门必须仍处于 waiting_gate。已经开始或结束的节点若被提案改动，拒绝确认并保留原图。修订生效先作废旧验收回执；同时放行非 checkpoint 阶段的最终门时直接完成验收，不重复发绿卡。若最终门仍在等待，等其他分支全部完成后仅补发一张新的验收绿卡，不自动放行；旧卡失效，新卡可用 👍 或 `/solved` 验收。
- 未变节点的状态与 ActiveTurnID 原样保留，版本增加不影响原运行任务交回结果。确认后两张置顶卡直接替换为新图，不叠加旧版本。提案待确认期间不完成阶段、不验收、不进入下一阶段；取消提案即释放暂停。
- Revision/PendingRevision 保存在 `state_json`，提案与历史分别记录到 `workflow_rev:<room>:<wf>`、`workflow_rev_history:<room>:<wf>`；确认或取消后清除提案记录，历史只保留最近 20 条，确认追加 `WorkflowRevised` 事件。保持 Schema 8，无新迁移。

创建未激活草稿（含 `next` 不带 `--activate`）时发一张紫色图预览，`workflow_draft_notice:<room>:<wf>:<rev>` 去重。草稿停留至少 10 分钟，或可写派单被草稿挡住时，至多补发一次“草稿待确认 · 回复 /approve 激活”提醒。

## 自由派单与每轮提示

只要房间存在工作流，`ctl dispatch`、`ctl say --role worker-*` 与 `NEXT_TARGET` 都不能自由派发可写 Worker，草稿、执行中、等待确认、完成、归档均如此。CLI 和飞书中的 `/worker`、`/worker-<name>` 别名同样受限；给 Worker 的正文不会再次解析为 Hub 控制命令。草稿等待 `/approve`，执行中变更走 `workflow revise`，完成或归档后新任务走 `workflow next`。`--readonly` Worker 仍可执行图外调研/评审，包括草稿、完成和归档阶段；工作流节点轮次本身禁止任何自由派单，连只读也不例外。周期 timer 与 Hub 的 `[LONG_RUNNING_TURN]` 巡检不受影响。`NEXT_TARGET` 被拒会发操作回执，但原轮次的回复和完成记录照常保存。

每个 Coordinator 轮次实际启动时都附带 `[WORKFLOW_STATE]`，包括人类消息、Worker 回报、定时巡检和工作流节点，也包括 Done/Archived 阶段。摘要包含阶段、序号、修订号、状态、归档/待确认标记、完成数、待批门与图外活跃角色，以及一句下一步提示；摘要块最多 2 KiB。64 KiB 预算仅用于工作流节点的 prompt 组装，普通用户消息和图外 Worker 输入不会从尾部截断。图外排队/运行的临时 Worker 在进度卡标为“图外运行中”，不隐藏存量工作。

角色有效指南按短 SHA-256 写入 `guide_hash:<room>:<role>`，仅在 Node 确认接受执行（非 Deferred）或返回成功结果后记录。空会话或指南变化时在下一轮补发一次；未送达、连接错误或升级延期不会消耗刷新机会。既有长会话无需 `/new`，会话不变且哈希相同时不重复。

### Codex 双重硬闸门

所有 `runner=codex` 的角色（含 Coordinator、Worker、Reviewer）都收到两条要求：不增加明确指令之外的防御机制、锁、校验包装或冗余仪式层，被指出后立即拆除；面向人类的结论、方案与汇报必须讲清现象、影响和体验变化，不堆内部命令、字段和状态机黑话。agy/claude 不注入 Codex 专属提醒。Python v1 正式决策前缀同步两条要求。

Coordinator 收到新指令先简短及时确认；收到 Codex/Worker 汇报后，必须核实并用大白话讲清体验变化与利弊，不能直接转发技术黑话。汇报优先级为「用户要求 > 业务 Playbook > 默认简短」；全量题号、指标、逐题表与必报字段不得省略、折叠或用“其余略/详见文档”替代。

## 执行与恢复

- 派发不消耗尝试次数；仅成功/失败终态增加 `attempts` 和 `total_attempts`。普通 CLI 失败可自动重试，即使 Codex/Claude 的 `InputEvidence=Unknown`；明确 `claude_safeguard_refusal` 不自动重试。
- 节点最终失败后保持 Failed，其直接和传递下游仍等待；无关就绪分支继续调度，不新增重试。工作流整体仍为 Failed，告警与置顶标红保留，不误发完成或阶段推进通知。
- `Interrupted/Unknown` 失败且阻塞当前角色 epoch，先 `/new` 再 `/retry`。已知取消、暂停、换会话及本地 superseded 不扣尝试次数。
- 任意当前工作流节点（含 worker-reviewer）可写 `NODE_RETRY: <严格上游节点> [原因]`。成功打回清零当前尝试次数，保留累计次数、跳过的下游和发起节点的 `bounces`。每个审阅节点独立计数，与 CLI `max_retries` 无关。默认前三次自动打回，第四次停在待确认并发紫色 @owner 卡，不把祖先标为失败；可 `/retry <target>` 人工重跑，或 `/approve <review>` 放行。非法目标或繁忙子树同样停在待确认，不消耗 bounce 额度。
- 自动派发最多 1000 轮，同一 CauseID 达限明确失败并红卡告警。缺角色不失败，显示 `waiting_role`，挂载后继续。
- 工作流轮次不走 `NEXT_TARGET` 或旧 `[WORKER_RESULT]` 回调；自由聊天与 DAG 队列隔离，不因 `TASK_STATE` 暂停工作流房间。所有 Coordinator 轮次附 `[WORKFLOW_STATE]`。

### 长轮次巡检与显式取消

Worker 默认无固定墙钟超时（`A2A_WORKER_TIMEOUT_SECONDS` 可选非负秒数，默认 0），Coordinator 仍为 900 秒。Hub 默认每 20 分钟软阈值检查运行中的 Worker；环境变量 `A2A_WORKER_CHECK_INTERVAL` 用 Go duration（例如 `30m`），`<=0` 关闭，非法值回退默认值。实际触发随 Hub 的事件/分钟 tick，不保证精确到秒。

计时始于 `TurnStarted`（缺事件时回退创建时间）。仅 active 房间参与，取消中的轮次不巡检；同一时间桶最多一次，已有排队/运行中的巡检不叠加。优先唤醒同房间启用的 `worker-auditor`（不自检），否则 Coordinator。`[LONG_RUNNING_TURN]` 是独立 timer 轮次，不绑定 DAG；只要求检查日志/产物/进程是否仍有进展，绝不按耗时自动杀进程。

```bash
a2a ctl turn cancel --room demo --turn-id <turn> --text "确认无进展且进程卡死"
a2a ctl turn cancel --room demo --role worker-coder
```

`--turn-id` 与 `--role` 二选一；按角色优先选择运行轮次，否则最早排队轮次，拒绝关闭房间和无活跃轮次。取消命令不会把环境变量 `A2A_TURN_ID` 中的调用者当成目标。群内等价命令 `/cancel <role> [原因]` 返回灰色回执。排队轮次本地终止；运行轮次发送取消并等待 Node 终态确认。显式取消的 DAG 节点失败且不自动重启、不扣尝试次数，用 `/retry <step>` 或 `/skip <step>` 恢复；Node 已确认终止的显式取消即使输入证据为 Unknown 也可直接重试。普通 `Interrupted/Unknown` 仍要求 `/new`。`/pause` 与 `/new` 的已知中断仍回到 Pending，不当作显式取消。

## 看板与卡片

有工作流的任务固定两张置顶卡：`📌 任务档案 · <slug>`（brief）显示模板/并发/阶段版本/启用角色及按角色着色的结构图；`📋 实时进度 · <slug>`（原 live 槽）显示同布局状态图、进度/阻塞/待确认修订/图外运行摘要和命令行，不重复列节点。brief 不随执行状态变化，确认修订时更新；live 图只画运行、排队、重试等离散状态，正文以 `build (21:12起)` 显示固定启动时刻，不再逐分钟重画。零次重试不显示。PNG 渲染或上传不可用时，live 回退文字 DAG，超过 10 节点折叠完成项；卡片序列化上限 24 KB。

Go 纯函数生成 SVG，不压缩链，完整展示每个节点；超过 32 节点使用紧凑框，宽层每行最多 8 节点。可选 rasterizer 通过 `uv run --no-project --index-url https://bytedpypi.byted.org/simple --with resvg-py` 使用系统 Noto Sans CJK 字体，内外统一限时 10 秒，长边动态缩放到不超过 4096px，PNG 上限 8 MiB，失败不阻断卡片。文字降级在超过 20 节点时仅展示前沿就绪与运行/待批/失败节点，折叠远端待执行项；阻塞列表最多列 5 项。图片按 SVG SHA-256 先查内存，再查 SQLite `img_cache:*`，仅缺失时渲染上传；brief 的置顶 ID/轮换状态放 `card_slot:<room>:brief`，不改 rooms 表。每 5 秒快照先比较工作流版本、更新时间、房间状态、活跃轮次和启用角色；未变化且不需沉底时直接跳过卡片构建。角色和启动时间复用同次快照，不再逐节点重查事件。总控仍保持原卡片和同步刷新按钮。

回复指令行 `CARD_TITLE:`（最多 24 字）、`TASK_STATE:`、`NODE_RETRY:`、`NEXT_TARGET:`、`FEISHU_POST:`、`CARD_KIND:` 不出现在正文。异常红、系统回执灰、待拍板紫、完成待验收绿、进展青、总控/Coordinator 默认蓝；节点离线仅更新置顶连通态，不发 `NotReady` 群告警。Worker 默认静默，仅更新置顶卡。所有卡片带去 Markdown/@ 的 60 字内会话摘要；最终门批准沿用已有绿卡，只发灰色操作与验收回执，不再重复发绿卡。完整完成态 DAG 可通过 `/workflow` 保存到聊天历史。

### ReportingProtocol：统一通知与汇报

- 人类文字/语音（`trigger=human` 或带输入 ID）始终直回，`FEISHU_POST: SKIP` 不可静默。非人类 Coordinator 普通成功轮次（Worker 回调、内部派单、timer 和长轮次巡检）**默认静默**，缺失/无效的展示指令不再发卡。
- 兼容外部派单：`trigger=dispatch` 且 `parent_turn_id` 为空时默认回复，除非显式 `FEISHU_POST: SKIP`。总控台（concierge）的 `dispatch_result` 在本轮派单结算后，若无 Running/Queued Worker、无待发 `callback_batch` 且未 SKIP，则发普通汇报卡，不转 NEED_INPUT，也不消耗或受限于里程碑限额；还有 Worker 或刚派发新 Worker 时继续默认静默。
- `TASK_STATE: NEED_INPUT` / `DONE_PAUSED`、无效目标或派单诊断始终发卡；前两者强制决策/验收语义并原生 `@owner`。Hub 自身的 `ROLE_ERROR` 红卡不受策略或合批影响。
- 需要主动汇报的里程碑显式输出 `FEISHU_POST: SEND` 或 `CARD_KIND: milestone`。所有指令键名严格大写，`SKIP` / `SEND` / `milestone` 等展示指令值不区分大小写；普通小写 `card_kind:` 等文本保留。非人类里程碑共用每房间 10 分钟一次的限额，时间戳以 Unix 毫秒存入 `meta.milestone_last_post:<room>`，Hub 重启不重置。超限仅更新置顶进展；人类/决策/验收/诊断不消耗限额，也不受它阻拦，且不会仅因带 SEND 就误标里程碑。
- 防静默沉底：派单结算后，原本将静默的轮次若所在房间不是 concierge、仍为 active，且无 Running/Queued turn、无待发 `callback_batch`、无 `remaining>0` timer、无未归档的 draft/active/waiting_gate 工作流，自动追加 `TASK_STATE: NEED_INPUT` 并写房间状态，发决策卡请用户确认下一步。已有 NEED_INPUT/DONE_PAUSED 指令自身已是必达，不重复兜底；持久 `room_state=DONE_PAUSED|SOLVED` 不被兜底覆盖或再次 @owner，阶段未完工则按阶段状态继续处理；paused/closed/concierge 不兜底。
- 静默只阻止普通 reply outbox 的创建，不影响终态、输入游标、状态写入、健康指标、OnIt 清理、`NEXT_TARGET` 派单或成功进展投影。没有 reply 就不会触发 `onRoomReplySent` 或沉底。每次成功结算写 `meta.room_progress:<room>`，自由派单置顶原位显示精简摘要，沿用 5s/15s PATCH。
- DAG 生成的门禁、里程碑、完工卡和阶段 checkpoint 保持原有语义，不受自由派单汇报节流影响；临时轮次仍不得用 TASK_STATE 更改运行中 DAG 的状态。
- 长上下文模型回复若出现明显退化模板尾部（连续至少 6 个换行后接内部框架标签，或独立的 `<SYSTEM_MESSAGE>` / `<USER_REQUEST>` 块），结算前从退化段截断并保留正常前文，防止内部 prompt 标签进入飞书回复、进展摘要或被当作派单指令。

### Worker 回调合批

自由派单 Worker 终态在结算事务中写入 `meta.callback_batch:<room>`：`session_epoch`（Coordinator 会话）、`first_at_ms`、`deadline_ms`、`items[{turn_id,role_id,phase,reason,reply,cause_id}]`，以 turn_id 幂等去重。默认窗口 30 秒，自首条结果起固定计时，后续结果不顺延。房间已无其他 Running/Queued Worker 时立即释放，因此单 Worker 和并行最后一个结果零额外延迟；仍有 Worker 时到期自动释放当前批次。

Hub 的 deadline timer 自动唤醒，不依赖 60 秒巡检。重启扫描持久批次，过期立即释放，未过期重新挂 timer。每次 wake 先处理控制命令再释放批次，`/pause` 同轮保留到期批次，`/resume` 同轮即可释放。释放通过 `automatic` 创建一个 Queued Coordinator `dispatch_result`，保留预算检查，不打断正在运行的 Coordinator；房间暂停时保留批次，Coordinator 缺失/禁用或 session_epoch 不匹配时丢弃。`/new` 和 room close 同事务清理 `callback_batch`、`room_progress`、`milestone_last_post`。批次删除与入队同事务。合批使用首条结果的 CauseID / ParentTurnID，其余来源保留在批次条目中。

损坏的批次 JSON（含字段类型错误）在追加或重启扫描时记 `slog.Warn`，删除坏键并写 `CallbackBatchCorrupt` 事件；新 Worker 结果可重新建批，其余房间继续处理，不让单个坏键阻断 Hub wake 或无限重试。

单条 prompt 保持 `[WORKER_RESULT] role=… phase=… reason=…\n<reply>`；多条以 `[WORKER_RESULTS n=N]\n` 开头，逐条结果用 `\n---\n` 分隔。DAG Worker 不进入合批。明确的普通取消（`Interrupted/cancelled`）与人工取消一样，不弹红色故障卡，仍结算本轮并照常通知 Coordinator；在 DAG 中可直接重试，不要求先清空会话。真实失败、节点崩溃、超时及其他原因不明的中断仍立即发 `ROLE_ERROR` 红卡，不等批次窗口。

带调用者 Turn 的 Worker `ctl dispatch` 和 `ctl say` 均被拒绝，避免手动报告与自动 `[WORKER_RESULT]` 重复；Worker 应直接结束本轮，DAG 节点由后继接续。外部 CLI（无调用者 Turn）及 Coordinator 的合法派单、同群/跨群 say 保持不变。

Card 2.0 正文中的 `<at id=...></at>` 仅显示提及标签，不产生 IM 层的 `mentions`。配置 owner 时，异常告警、待拍板（`NEED_INPUT` / `gate`）、待验收（`DONE_PAUSED` / `done`）卡片发送成功后，会直接回复该卡一条 `<at user_id="..."></at> <卡片标题>` 文本，触发会话列表的 `[有人@我]`、`@我` 与提及推送，同时保留卡内标签。文本回复使用由卡片 UUID 和 `:mention` 派生的稳定 UUID 去重；失败仅记录告警，不改变卡片的 `sent` 状态或重发卡片。普通回复不触发该通知；里程碑、巡检、Worker 汇报若带 NEED_INPUT / DONE_PAUSED，仍升级决策/验收并通知。跨群消息和系统回执保持原语义，不由正文状态行触发提及。

普通回复（`Card` / `CardWithImage`）使用 `width_mode=fill`，将正文中的标准 GFM 表格拆为根级原生 table，正文顺序不变，围栏与缩进代码不转换。原生表格列宽 auto、冻结首列、每页 10 行、低行高，数值和 Δ 列右对齐；表头与单元格去反引号，加粗或链接列使用 lark_md。超过 5 张表或 50 列时回退为去反引号的 Markdown 表格。按实际 JSON 字节数执行 28KB 护栏（预留时间戳空间）：先回退完整 Markdown，仍超限才保留带明确提示的节选；完整报告仍须由角色发布产物链接。置顶看板保持原有渲染与 24KB 护栏，不受此规则影响。

### 人工验收与群名

`DONE_PAUSED`、`WorkflowDone` 和终门完成不自动标 `[SOLVED]`。最终阶段完成回执带 `solve_on_ack=true`，事务内保存 `solve_state:<room>`；发送成功仅给仍匹配该 outbox ID 的回执绑定 message ID，保留已确认的 Solved 状态。群主对该卡点 👍（`THUMBSUP`）、`OK` 或 `DONE`，发 `/solved`，或批准使 DAG 完成的最终门，才幂等设置 `room_state=SOLVED` 并发灰色验收回执。有工作流时必须当前阶段未归档且 `checkpoint=false`，且当前阶段已 Done，或仅剩唯一一个 waiting_gate 节点未完成；后一种情况在验收事务内同时将终门和阶段置 Done。归档阶段、中间阶段或仍有其他未完成节点时不得验收，失效卡 reaction 不推进终门。Agent 不能通过 `say "/solved"` 自验收。

既有 WS 订阅 reaction-created 事件；发送完成卡后及 WS 重连补偿时各检查一次未验收卡的 reaction，无逐群轮询。比 `done_at` 更新的人类工作消息自动移除 `[SOLVED]`、作废旧回执；`/solved`、`/approve`、`/status`、`/workflow`、`/help` 不作废。旧卡的延迟发送或 reaction 不能恢复失效的验收状态。

### JSON 冷启动与本地图

领域编排在外部 JSON，不内置 Go 模板。三路采购出题示例含 S2R/S3R/S5R 审阅、S3R 回写锁版、Auditor 代码快检、独立 S4 双控和 S5 模型实测及打回边，共 29 节点；按实际任务补充 prompt、挂载启用角色并配置各自工作目录后由人类激活。业务标准与双轨交接以 [RL 适配手册](../skills/agent-to-agent/skill-playbooks/rl-case-creator.md) 为入口。

```bash
a2a ctl room create --room cases --slug cases --template none --workdir /work
a2a ctl workflow set --room cases --file skills/agent-to-agent/skill-playbooks/rl-case-creator.workflow.json
python3 scripts/render_workflow_dag.py --spec skills/agent-to-agent/skill-playbooks/rl-case-creator.workflow.json --out /tmp/cases.png
a2a ctl workflow activate --room cases
```

独立脚本接受 WorkflowSpec 或 `workflow show` 导出的完整 JSON，输出同名 SVG 与 PNG；依赖可选的 uv/resvg-py，不增加 Go 依赖。

零第三方依赖的 `python3 scripts/gen_rl_workflow.py --cases 56,NM06 --mode release --lanes 2 --reviewers 2 --auditors 2 --out /tmp/rl-workflow.json` 生成逐题独立 DAG。所有题入口只依赖 plan，节点用 c_<小写题号>；执行者挂载轻量 lane 控制目录，每题独立 worktree/分支，审阅冻结快照时可切做另一题。Reviewer/Auditor 各默认 2 席，各自逐题写域，另设独立周期巡检与串行 Shipper。release 每题 13 节点，explore 每题 5 节点；rework 的 `--entry s2|s3|s4|s5` 分别每题 13/10/7/4 节点，均加首尾 2 节点。非 rework 仅可 entry=s2。release/rework 每题 S5R 后直接 ship_decide → ship；`--ship-gate per-case` 默认逐题请批，preapproved 在 plan 请人类预授权后逐题自动放行。batch_summary 仅全量对账，不是单题交付门禁。explore 必须授权，保留 Auditor/S4，绝不合入或入题池。容量按 `(max_nodes - 2) // nodes_per_case` 动态计算；21 题 explore 单阶段 107 节点，release 均衡分成 93/93/93 节点三阶段，保留每阶段 K 路。`--split-stages auto|none` 默认 auto，`--max-nodes-per-stage 128`；超限 none 明确拒绝。多阶段 stdout 为 `stages:[{workflow_id,spec}]`，`--out batch.json` 写 `batch-stage-1.json` 等，目录输出 `stage-1.json` 等。

## 顺序多阶段（Schema 8）

每房间最多 16 个阶段，ID 规则同 step。旧工作流迁为 `default/seq=1`。`show|set|activate|approve|retry|skip` 可用 `--wf` 精确定位，省略即最高 seq 的当前阶段；归档只读，不能重开。步骤 ID 可跨阶段复用，角色串行锁仍是 room+role，工作目录锁仍是 host+workdir。

```bash
a2a ctl workflow list --room cases
a2a ctl workflow next --room cases --wf stage-2 --file batch-stage-2.json --activate
a2a ctl workflow show --room cases --wf default
a2a ctl workflow archive --room cases
```

`next` 原子归档当前 Done/Archived 且无在途 DAG turn 的阶段、插入下一阶段并清除旧验收状态；不接受 `--approve`。`--activate` 仅人类来源，或由上一 `checkpoint=true` 阶段完成后精确持久化的 `[WORKFLOW_CHECKPOINT]` Coordinator 原始轮次调用；其子轮次/其他房间不可继承授权。不带 activate 创建草稿，随后仍须人类激活。`set --wf <新ID>` 在前阶段 Done/Archived 后可创建下一草稿；建议使用 next。

中间阶段 Done 发青色阶段里程碑和一次 checkpoint 唤醒，不设置 solve_state；最终阶段自动结束或 `/skip` 完成时发带最终 DAG 的绿色待验收卡，终门则沿用进入 waiting_gate 时已发的绿卡。渲染或上传不可用时追加文字 DAG，保留原完成摘要，历史图永远留在聊天中。`/workflow list` 列全部阶段，`/workflow <stage_id>` 查看历史图。置顶始终两张：brief 顶部加最近 4 阶段进度条，live 摘要带当前阶段 ID，图随当前阶段切换。工作流节点不能通过 `ctl dispatch` 或 `ctl say --role worker-…` 绕过 DAG；审阅用 NODE_RETRY，需要人类决策用 TASK_STATE: NEED_INPUT，总控核验用显式后继节点。

`/retry` 重开当前阶段时立即清空旧 checkpoint TurnID，使旧轮次失去推进授权；再次完成生成新的唤醒和阶段历史卡。当前非归档阶段仍为 Done 且房间恢复 active 后，仅对尚无执行请求、因 `/pause`、`/new` 或 `superseded` 进入 Interrupted 的排队 checkpoint 轮次补建一个新唤醒并更新授权，不重复历史卡。显式 `/cancel`（`operator_cancelled`）、Unknown 原因或输入证据、已下发执行请求以及 Succeeded/Failed 均不自动重建；暂停和关闭房间不唤醒。checkpoint 轮次记录缺失时跳过恢复，不阻塞其他任务。

## 存储与验收

Schema 8 仅新增 `008.sql`：workflows 主键改为 `(room_id,workflow_id)`、增加 seq/archived；turns 增加 workflow_id，旧 DAG turn 回填 default。`compat_min=8`，已发布 `005/006/007.sql` 不改。迁移前自动 `VACUUM INTO` 备份；回退到 Schema 7 或更旧二进制必须先恢复对应 `a2a.db.pre-*`，不能强行降低兼容门槛，会丢失迁移后的进度。生产切换须另行批准，本地试验不操作生产守护进程。

后续请求级探针升级使用独立 `007.sql`，不改上述工作流表；一旦升级到 Schema 7 / `compat_min=7`，回退二进制也必须支持 Schema 7，不可继续套用 Schema 6 `last_good`。统计口径与隔离迁移验收见 [控制台文档](console.md)。

```bash
gofmt -l .
go vet ./...
go test -race ./...
bash scripts/ci.sh
python3 scripts/workflow_trial.py
```

试验固定使用 `/tmp/a2a-wf-trial`，拒绝覆盖已有目录，构建当前分支二进制，启动私有 loopback Hub/Node 与假 agy/Codex，走设计门、自动重试、验收、显式重试，以及按 turn-id / role 取消模拟卡死的 Codex、验证不自动重启再手动恢复，最后停止试验进程并清理目录。全程 `offline: true`，不连接飞书。
