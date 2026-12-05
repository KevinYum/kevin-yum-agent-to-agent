# 控制台卡片 v2：统计窗口与交互

## 房间与角色

房间与协作者合并分组，使用真实飞书群名。内部 4 级优先级为 `error > need_input > active > done/paused`，文案不展示 P0/P1/P2/P3。同级按最近活动倒序，未停止房间（`error / need_input / active`）不受默认 8 项配额截断。

- 房间有错误时先显示错误；否则，最新未归档阶段是草稿、等待人工审批，或有待审批修订时，显示 **`🙋 need_input`**，与显式 `NEED_INPUT` 一致。即使后台仍有 15 分钟定时巡检或运行中的轮次，也不会盖住“等你拍板”的提示；旧阶段和已归档阶段不影响当前显示。
- 房间因等待人类回复而暂停（`NEED_INPUT`）时，直接发文字或语音就会恢复活跃，并清除过期的待答提示，无需另发 `/resume`。这不会改动手动暂停、待验收、已完工或已关闭的状态；工具代发的消息也不会自动解除等待。
- 没有待拍板事项时，`active` 才代表真正在干活（运行、排队或活跃定时巡检）或常驻总控台；未暂停但当前无工作、无定时巡检的任务群也显示 **`🙋 need_input`**，与预期不再工作的暂停、已完成房间区分。
- 自动选择 GPT 来源默认从 ModelHub 起步，卡片统一只显示实际来源 **`ModelHub GPT (gpt-6-astra)`** 或切到兜底后的 **`Ferry-GPT (gpt-6-astra)`**，不再出现混合或策略类占位标签。
- 全局控制台默认不把总控台自身列进任务房间（除非总控台有活跃/异常 Worker），顶部仅保留全局态势计数与紧凑节点状态，隐藏冗余技术字段。
- 卡片内只展示 `Error / Running / Queued` 角色（彻底隐藏 `Idle` 与已卸载 `Disabled` 角色）；无活跃/异常角色的房间直接单行紧凑展示，不再套空壳折叠面板。
- 角色先判断当前 Running，再判断启用状态下的历史失败。失败后已重新进入 Running 的角色在飞书卡片中按正常执行显示（不附带易误解为模型重试的“重试中”标签），不会独自使房间变 error；未运行且最近有效结果失败才是 Error。组标题支持 `2 error · 1 running`、`2 error`、`1 running`，每个角色最多计一次。组内仍按 Error > Running > Idle 排序。
- 模型面板内置并排 **`10m` / `24h`** sub-tab 切换，卡片底部只保留全局操作（打开 Web 控制台 + 手动刷新）。
- 所有顶层折叠面板（任务房间、模型、Recent Events）以及房间子面板统一 `expanded: false`。首次展示、后台刷新、手动刷新工作中态和切桶均默认折叠，不再发出强制展开指令；不承诺跨整卡更新保存客户端手动展开态。
- 任务房间标题直接展示未停止房间的优先级图标摘要，例如 `任务房间 · 🚨 1 · 🙋 1 · 🟢 1`；零活跃时为 `任务房间 · 0 活跃`。所有房间行（无论折叠子面板还是单行）一律统一前置图标（`🚨 / 🙋 / 🟢 / ✅ / ⏸️`），去掉冗余英文状态字。模型标题保持 `模型 · 最近 10 分钟` / `模型 · 最近 24h（分钟桶）`，每条模型统一为紧凑单行，错误率旁保留非零异常标签；有超过 45 秒的慢步或峰值达到 90 秒时，独立提示 `偏慢(峰值 275s · >45s×38)`，没有错误仍显示 `0.0%`。

## 10m / 24h

- Schema 7 独立新增 `model_request_metrics_1m`，主键为 `(node,run_epoch,turn_id,runner,provider,model,minute)`，保存请求级累积计数；按分钟索引聚合，写入时清理早于当前分钟 48h 的桶。已发布的 `005.sql` / `006.sql` 不变，旧 `model_health` / `model_health_1m` 继续写 turn 级历史，但不参与请求级分母。
- 默认读 `minute >= floor((now-600)/60)*60`，24h 读 `minute >= floor((now-86400)/60)*60`，两窗均不超过当前分钟。边界最多多覆盖不足一分钟，不冒充逐秒精确滑窗。
- API `models_10m` / `models_24h` 同时返回；兼容字段 `models` 与默认 `health` 对应 10m，`health_24h` 对应 24h。模型新增 `metric_basis=request`、`requests=ok+errors`、`ok`、`other`；旧字段 `turns` 在新模型对象和窗口汇总中兼容表示请求总数，`error_turns` 表示请求错误数。旧口径仅通过独立 `legacy` 对象返回，`metric_basis=legacy_turn`，不混入汇总。
- 有请求样本时，所有 Agent、provider 统一展示 **`错误率 X.X% (err/total)`**，严格使用 `100 × err / (ok + err)`，范围 0%–100%。`fair_share / queue / http / timeout / quota / reconnect / other` 仅作非零异常标签，不额外放大分子。
- 慢步沿用已有轮次记录，按相同来源/模型保留峰值和次数，不混入请求错误率。自动路由 Codex 的整轮等待可能涉及多个来源，飞书与 Web 在模型区末尾单列 `Codex 慢步`，不归咎于 ModelHub 或 Ferry 中的任何一家。
- 无请求样本且相关节点未声明 `health_req_v1` 时显示 **`待升级 node 探针`**；24h 若存在 turn 历史，另标 **`旧turn口径 X.X% (e/t)`**，旧诊断不全则标 N/A。相关节点均已支持新探针且窗口零请求时显示 **`暂无样本 (0)`**。某模型已有新样本时，只聚合新样本，不用旧节点的 turn 填充分母。
- 飞书每房间以**内存**保存所选桶，默认 10m，Hub 重启回到 10m；Web 切换仅重绘本地快照，不增加服务端写接口。

## 请求级流式探针

- 使用动态 GPT Router 的 Codex Turn 以真实上游 HTTP 尝试计数，包含其内部子 Agent；ModelHub 失败与 Ferry 回退成功分别归属各自 provider/model。Node 禁用该 Turn 的 CLI 估算请求桶，复用已有 HealthReport 与请求分钟表，不重复累计，也不增加 schema。显式 provider 的 Codex 和其他 Runner 沿用以下估算探针。详见 [GPT 路由说明](gpt-router.md)。
- Runner 在 stdout/stderr 读取热路径中只更新线程安全内存计数，不发送 WS、不写数据库、不调用模型。stderr 使用独立 goroutine 的 `bufio.Reader` 实时逐行读取，支持超过 64KB 的行，失败摘要仅保留最后非空行的有界尾部。
- Codex 将连续 reasoning、agent_message、工具派发合为一个模型响应段；并行工具全部结束后打开下一段。每个响应段计一次 `ok`，只有 `turn.completed` 且本轮无响应段时补一次。错误、流错误、重连、失败以及命中诊断的 status 按重试序号去重，没有序号则按 2s 突发窗口去重。
- agy 的 agent_response 和非 user_input 工具派发按 `step_index` 去重计 `ok`。只从模型响应错误、系统状态、重连或 result.error 提取模型错误，工具执行的业务报错不计 `err`，工具输出和正常回复不扫描诊断词。
- Claude 默认仍使用 `--output-format json`，在结果解析时按 `max(1,num_turns)` 计 `ok`，非主动中断的 `is_error` 计一次错误；同时兼容 stream-json 的 assistant（按 `message.id` 去重）和 api_retry（含 system/api_retry）。不更改 Mac 启动参数。
- stderr 按 2s 静默窗口折叠堆栈；窗口内已有 stdout 错误则只补标签。stderr 先到时暂存，待静默窗口或 turn 结束确认，保证双管道调度顺序不导致重复计数。失败退出且此前没有错误时在末分钟补一次 `timeout` 或 `other`；主动中断不补错误，取消之后的输出不参与请求统计，取消之前已经观察到的真实请求结果不撤回。
- `Runner.OnHealth` 每 10s 和 turn 结束回调有变化的累积桶，回调不在管道读取 goroutine 执行。Node 复用已有 WS、10s Ping 和非阻塞唤醒，发送内存脏桶；没有扫盘、额外连接或 LLM token。
- `NodeHello` 增加每次进程启动独立的 UUID `run_epoch` 与 `caps=["health_req_v1"]`。Hub 以 Pong 声明支持后才发送 HealthReport，因此新 Node 连接旧 Hub 不会发送未知信封；旧 Node 省略字段仍正常连接。Hub 在单事务提交后才发 HealthAck；每批最多 256 桶，只有一个在途批次，重连重放最近桶，延迟 ACK 不清除更新后的脏桶。
- SQLite 逐计数字段用 `MAX(existing, incoming)` 合并，所以重复投递、乱序及 Hub 重启不重复累加；不同 Node 进程 epoch 独立计数。Node 保留最近 15 分钟已确认桶以便重放，未确认桶保留到确认；缓冲只在内存，Node 进程异常退出可能丢失尚未确认的数据，不伪称持久消息队列。
- 任一桶 `err` 净增时，在同一事务增加 `meta.health_error_revision` 并唤醒控制台快照；重放和只增加标签不增加该 revision。Running 轮次无须等待结算即可展示新错误，沿用 5s Debounce / 15s MaxWait 刷新契约。

## 回调与刷新

飞书开放平台 → 应用 → **事件与回调 → 回调配置**：选择长连接，并启用 **`card.action.trigger`**（卡片回传交互）。使用已有 SDK WebSocket，注册 `OnP2CardActionTrigger`；不要另起第二条监听连接，无需公网回调 URL。只有开了消息事件不等于开了卡片回调，未开启时服务可正常启动但按钮无反馈。应用需具备消息卡片更新权限及现有 Pin 管理权限；按平台要求发布生效。

- Adapter 校验 Operator open_id 等于 Owner；非 Owner 返回 warning Toast，不读取快照、不调用更新 API。Hub 校验 action、room_id、桶和回调群归属。
- `console_refresh`：同房间防重入，在回调内同步读取最新快照，直接返回最新 `Card{Type:"raw"}`（附带最新 `最近刷新` 时间戳）与绿色 success Toast「已刷新 · HH:mm:ss」，不再走异步 loading 卡 + 后台 PATCH；无 `open_message_id` 时同步回退 PATCH Pin 卡。
- 优先通过回调响应直接刷新点击的卡片；缺失 `open_message_id` 时回退 PATCH 该房间 `pinned_card_id`。仅当目标为 Pin 卡时同步其业务指纹 receipt；验收样卡不会改写 Pin receipt。同房间的后台更新与交互更新串行，不同房间互不占用写入通道；画图和图片上传在占用房间写权前完成。交互开始取消旧待发批次并暂停该房间自动发送，防止旧快照覆盖。任务群大图处理缓慢不会再堵住总控台的同步刷新。
- `console_bucket`：同步读取最新快照并返回所选桶卡片 + Toast，后续自动刷新保持选择；没有回调消息 ID 时直接更新 Pin 卡。切换中同样防重入。
- 快照读取失败直接返回 warning Toast「刷新失败，请重试」而不禁用按钮或卡住卡片；Hub 关闭取消并等待在途交互，不留孤儿 goroutine。
- 整卡只含一个 `最近刷新：YYYY-MM-DD HH:mm:ss 北京时间`，代表全量快照时刻；时间在业务哈希之后注入。自动更新无内容变化时零 PATCH，手动刷新即使内容相同也强制 PATCH 更新时间。
- 离散态及 10m 错误率档位变化仍为 5s Debounce / 15s MaxWait；正常指标和事件每 2m 合刷，旧错误滑出窗口后不超过此周期反映，业务内容未变不调用飞书。

## 静默进展与节点连通态

- Coordinator 每次成功结算在同一事务写 `meta.room_progress:<room>`，包含 `updated_at`（Unix 毫秒）、`title`、`summary`、`state`、`silent`。标题优先 `CARD_TITLE`，否则正文首行截断 24 字；摘要剥离控制指令和标签后压成单行，截断 160 字。失败不覆盖最近成功进展，工作流的权威状态仍由 DAG 管理。
- 自由派单任务群置顶摘要展示 `最新进展：<summary> (HH:mm)`（北京时间）；Console Room 只暴露 `progress`，更新时间直接读取 `Progress.UpdatedAt`（JSON `progress.updated_at`），不再重复提供 `progress_updated_at`。进展变化进入现有离散刷新契约，5s Debounce / 15s MaxWait 原位 PATCH，不新增群消息、不调用回复回调、不触发卡片沉底。工作流任务群仍使用原 DAG 双置顶。
- 损坏的 `room_progress:*` JSON（包括字段类型错误）只记录 Warn 并忽略该房间进展，其余房间继续读取，不阻断全局控制台。`/new` 和关闭房间清理该进展投影、待发回调批次和里程碑限额；`/new` 只换会话上下文，保留已有周期巡检，暂停或关闭房间才清理这些定时器。模型退化尾部的内部框架块在结算前清洗，不进入卡片和摘要。
- 非人类 Coordinator 默认静默；外部 CLI 直接派单默认回复，总控台 `dispatch_result` 在无运行/排队 Worker、无待发批次时默认发普通汇报（两者均可显式 SKIP）。显式里程碑按房间每 10 分钟最多一次，决策、完工待验收、派单诊断和错误仍必达。活跃且未完成任务群无后续工作时升级 `NEED_INPUT`，持久 DONE_PAUSED/SOLVED 和常驻总控台豁免。完整判定和 30 秒 Worker 合批见 [ReportingProtocol](workflow-v2.md#reportingprotocol统一通知与汇报)。
- 节点每个单独一行展示：`boe-cn 🟢 在线 (N running)` / `mac 🔴 离线 (HH:mm)`；从未连接显示 `mac 🔴 离线 (未连接)`。在线节点保留灰字 `升级排空中` / `版本待同步`。离线仍保留 `Queued(reason=waiting_node)` 并在恢复后自动执行，但不再发送群内 `NotReady` / `waiting_node` 告警。
- Node 首次连接失败立即记 `slog.Warn`，失败告警每 60 秒最多一条，携带连续失败计数；收到恢复后的首个 Pong 时记一条 `slog.Info` 并重置计数，但保留上次 Warn 时间，连接反复抖动也不突破限流。正常停止不计失败，不影响在途 Turn。
- 本协议保持 Schema 8 / `compat_min=8`，只复用 `meta` 和现有业务表，不新增迁移、不改 `005/006/007/008.sql`。以下 Schema 7 说明仅为历史请求级探针升级记录。

## Pin 升级、总控台沉底与隔离验证

- **活卡自动沉底（A1 撤回为主 + A2 压行兜底）**：对 `concierge` 控制台卡与工作流任务群的 `📋 实时进度` 活卡生效，对话较多时才将活卡移到会话底部（任务群的静态 `📌 任务档案` 保持置顶不沉底）。触发条件：协调者空闲、最后一条回复已过去至少 5 秒，并且累计回复 ≥ 4 条，或距上次沉底满 10 分钟且期间有新回复。刚重启、尚无上次沉底时间时，需累计 4 条回复，不因刚回 1 条消息就撤回旧卡；没有新回复时也不反复沉底。沉底期间收到的普通刷新只更新新卡，不再撤回重发；后台指标刷新、心跳或其他任务进展同样只原地 `PATCH`。顺序严格为 `发新卡 → Pin 新卡 → 持久化切换 ID → Unpin 旧卡 → DELETE 撤回旧卡`；若撤回遇到非瞬时 4xx 失败则自动降级把旧卡 `PATCH` 为 1 行灰字「↪ 控制台已移至会话底部最新消息」，断电重启幂等续完。
- 已有 schema 2.0 Pin 卡直接 PATCH，无需预先删卡。API 明确返回不可编辑错误时沿用持久化轮换：新发候选卡 → Pin 新卡 → Unpin 旧卡；失败重试不重复发候选卡。

已发布的 `005.sql` / `006.sql` 不得改写。请求级探针使用独立 `007.sql`，升级到 Schema 7 / `compat_min=7`，保留所有旧表和工作流；旧版写入器明确拒绝打开新库。工作流任务群使用 `📌 任务档案`（静态置顶） + `📋 实时进度`（可按上述规则自动沉底）双置顶；concierge 保持单张全局控制台卡并在 `任务房间` 中始终展示自身房间，后台指标仅 PATCH，只有其自身回复触发沉底。

生产迁移、切换和消息发送必须另获授权；本轮验收使用临时 SQLite、本地 HTTP 假服务和以 `mode=ro` 连接一致性备份的生产库副本，仅在 `/tmp/test-mig-v7.db` 上执行 Schema 6 → 7、检查完整性及原业务表摘要不变，验完删除副本。不修改生产 DB、不重启生产 Hub/Node、不发飞书消息。
