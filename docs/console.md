# 控制台卡片 v2：统计窗口与交互

## 房间与角色

房间与协作者合并分组，使用真实飞书群名。内部 4 级优先级为 `error > need_input > active > done/paused`，文案不展示 P0/P1/P2/P3。同级按最近活动倒序，未停止房间（`error / need_input / active`）不受默认 8 项配额截断。

- `active` 仅代表真正在干活（存在 `Running` / `Queued` 轮次或活跃定时巡检）或常驻总控台；未暂停但当前 `0 running / 0 queued / 0 timers` 的任务群直接归入 **`🙋 need_input`**（与显式 `NEED_INPUT` 统一，不再多造第五态），与正在干活的 `🟢 active` 及预期无行为的 `⏸️ paused / ✅ done` 明确区分。
- 全局控制台默认不把总控台自身列进任务房间（除非总控台有活跃/异常 Worker），顶部仅保留全局态势计数与紧凑节点状态，隐藏冗余技术字段。
- 卡片内只展示 `Error / Running / Queued` 角色（彻底隐藏 `Idle` 与已卸载 `Disabled` 角色）；无活跃/异常角色的房间直接单行紧凑展示，不再套空壳折叠面板。
- 角色先判断当前 Running，再判断启用状态下的历史失败。失败后已重试的角色显示 `Running（上轮失败重试中）`，不会独自使房间变 error；未运行且最近有效结果失败才是 Error。组标题支持 `2 error · 1 running`、`2 error`、`1 running`，每个角色最多计一次。组内仍按 Error > Running > Idle 排序。
- 模型面板内置并排 **`10m` / `24h`** sub-tab 切换，卡片底部只保留全局操作（打开 Web 控制台 + 手动刷新）。

## 10m / 24h

- Schema 5 的 `005.sql` 在既有小时桶外新增 `model_health_1m`，按 `(minute,node,runner,provider,model)` 聚合。同一写事务双写，分钟桶写入时清理 `minute < floor(now/60)*60-7200`，保留两小时。
- 默认读 `minute >= floor((now-600)/60)*60` 且不超过当前分钟；24h 读 `hour >= floor((now-86400)/3600)*3600` 且不超过当前小时。边界分别最多多覆盖不足一分钟/一小时，不冒充逐秒精确滑窗。
- API `models_10m` / `models_24h` 同时返回；兼容字段 `models` 与默认 `health` 对应 10m，`health_24h` 对应 24h。两窗均补全配置存在但零样本的模型，显示 `0 turns (暂无样本)`，不从旧小时桶伪造分钟数据。
- 普通模型错误率为 errors/turns；model_hub 为 errors 或 quota/insufficient、限流/排队、HTTP、timeout、fair_share、reconnect 的异常轮次并集/turns。主动中断不进入分子分母，重复信号每轮最多计一次，成功但有诊断信号的轮次仍计入异常。缺少新版完整诊断的 model_hub 窗口显示 N/A 与覆盖量。
- 飞书每房间以**内存**保存所选桶，默认 10m，Hub 重启回到 10m；Web 切换仅重绘本地快照，不增加服务端写接口。

## 回调与刷新

飞书开放平台 → 应用 → **事件与回调 → 回调配置**：选择长连接，并启用 **`card.action.trigger`**（卡片回传交互）。使用已有 SDK WebSocket，注册 `OnP2CardActionTrigger`；不要另起第二条监听连接，无需公网回调 URL。只有开了消息事件不等于开了卡片回调，未开启时服务可正常启动但按钮无反馈。应用需具备消息卡片更新权限及现有 Pin 管理权限；按平台要求发布生效。

- Adapter 校验 Operator open_id 等于 Owner；非 Owner 返回 warning Toast，不读取快照、不调用更新 API。Hub 校验 action、room_id、桶和回调群归属。
- `console_refresh`：同房间防重入，返回 info Toast；首次立即返回 `Card{Type:"raw"}` 工作中态，显示「⏳ 正在刷新全部状态…」，刷新及切桶按钮均禁用。后台读取新快照，留出短暂回调响应展示时间，再强制原位 PATCH，恢复按钮。
- 优先 PATCH 回调 `open_message_id`；缺失时回退该房间 `pinned_card_id`。仅当更新的是 Pin 卡时同步其业务指纹 receipt；验收样卡不会改写 Pin receipt。正常后台更新与交互更新共用串行写锁，交互开始取消旧待发批次并暂停该房间自动发送，防止旧快照覆盖。
- `console_bucket`：同步读取最新快照并返回所选桶卡片 + Toast，后续自动刷新保持选择；没有回调消息 ID 时直接更新 Pin 卡。切换中同样防重入。
- 快照读取失败会恢复可点击的旧快照并标明失败，不将旧状态伪装成新快照；PATCH 失败有有界重试和日志。Hub 关闭取消并等待交互后台任务，不留孤儿 goroutine。
- 整卡只含一个 `最近刷新：YYYY-MM-DD HH:mm:ss 北京时间`，代表全量快照时刻；时间在业务哈希之后注入。自动更新无内容变化时零 PATCH，手动刷新即使内容相同也强制 PATCH 更新时间。
- 离散态及 10m 错误率档位变化仍为 5s Debounce / 15s MaxWait；正常指标和事件每 2m 合刷，旧错误滑出窗口后不超过此周期反映，业务内容未变不调用飞书。

## Pin 升级、总控台沉底与隔离验证

- **总控台自动沉底（A1 撤回为主 + A2 压行兜底）**：仅对 `concierge` 房间生效，保证群内始终只有 1 张活卡且停留在会话最底部。触发条件：总控刚发出回复且协调者进入空闲满 5 秒，并且距上次沉底已过 2 分钟或累计回复 ≥ 3 条；后台指标刷新、心跳或其他任务进展绝不触发沉底，一律原地 `PATCH`。顺序严格为 `发新卡 → Pin 新卡 → 持久化切换 ID → Unpin 旧卡 → DELETE 撤回旧卡`；若撤回遇到非瞬时 4xx 失败则自动降级把旧卡 `PATCH` 为 1 行灰字「↪ 控制台已移至会话底部最新消息」，断电重启幂等续完。
- 已有 schema 2.0 Pin 卡直接 PATCH，无需预先删卡。API 明确返回不可编辑错误时沿用持久化轮换：新发候选卡 → Pin 新卡 → Unpin 旧卡；失败重试不重复发候选卡。

生产 schema 4 尚未执行此版 `005.sql`，本轮直接完善未发布迁移。开发分支上早期 schema 5 的临时副本需重建，不应当作已升级数据库使用。生产迁移、切换和消息发送必须另获授权；本轮单测使用临时 SQLite 与本地 HTTP 假服务，不修改生产 DB、不重启生产 Hub、不发飞书消息。
