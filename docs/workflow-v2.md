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

`workflow set` 仅草稿可用，支持互斥的 `--template`、`--file`、`--spec`。自定义 JSON 用 `nodes` 数组，节点字段为 `id`、`title`、`role`、`depends_on`、`max_retries`、`notify`（`silent|milestone`）、`human_gate`、`prompt`；总节点数 1–32，必须无环。`max_bounces` 默认 3。

群内 `/workflow` 查看，`/approve [step]` 激活草稿或批准等待节点，`/retry <step> [原因]` 重跑节点及非跳过的下游，`/skip <step>` 跳过。多门等待时必须指定 step。`activate --approve design` 可在同一事务内确认 DAG 并批准初始根门。门只修改节点状态，不暂停房间，其他就绪分支继续执行。`/pause` 是手动暂停，`/resume` 恢复；关闭房间与总控房间拒绝工作流命令。

`activate`、`approve` 及 `say "/approve …"` 只接受终端操作者（空 caller TurnID）或 `trigger=human` 且非工作流的调用轮次；工作流、回调、定时器和未知 TurnID 不能自批。`--step` 是 DAG 节点，`--node` 仍表示执行主机。

## 执行与恢复

- 派发不消耗尝试次数；仅成功/失败终态增加 `attempts` 和 `total_attempts`。普通 CLI 失败可自动重试，即使 Codex/Claude 的 `InputEvidence=Unknown`；明确 `claude_safeguard_refusal` 不自动重试。
- `Interrupted/Unknown` 失败且阻塞当前角色 epoch，先 `/new` 再 `/retry`。已知取消、暂停、换会话及本地 superseded 不扣尝试次数。
- Coordinator 工作流回复可写 `NODE_RETRY: <严格上游节点> [原因]`。成功打回清零当前尝试次数、保留累计次数与跳过的下游。非法目标或繁忙子树将当前节点停在待确认；可等分支结束后 `/retry`，或 `/approve` 放弃打回。超过 `max_bounces` 标记目标失败并发红卡。
- 自动派发最多 1000 轮，同一 CauseID 达限明确失败并红卡告警。缺角色不失败，显示 `waiting_role`，挂载后继续。
- 工作流轮次不走 `NEXT_TARGET` 或旧 `[WORKER_RESULT]` 回调；自由聊天与 DAG 队列隔离，不因 `TASK_STATE` 暂停工作流房间。临时人类 Coordinator 轮次附 `[WORKFLOW_STATE]`。

### 长轮次巡检与显式取消

Worker 无固定墙钟超时，Coordinator 仍为 900 秒。Hub 默认每 20 分钟软阈值检查运行中的 Worker；环境变量 `A2A_WORKER_CHECK_INTERVAL` 用 Go duration（例如 `30m`），`<=0` 关闭，非法值回退默认值。实际触发随 Hub 的事件/分钟 tick，不保证精确到秒。

计时始于 `TurnStarted`（缺事件时回退创建时间）。仅 active 房间参与，取消中的轮次不巡检；同一时间桶最多一次，已有排队/运行中的巡检不叠加。优先唤醒同房间启用的 `worker-auditor`（不自检），否则 Coordinator。`[LONG_RUNNING_TURN]` 是独立 timer 轮次，不绑定 DAG；只要求检查日志/产物/进程是否仍有进展，绝不按耗时自动杀进程。

```bash
a2a ctl turn cancel --room demo --turn-id <turn> --text "确认无进展且进程卡死"
a2a ctl turn cancel --room demo --role worker-coder
```

`--turn-id` 与 `--role` 二选一；按角色优先选择运行轮次，否则最早排队轮次，拒绝关闭房间和无活跃轮次。取消命令不会把环境变量 `A2A_TURN_ID` 中的调用者当成目标。群内等价命令 `/cancel <role> [原因]` 返回灰色回执。排队轮次本地终止；运行轮次发送取消并等待 Node 终态确认。显式取消的 DAG 节点失败且不自动重启、不扣尝试次数，用 `/retry <step>` 或 `/skip <step>` 恢复；Node 已确认终止的显式取消即使输入证据为 Unknown 也可直接重试。普通 `Interrupted/Unknown` 仍要求 `/new`。`/pause` 与 `/new` 的已知中断仍回到 Pending，不当作显式取消。

## 看板与卡片

任务置顶 `📋 任务看板 · <slug>` 实时显示 DAG、排队/运行、重试次数、依赖与手动暂停；超过 10 个节点折叠已完成项，序列化超过 24 KB 自动转紧凑看板。总控保留 `🌐 A2A 全局控制台` 与实时控制台按钮。Web Console、Runner 与总控置顶展示由并行分支维护，本分支不修改其基线。

回复指令行 `CARD_TITLE:`（最多 24 字）、`TASK_STATE:`、`NODE_RETRY:`、`NEXT_TARGET:` 不出现在正文。异常红、系统回执灰、待拍板紫、完成待验收绿、进展青、总控/Coordinator 默认蓝；Worker 默认静默，仅更新置顶卡。所有卡片带去 Markdown/@ 的 60 字内会话摘要，完成终门只发一次绿卡，批准时只发灰色回执。

## 存储与验收

Schema 5 增加 `workflows`、`turns.workflow_node_id`、`outbox.meta_json`；`compat_min=5`，旧 v4 二进制明确拒绝启动。迁移前自动 `VACUUM INTO` 备份；采用前回退应恢复 `a2a.db.pre-*`，采用后使用工作流感知的 v5 `last_good`，不得强行降低兼容门槛。生产切换须另行批准，本地试验不操作生产数据库或守护进程。

```bash
gofmt -l .
go vet ./...
go test -race ./...
bash scripts/ci.sh
python3 scripts/workflow_trial.py
```

试验固定使用 `/tmp/a2a-wf-trial`，拒绝覆盖已有目录，构建当前分支二进制，启动私有 loopback Hub/Node 与假 agy/Codex，走设计门、自动重试、验收、显式重试，以及按 turn-id / role 取消模拟卡死的 Codex、验证不自动重启再手动恢复，最后停止试验进程并清理目录。全程 `offline: true`，不连接飞书。
