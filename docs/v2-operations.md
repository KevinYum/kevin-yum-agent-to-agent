# Phase 1B：隔离控制面与离线故障验收

实现依据为 `architecture-v2.md` v0.3 及双评审返修清单。Python v1 不切流、不重启；Go 飞书客户端使用配置中的 App ID，联调仍使用独立测试 App。迁移仅拒绝两个非空 App ID 不一致的情况。配置、SQLite、Node journal、产物缓存与 Webhook 文件均不入 Git。

## 三个独立进程

- `a2a hub --config /absolute/private-config.json`：唯一 SQLite 打开者、唯一 Bot WS、串行 Reconciler、Node Broker、Admin Unix Socket、本地健康检查、异步 Outbox/语音/卡片。
- `a2a node --hub-url wss://host:8787/node --node-id mac --token-file /private/token --cert-sha256 SHA256 --state-dir /private/node`：独立执行节点，Hub 重启不结束 Worker；loopback 可用 `ws://127.0.0.1:8787/node`。同时支持 `--token`，但优先用文件或 `A2A_NODE_TOKEN` 避免命令行暴露凭据。
- `a2a-guardian ensure --bin-dir /absolute/bin --socket /private/tasks/guardian.sock --health-url http://127.0.0.1:8788/healthz --webhook-file /private/webhook -- hub --config /absolute/private-config.json`：`Flock` 幂等保活；`ensure` 启动后台 `run`，输出写入 socket 同目录 `.log`。仅标准库，不打开 SQLite、不收飞书消息。

Hub 配置文件要求仅本人可读（`0600`），示意如下；密钥占位符须替换为测试凭据：

```json
{
  "root": "/private/tasks",
  "admin_socket": "/private/tasks/admin.sock",
  "guardian_socket": "/private/tasks/guardian.sock",
  "listen": "127.0.0.1:8787",
  "health_listen": "127.0.0.1:8788",
  "app_id": "cli_ab9863c054b85cc9",
  "app_secret": "<test-secret>",
  "owner_open_id": "<owner-open-id>",
  "nodes": [
    {"name": "boe-cn", "token": "<distinct-token-1>"},
    {"name": "mac", "token": "<distinct-token-2>"}
  ]
}
```

非 loopback Broker 必须配置 `cert_file` / `key_file`；健康端口仅 loopback。`offline: true` 仅供本地开发：不建立任何飞书连接，健康检查仍可区分 `liveness=ok` 与 `ws_connected=false`。

## CLI

Schema 6 任务 DAG、`--template`、`ctl workflow`、七类语义卡片与隔离试验见 [RFC-002 操作说明](workflow-v2.md)。以下自由派单命令仍可用于临时轮次；新任务的默认 DAG 在人类批准前保持草稿。

全局 `--socket` 放在 `ctl` 后、具体命令前；其余参数放在命令后：

```bash
a2a ctl --socket /private/tasks/admin.sock hub status
a2a ctl --socket /private/tasks/admin.sock hub restart
a2a ctl room list
a2a ctl room create --room demo --slug demo --chat-id oc_test --node boe-cn --runner agy --workdir /work
a2a ctl room pause --room demo
a2a ctl room resume --room demo
a2a ctl room close --room demo
a2a ctl role attach --room demo --role worker-dev --node mac --runner codex --workdir /work
a2a ctl role detach --room demo --role worker-dev
a2a ctl role move --room demo --role worker-dev --node boe-cn --workdir /work
a2a ctl say --room demo --role coordinator --message-id stable-request-id --text '/help'
a2a ctl timer set --room demo --role coordinator --at 2026-12-05T12:00:00Z --count 1 --text 'check delivery'
a2a ctl artifact publish --path ./report.md
a2a ctl artifact publish --local --state-dir /private/mac-node --path ./report.md
a2a ctl migrate-v1 --path /private/test-v1-tasks
a2a ctl feishu-probe --app-id cli_ab9863c054b85cc9 --secret-file /private/test-app-secret --root /private/tasks
```

`room create --chat-id` 注册已有测试群；省略 `--chat-id` 则由测试 Bot 创建仅包含 owner 的私有群，使用 room ID 派生的 UUID 去重。`migrate-v1` 只读给定目录并幂等导入；不会停旧进程或移动原目录。`auditor` 转为 `worker-reviewer` + `auditor` playbook。跨节点 `role move` 不迁移旧 session，须先 `/new`；在途 Turn 必须先结算。

建房和迁移的消息游标默认设为当前毫秒时间，保留显式 `last_seen_create_time`，不重放全群历史。`feishu-probe` 不 ACK 收到的消息；指定 `--root` 时必须取得 `.hub.lock`，不能抢占活跃 Hub。

`hub restart` 只写 `pending_restart`，再由 Guardian 执行。Node 给 CLI 子进程注入 `A2A_TURN_ID`，因此由 Turn 发起的重启默认等待其终态。没有 Guardian 时保留待重启意图并重试，不自行退出。

## 交付与恢复

- `.artifact-folders.json` 保持 v1 格式；Markdown 用 `lark-cli drive +import --as user --type docx`，其他格式用 `+upload`。
- pending ticket 写入独立 `.artifact-<hash>.json`，重试只查 `+task_result`；Worker 结果不受发布失败影响。上传结果未知且无 ticket 时明确报未知，避免重复上传；应先查证远端结果。
- 卡片更新与消息、Reaction 独立执行。卡片轮换步骤及发信 UUID 持久化，失败重试不回滚 Turn。控制命令与语音分开，语音转写始终保留 `source=voice`。
- `agy` 人类轮次零 debounce 抢占；Codex/Claude 没有精确输入 ACK，新消息排队到当前轮次结束，不自动抢占。`StartTurn` 明确未送达时退回排队；Hello 对账缺失的 Running Turn 按同一 `turn_id` 重发。
- 飞书 WS 终态错误后重新创建客户端、指数退避重连；快照读错误只告警。Outbox、Reaction、快照采用事件唤醒和 2–5 秒兜底，节点卡片展示状态变化时间而非 lease 刷新时间。
- 控制台卡片 v2 使用 5s / 15s 事件防抖、2m 统计合刷与业务指纹去重。模型默认 10m、可切 24h；需在开放平台回调配置启用 `card.action.trigger` 长连接回调，Owner 才能点刷新/切桶。手动刷新有工作中 UI 态并强制 PATCH 统一最近刷新时间，详见 [控制台操作说明](console.md)。飞书群名缓存启动时与每 5m 校验，可订阅 `im.chat.updated_v1` 即时同步外部改名；权限不足时保留旧值/回退 slug。
- 房间展示排序固定为 error > need_input > active > done/paused（无 P 前缀），同级按最近活动倒序；角色按 Error > Running > Idle 后按最近活动排序。角色当前 Running 优先于历史失败，重试显示 `Running（上轮失败重试中）`，房间标题同时统计 error/running。NEED_INPUT 不是普通暂停；DONE_PAUSED 是待验收完成，人工 `/pause` 会清除旧等待 meta。
- Hub 根 JSON 的 `display_limit` 默认 8，所有 error/need_input/active 超额仍全显，只有 done/paused 使用剩余配额；卡片尾部报告省略数，Web/API 永不截断。API `last_activity_at` 为毫秒（不同于 Events 的秒），仅活动重排等待 2m 批次，状态变化即时请求刷新。
- Schema 7 请求级探针需 Node 声明 `health_req_v1`；旧 Node 保持连接但显示 `待升级 node 探针`，旧 turn 数据只在 24h 独立标注，不混入实时分母。Hub 按累积计数 MAX 幂等合并，`compat_min=7`，不可回退到 Schema 6 写入器。仅在用户批准部署时迁移生产库及切换 Hub/Node，隔离验收须以只读连接一致性备份生产库，在 `/tmp/test-mig-v7.db` 副本迁移、检查完整性后删除；禁止启动第二个生产 Hub 或修改生产置顶卡。
- Guardian 每秒采样本地 liveness，30 秒启动窗口；通过检查后连续 3 次失败才重启，连续健康 60 秒清零失败计数，10 分钟晋升 `last_good`。Hub stderr 同时进入 `<bin-dir>/hub.stderr.log` 和告警尾部；Webhook 遵循默认代理和 `NO_PROXY`。二进制目录使用 `a2a-<sha>` 和 `current` / `last_good` 软链。WS 断连只告警，不重启 Hub；无限重试退避上限 300 秒。
- schema v3 仅新增 Agent `provider` 列，保留 v1 `codex_provider` 并传入 Codex CLI，`compat_min=1`；迁移前沿用 Phase 1A 的 `VACUUM INTO` 一致性备份。

## 离线验收

`bash scripts/ci.sh` 保留全部五项 Python 门禁，并执行 Go 格式检查、`go vet`、`go test -race` 与 `linux/amd64` / `darwin/arm64` 无 CGO 构建。测试全部使用临时目录、假 CLI 和本地 HTTP/WS 服务；强杀 Hub 测试使用真实独立 Hub/Node 子进程。

真实测试 Bot 联调另用五秒 `feishu-probe`，不能以离线测试代替 API 权限、群成员资格或线上连通性验收。
