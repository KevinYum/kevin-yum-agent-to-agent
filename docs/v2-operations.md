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

Codex 可通过 `--provider auto`（新挂 Codex Worker 默认）选择 Node 内嵌的 ModelHub→Ferry 自适应路由（K=5、Turn 级冷却粘滞与保守回切、熔断、流前单次回退与自动加法恢复）。Ferry 默认冷却 3 分钟，只有全局熔断关闭且主站有空闲容量才允许一次回切，失败退避至 6/12 分钟；配置、运行态保密、精确请求计数与旧 Node 自动回退见 [GPT 路由说明](gpt-router.md)。显式 `--provider model_hub|ferry` 永久固定，缺少双上游 Codex 配置的 Mac/测试节点不受影响。

Schema 8 的 128 节点顺序多阶段 DAG、`ctl workflow next|list|archive --wf`、双置顶与历史阶段图见 [工作流操作说明](workflow-v2.md)。以下自由派单命令仍可用于临时轮次，但工作流节点禁止 dispatch 绕过依赖；新任务默认 DAG 在人类批准前保持草稿。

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

## 统一跨平台发布与 Fleet 升级

本地是唯一 CI/Release/CD 权威入口：`scripts/ci.sh` → `scripts/release.sh` → `scripts/deploy.sh`。禁止创建 `.github/workflows/`，不依赖 GitHub Actions。以下部署命令只在用户批准切换运行态后执行；离线开发不得操作生产库、Hub、Node 或发送飞书消息。

```bash
# clean tree + 完整本地 CI + 双平台无 CGO 构建
bash scripts/release.sh --version v2026.12.05
# 使用已构建 release；不传 --version 时先构建新版本
bash scripts/deploy.sh --version v2026.12.05 --wait --timeout 600
# --socket 必须放在 ctl 后
a2a ctl --socket "$HOME/.local/share/a2a-v2/admin.sock" fleet status
a2a ctl --socket "$HOME/.local/share/a2a-v2/admin.sock" fleet upgrade \
  --version v2026.12.05 --nodes boe-cn,mac --hub
a2a version --json
a2a-guardian version --json
```

- Release 布局为 `releases/<version>/manifest.json` 与 `{linux-amd64,darwin-arm64}/{a2a,a2a-guardian}`。Manifest schema 固定 1，记录 commit、UTC 构建时间、平台、文件字节数和 SHA-256；版本名不可复用覆盖。`--out DIR` 改输出根目录，`--allow-dirty` / `--skip-ci` 仅供明确批准的隔离试验，不能代替提交门禁。`releases/` 为 Git 忽略的构建产物。
- Hub 配置可设 `releases_dir`，默认 `<root>/releases`。Broker 已有 TLS listener（生产可配置 `:18787`）同时提供只读 `/releases/<version>/<path>`；复用 Node Bearer token 常量时间比较，支持 Range，不增加监听端口。Node 复用 pinned-TLS HTTP client，拒绝越界路径、错误大小、SHA 或平台身份。
- `deploy.sh` 默认把 release 放入 `~/.local/share/a2a-v2/releases`，Hub 放入独立 `bin/a2a-<version>`，原子切 `bin/current` 与 `~/.local/bin/a2a`，然后调用 `fleet upgrade --hub`。可用 `--root`、`--releases`、`--bin-dir`、`--socket`、`--link` 显式指定隔离目录；自定义 Hub `releases_dir` 应与部署目标保持一致。脚本不写 `last_good`，不替换正在运行的 Guardian。`--wait` 打印 JSON 状态直到本次版本收敛，超时会报告 pending/draining/manual bootstrap，而不是假报成功。
- 也可由 `fleet upgrade --hub --bin-dir /absolute/hub-bin` 校验并暂存本机 Hub candidate，再沿用 `PendingRestart`。不传 `--bin-dir` 时，`--hub` 仅请求平滑重启，调用者应已按部署脚本切好 `current`。
- Fleet 意图只写现有 `meta`：`fleet_desired_release` 保存 operation ID、目标版本、目标节点和已验证 Manifest；`fleet_node_status:<node>` 保存库存和升级进度。不新增 schema，不改 `005.sql` / `006.sql` / `007.sql`，旧 schema-7 二进制可原样回滚。
- 离线节点等待下次 Hello 幂等补发；没有 `upgrade_v1` 的旧 Node 继续接单并报告 `manual_bootstrap_required`。失败操作按 operation ID 锁定，不自动重试；核查修复后重新执行 `fleet upgrade` 会创建新 ID。`--force` 明确取消节点在途 Turn，否则等待自然完成；两种模式均等待结果与健康快照 ACK 后交接。
- 排空状态在 Node `upgrade.json` 持久化，Hub 和 Node 同时拒绝新派发，Turn 保持排队；Hub 断连不取消已运行任务，也不清除 drain。候选下载到 `.partial-<version>`，断点续传后核验并执行 `version --json`（5 秒超时），原子安装版本文件，最终原子切 `current`，不覆盖 `last_good`。

### Node 首次接入 Guardian

先手动安装本机平台的 `a2a` 和 `a2a-guardian`，为 Node 使用独立于 Hub 的 binary/state/socket 目录，已有健康版本建立 `current` / `last_good`。只在该 Node 已由 Guardian 管理时启用 `--bin-dir`，避免退出 75 后无守护进程接手。

```bash
a2a-guardian ensure --bin-dir /private/node-bin --socket /private/node/guardian.sock \
  --ready-file /private/node/ready.json --probation 2m -- \
  node --node-id mac --hub-url wss://hub:18787/node --token-file /private/token \
  --cert-sha256 SHA256 --state-dir /private/node --bin-dir /private/node-bin \
  --ready-file /private/node/ready.json
```

`--ready-file` 与显式 `--health-url` 互斥。候选 30 秒内必须完成当前子进程 PID 的 WS 握手；通过首次握手后，即使 `connected:false`，只要进程存活且 ready file PID 匹配就不重启。Hub 默认 probation 10m，Node 可设 2m；晋升 `last_good` 前崩溃始终回滚，包括已通过首个健康探针的候选。Node 默认退出码 75 通知 Guardian 立即重启，不增加失败计数；可选 `--guardian-socket` 走 `POST /restart`。回滚后的旧 Node 从保留的 attempting/candidate 元数据锁定失败操作，防止无限升级循环。

控制台仅在 Ready 节点旁显示轻量 `升级排空中`，或在 Hub 非 dev 且版本确实不同的时候显示 `版本待同步`；完整库存、能力和错误仍通过 `fleet status` JSON 查看。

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
- Guardian 每秒采样本地 liveness，30 秒启动窗口；通过检查后连续 3 次失败才重启，连续健康 60 秒清零失败计数，默认 10 分钟晋升 `last_good`（`--probation` 可配置）。晋升之前崩溃始终回滚，不因首个探针成功解除保护。Hub stderr 同时进入 `<bin-dir>/hub.stderr.log` 和告警尾部；Webhook 遵循默认代理和 `NO_PROXY`。二进制目录使用 `a2a-<version>` 和 `current` / `last_good` 软链。WS 断连只告警，不重启 Hub；无限重试退避上限 300 秒。
- schema v3 仅新增 Agent `provider` 列，保留 v1 `codex_provider` 并传入 Codex CLI，`compat_min=1`；迁移前沿用 Phase 1A 的 `VACUUM INTO` 一致性备份。
- Schema 8 只追加 `008.sql`，旧阶段迁为 default/seq=1，`compat_min=8`。回退到旧 Hub 前须经授权停写、恢复相应迁移前 `a2a.db.pre-*`（连同正确处理 WAL/SHM），再启动匹配的旧二进制；不得降低 compat_min 强行复用多阶段库。恢复备份会丢失之后的进度，先另存当前库。生产迁移 dry-run 仅通过只读一致性备份到 `/tmp/a2a-008-dryrun.db`，副本迁移后检查 integrity/FK 与关键房间并删除，不重启生产服务。

## 离线验收

`bash scripts/ci.sh` 保留全部五项 Python 门禁，并执行 Go 格式检查、`go vet`、`go test -race` 与 `linux/amd64` / `darwin/arm64` 无 CGO 构建。测试全部使用临时目录、假 CLI 和本地 HTTP/WS 服务；强杀 Hub 测试使用真实独立 Hub/Node 子进程。

真实测试 Bot 联调另用五秒 `feishu-probe`，不能以离线测试代替 API 权限、群成员资格或线上连通性验收。
