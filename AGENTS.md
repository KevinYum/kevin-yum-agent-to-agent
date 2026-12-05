# AGENTS.md

`kevin-yum-agent-to-agent` 是个人维护的跨机（Mac / BOE-CN Devbox）多角色 Agent-to-Agent 协同引擎与 `agent-to-agent` 全局 Skill 源仓库。

## 仓库与 Git 约定

- **个人仓库改动必直推 `main`（不留本地未推变更）**：本仓为个人仓库（`origin: github.com/KevinYum/kevin-yum-agent-to-agent`），**凡本仓任何代码、Skill 或文档改动，跑通本地 CI 后必须立即 `git commit` 并 `git push origin main`**，无需开 PR/MR 或等他人审批；改完即推并完成运行态切新，严禁改完只留本地或新旧双轨混跑。
- **严禁提交密钥与运行态数据**：
  - 严禁提交任何 API Key、Token、SSH 私钥、飞书凭据或个人敏感日志；
  - `tasks/` 目录已加入 `.gitignore`，统一存放本机 A2A 任务与常驻群运行态（`manifest.json`、`decisions.md`、`state.md`、`media/` 语音缓存、聊天归档），严禁强行 `git add -f`。
- **代码风格与语言**：Python 3.11+（零三方运行依赖，核心全用标准库 + 外部 `lark-cli` 与按需 `uv`/`imageio-ffmpeg`）；代码注释、日志、commit message 用英文；`README.md`、`AGENTS.md` 与 `skills/` 文档用中文。

## 目录结构与单一真相源

| 路径 | 职责 |
| --- | --- |
| `src/a2a/botmux.py` | 主 CLI（`plan`/`summon`/`hub`/`attach-role`/`inspect`/`say`/`voice-probe`/`transcribe-audio`/`close`）、`manifest.json` 校验、`0–N` 角色路由、飞书 Card 2.0 与 Reaction 封装 |
| `src/a2a/hub.py` | **单主机全局 WebSocket Hub 守护进程**（整机仅 1 个 `tmux a2a_hub` + 1 条 `lark-cli event consume im.message.receive_v1 --as bot` 长连接，0 每群轮询、闲置/暂停群 0 消耗） |
| `src/a2a/bridge.py` | 角色执行器（`agy --output-format stream-json` 实时 `user_input` ACK 与 `SIGINT` 抢占打断、`codex`、`claude-proxy`）、单卡 Confirm 回显、`/new`、常驻群 `/stop` 护栏 |
| `src/a2a/voice.py` | 飞书语音下载（`im +messages-resources-download`）、`imageio-ffmpeg` Opus→16kHz PCM 转码、飞书 `speech_to_text/v1/speech/file_recognize` 分片转写与原子缓存 |
| `src/a2a/artifacts.py` | `publish-artifact` 产物发布：以 user 身份定位/创建 `A2A 产物/YYYY-MM-DD/`，Markdown 导入云文档、其他文件上传，目录 token 缓存至 `tasks/.artifact-folders.json`（不入 Git） |
| `src/a2a/sync_skills.py` | 便携 Skill 跨机同步工具 |
| `skills/agent-to-agent/` | 全局 `agent-to-agent` Skill 本体（`SKILL.md`、`references/`、`skill-playbooks/` 与指向 `src/a2a/` 的薄壳 `scripts/`，**禁止在此复制业务源码**） |
| `tests/test_a2a.py` | 全量离线单元测试 |
| `tasks/` | Git 忽略的统一运行态目录（默认 `tasks_root`，可通过 `A2A_TASKS_ROOT` 覆盖） |

## 架构硬不变量

1. **单主机单一监听（Single WebSocket Hub）**：飞书模式下每台主机只运行 **1 个** `a2a_hub` 进程（`tmux a2a_hub`），禁止为每个群单独常驻轮询进程，彻底杜绝孤儿监听进程与飞书 QPS 频控。
2. **角色灵活热插拔（`1 Coordinator + 0–N Worker + 0–1 Auditor`）**：
   - `coordinator` 必选；`worker` / `worker-<name>`（0–N 个）与 `auditor`（0–1 个）均可随时通过 `attach-role` 热挂载或卸载，**本群热挂载 Worker 无需用户二次确认**；
   - 当前无活跃 Worker 时自动 `patrol=0m`（纯事件驱动），Coordinator 可直接查代码、回答问题、改简单文件；**仅新建独立飞书任务群（`summon`）**需先发 Step 0 确认单待用户批准。
3. **语音与交互体验不变量**：
   - 人类在飞书群发文字或语音时，Hub `<300ms` 贴 `OnIt` 表情确认，本轮回复完成（或转写失败回卡）后自动撤销该表情；
   - 语音消息仅由 Coordinator 下载转写与缓存，绝不触发 `/stop`/`/close` 等不可逆控制命令；
   - Coordinator 处理人类对话时，新人类消息**零 debounce** 直接 `SIGINT` 抢占；巡检/Worker 交棒等非人类轮次不被普通消息强杀，排队后立即处理，`/new`、`/pause`、`/stop`、`/close` 仍立即抢占。严格依据 `agy` `stream-json` 的递增 `step_index` `user_input DONE` ACK 决定是否补发前一条，并在最终唯一回复卡顶部回显确认块；
   - **全角色异常红卡告警（`ROLE_ERROR`）**：`coordinator`、`worker` / `worker-*`、`auditor` 任一角色出现 CLI 非零退出、JSON 错误或未捕获异常时，一律立刻向飞书群发送**红色告警卡**（`tag=ROLE_ERROR`, `to_role=user`，防角色间死循环互踢；同时清理 Coordinator 的 `OnIt` 表情并为 Worker 写 `worker-signal.json` 通知 Coordinator），绝不静默吞错。
   - **Claude 拒答识别**：服务返回明确的 Safeguard 拒答时，即使 CLI 退出码为 `0` 且 `is_error=false`，也发红卡 `ROLE_ERROR` 并清空失效 `cli_session_id`，不得作为正常回复或有效审计结论；旧/毒会话归档至 `previous_session_ids` 与 `flagged_session_ids`（各留最近 20 条），不自动重试，下次自然调用开新会话。
   - **模型健康统计**：每次模型轮次结束向任务目录 `model-health.jsonl` 追加一条；仅从流式错误/状态/重连事件及 stderr 提取 fair-share、排队、重连、HTTP 错误码与超时，禁止扫描正常工具输出或代码正文。流式 Codex/agy 记录排除工具耗时的纯模型单步等待峰值与 `>45s` 步数，Claude 非流式以整轮耗时兜底。巡检须同时报显式错误 + fair-share/排队/重连 + 慢步峰值，无数据写 N/A，不把主动中断或单纯慢步算作模型错误。
4. **常驻群保护与安全边界**：
   - `persistent: true` 常驻群（如 `A2A 总控台`）屏蔽群内 `/stop`/`/close`，仅允许 `/new` 归档旧会话开新上下文；
   - `claude-code` 严禁在 `BOE-CN` 安装或运行，只能在 `mac` 经 `~/.local/bin/claude-proxy` 启动。
5. **面向用户的产物交付**：飞书模式下，所有角色的报告/调研产物必须先通过 `a2a.py publish-artifact <文件>` 发布到飞书云空间 `A2A 产物/<YYYY-MM-DD>/`，再在回复卡片附真实可点击飞书链接；`.md` 转云文档，其他格式上传文件，严禁只给本机路径。`--mode local` 保持零飞书调用。

## 本地 CI、强制推送与已有 Task 切新流程

> 本仓库托管在个人 GitHub 且**无 GitHub Actions CI 额度**，禁止添加 `.github/workflows/`；所有验证统一走本仓 **`bash scripts/ci.sh`**（涵盖语法编译、Skill 薄壳与配置完整性、密钥/运行态卫生扫描、全量离线单测、CLI 冒烟）。

### Go v2 统一 Release / CD

- 唯一权威链路为 `bash scripts/ci.sh` → `bash scripts/release.sh --version <ver>` → `bash scripts/deploy.sh --version <ver> --wait`。Release 同时生成 `linux-amd64` / `darwin-arm64` 的 `a2a` 与 `a2a-guardian`、完整构建身份和校验 Manifest；不得添加 GitHub Actions 或第二套线上 CI/CD。
- 运维通过 `a2a ctl fleet status` / `a2a ctl fleet upgrade --version <ver> [--nodes all|boe-cn,mac] [--hub] [--force]`。默认排空在途 Turn，Hub 断连不杀任务；`--force` 是明确取消在途任务的操作。Node 只有配置 `--bin-dir` 才声明 `upgrade_v1`，旧节点继续运行并报告手动 bootstrap。
- Fleet 状态只存现有 `meta` 中的 `fleet_desired_release` 与 `fleet_node_status:<node>`；本功能不得抬升 SQLite schema 或改写 `005.sql`、`006.sql`、`007.sql`。`current` 原子切换，`last_good` 只能由 Guardian probation 晋升，完整 probation 前崩溃必须回滚。Node `upgrade.json` 保留失败 operation ID，避免回滚重试环。
- 运行态切新仍须用户授权；当任务明确限定 feature worktree、禁止 push/生产操作时，以该任务限制为准，只做隔离 CI、Release smoke 和本地分支提交，不调用部署、生产 DB、Hub/Node 或飞书。详细步骤见 `docs/v2-operations.md`。

每次改动本仓后**必须完整走完以下闭环**（改完必推、退旧重启、已有活跃 Task 全切新）：
```bash
# 1. 本地 CI 全门禁（必须全绿才允许 commit & push）
bash scripts/ci.sh

# 2. 个人仓立即提交并推送 main（绝不留本地未推提交）
git add <files> && git commit -m "<concise English summary>" && git push origin main

# 3. 另一端同步拉取最新 main（如在 Mac 改动则同步 BOE-CN，反之亦然）
ssh BOE-CN 'cd ~/workspace/kevin-yum-agent-to-agent && git pull --ff-only'

# 4. 涉及 src/a2a 或 Hub/Bridge 逻辑变更时，由总控群（concierge）统一盘点全部活跃任务后平滑重启 Hub
#    （子任务群严禁自行重启；调用 `a2a ctl hub restart --text "<摘要>"` 将自动转交总控群统筹执行）
a2a ctl hub restart --text "<change summary and commit SHA>"
```

### 已有活跃 Task 统一切换到新 A2A（防双轨漏管 / WS 抢消息）

凡升级或切换本仓，**必须排查并迁移所有既有活跃旧 Task**，绝不允许旧 `agent-to-agent-botmux` 的每群常驻轮询会话与全局 `a2a_hub` 并存（同一 Bot App 同时连两条 WebSocket 会导致飞书随机分流丢消息）：

1. **全量扫描旧源**：检查 `~/workspace/_coordination/tasks/*/manifest.json` 中 `status != "closed"` 的任务，以及 `tmux ls` 中残留的 `a2a_t_*` 每群会话；
2. **停旧退会话**：先停掉旧任务对应的 `a2a_<task_id>_{coord,worker}` `tmux` 会话（确保其子进程中的重复 `lark-cli event consume` 退出），同时记录各角色既有 `cli_session_id`；
3. **迁目录保 worktree 不断链**：将活跃任务目录实移至 `<repo>/tasks/<slug>/`，在原 `~/workspace/_coordination/tasks/<slug>` 留兼容软链（旧脚本自动忽略软链，已恢复会话内历史路径仍可访问）；若含 `worktrees/<repo>`，对主仓执行 `git -C <repo> worktree repair <repo>/tasks/<slug>/worktrees/<repo>`；
4. **切 `bus_driver: "hub"` 接入全局 Hub**：更新 `manifest.json` 写入 `"bus_driver": "hub"`、回填各角色 `cli_session_id` 与 `tmux_session: "a2a_hub"`；等待 `a2a_hub` 30s 自动发现（或执行 `hub restart`）后，用 `a2a.py list --active --all-hosts` 与 `a2a.py hub status --host BOE-CN` 核验全部活跃任务均已入库且无孤儿旧会话，再续跑被中断的在途轮次。
