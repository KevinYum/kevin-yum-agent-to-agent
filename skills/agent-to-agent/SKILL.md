---
name: agent-to-agent
description: Coordinate multi-role engineering tasks and persistent Devbox concierge rooms (1 Coordinator + 0..N hot-pluggable Workers + 0..1 Auditor) across Mac and BOE-CN Devbox over Feishu (single host-wide WebSocket Hub `a2a_hub`, 0 per-room polling, Feishu voice ASR via `speech_to_text`, instant `OnIt` reaction ACK/clear, zero-debounce human-turn preemption with `user_input` ACK, protected patrols, pinned live status card, `/new` context reset) or zero-Feishu local file bus (`--mode local`). Backed by repo `~/workspace/kevin-yum-agent-to-agent` (tasks stored under its gitignored `tasks/`). Use whenever the user asks for a2a / agent-to-agent coordination, Feishu voice/text rooms, checking or syncing running A2A tasks (`list`/`inspect`/`say`), publishing reports to Feishu Drive (`publish-artifact`), dynamically attaching Workers (`attach-role`), or starting/restarting the single host Hub (`hub`).
---

# agent-to-agent（单主机 WebSocket Hub 跨机多角色协同协议）

本 Skill 源码、单测与运行态统一维护在个人仓库 `~/workspace/kevin-yum-agent-to-agent`（任务运行目录统一放仓库内被 `.gitignore` 忽略的 `tasks/` 下），支持 **Feishu（默认，单主机 1 套全局 WebSocket 监听）** 与 **`--mode local`（无飞书文件总线）** 两种正交模式。

---

## 一、核心架构与角色模型（`1 Coordinator + 0–N Worker + 0–1 Auditor`）

1. **单主机一套全局监听（Zero Polling / Zero Orphan Sprawl）**
   - 整台主机（如 `BOE-CN`）只运行 **1 个**常驻 `tmux` 会话 **`a2a_hub`**（`src/a2a/hub.py`），持有 **1 条** `lark-cli event consume im.message.receive_v1 --as bot` 长连接（配合 Bot `im:message.group_msg` 接收群内全部文字与语音条），**0 每群轮询、闲置/暂停群严格 0 消耗**，断线自动重连并做一次补漏。
   - 任意旧群只需保留目录与 `manifest.json`，随时发消息按 `chat_id` 秒级 `--resume` 唤醒；一条 `a2a.py hub restart --host BOE-CN` 即可一键恢复全机所有群。
2. **角色灵活热插拔（不再强制绑定 Worker）**
   - **`coordinator`（必选，蓝卡）**：常驻入口，默认 `antigravity(agy-cli:gemini-4-neon-high)@BOE-CN`。
     - **0 个活跃 Worker 时（如 `A2A 总控台`）**：自动 `patrol=0m` 纯事件驱动，首轮免强制读文档，可直接回答问题、查代码、动手改简单文件/脚本，并可用 `list`/`inspect`/`say` 统筹其他 A2A 任务；需要委派或并行干活时可**直接 `attach-role` 热挂载 Worker（无需用户二次确认）**，仅**新建独立飞书任务群（`summon`）**需先发 Step 0 确认单待用户批准。
     - **≥1 个活跃 Worker 时**：自动进入工程协同模式（15m 巡检、亲读真实 `diff`/报告/MR/CI、写 `decisions.md`、`D-xxx` 分派、遵循对应 `skill-playbooks/<skill>.md` 与业务 Skill 原文）。
   - **`worker` / `worker-<name>`（0–N 个，绿卡，随时热挂载/卸载）**：默认 `codex(codex-modelhub)@BOE-CN`，纯事件驱动；同机 Coordinator → Worker 与 Worker → Coordinator 交棒由 Hub 进程内直达（0 群内过程日志刷屏）。
     - `rl-case-creator` 的 S2R/S3R/S5R 长时非 GPT 审查由独立 `worker-reviewer`（`antigravity(agy-cli:gemini-4-neon-high)@BOE-CN`）承担，支持 `attach-role` 热挂载；Coordinator 只做轻调度、决策把关、MR/多维表闭环与秒回用户，详见对应 Playbook。
   - **`auditor`（0–1 个，橙卡，随时热挂载/卸载）**：默认 `claude-code(claude-proxy:opus)@mac`（严禁在 `BOE-CN` 安装或运行），独立单向旁路巡检，不与 Coordinator 来回对话。
3. **飞书语音 + 即时表情确认 + 零 debounce 抢占打断**
   - **语音输入**：群内直接发飞书语音条（无需 `@Bot`）→ Hub 经 `lark-cli` 下载 → `uv` 缓存 `imageio-ffmpeg` 解码 16kHz PCM → 飞书开放平台 `speech_to_text/v1/speech/file_recognize`（>55s 自动按 50s 分片）→ 蓝卡顶部回显转写原文并缓存至 `<task_dir>/media/`。
   - **即时表情 ACK**：收到人类文字/语音 `<300ms` 自动贴 `OnIt` 表情确认；本轮最终回复发出后自动撤销该表情（被打断合并的消息保持表情直到最终合并回复发出）。
   - **零 debounce 抢占打断**：Coordinator 正在处理人类对话时，新人类消息立即触发 `SIGINT` 并抑制半成品卡；正在处理非人类轮次（巡检 / Worker 交棒）时，普通消息排队，本轮结束即刻处理，避免误杀验收；`/new`、`/pause`、`/stop`、`/close` 始终立即抢占。基于 `agy --output-format stream-json` 递增 `step_index` 的 `user_input DONE` 精确 ACK，已入会话的前一条由 `--resume` 继承，未入会话的补发，最终唯一回复卡顶部回显确认块。
   - **全角色异常红卡告警**：`coordinator`、`worker` / `worker-*`、`auditor` 任一角色出现 CLI 非零退出、模型/JSON 错误或运行时异常时，强制向群内发送红色 `ROLE_ERROR` 卡片告警（不静默吞错，不触发角色间循环互踢，并自动撤掉 Coordinator 的 `OnIt` 表情）。
   - **Claude 拒答会话清空**：明确的 Safeguard 拒答即使 exit=0 也发红卡；旧/毒会话归档至 `previous_session_ids` / `flagged_session_ids`（各留最近 20 条），清空 `cli_session_id`，不自动重试，下次自然调用开新会话。
   - **模型健康巡检**：读取本任务 `model-health.jsonl`，一行汇报显式错误率 + fair-share/排队/重连 + 慢步峰值与 `>45s` 步数；流式等待排除工具耗时，Claude 非流式为整轮兜底。成功退出不等于没有排队，无数据写 N/A，主动中断不计模型错误；字段与汇总口径见 [决策标准](references/decision-standards.md)。
   - **置顶实时状态活卡**：每群由 Coordinator 所在 Hub 单点维护一张非协议状态卡，列出全部启用角色、模型@主机、状态与开始时刻；仅轮次/生命周期变更、热挂载与 `/status` 原位刷新，无定时推送，空闲/暂停群无周期 API 调用。底部直接聚合 `model-health.jsonl`，无样本显示待采集，不另建健康度存储。
     - 外部 Solver/Judge 可在该 JSONL 追加 `{"external":{"Solver":{"ok":true,"max_model_wait_sec":12}}}`，每条 external 值采用同样的单轮样本字段（`interrupted`、`error_queue_events`、`slow_wait_count` 等）；未启用的 A2A 角色不展示历史统计，远端角色随状态事件同步本机日志摘要。
   - **待拍板与完结提醒**：仅 `NEED_INPUT` / `DONE_PAUSED` 回复自动原生 `@owner`，不发加急；非 persistent 群 `DONE_PAUSED` / close 后群名前置 `[SOLVED]`，恢复 active 时自动移除，常驻群不改名。
4. **群内快捷命令（零大模型秒回）**
   - 直接发文字 / 🎤 语音 → `coordinator`
   - `/worker <内容>` / `/worker-<名> <内容>` → 指定 Worker；`/auditor <内容>` → Auditor；`/all <内容>` → 广播
   - `/new` → 归档当前 `cli_session_id` 开启全新干净上下文（不断进程、不毁群）
   - `/status` / `/help` → 秒回状态或命令表
   - `/pause` / `/resume` → 暂停 / 恢复巡检
   - `/stop` / `/close` → 仅限一次性工程 Task 群结项归档；`persistent: true` 常驻群自动屏蔽防误关。

---

## 二、前置门禁与安全红线

1. **业务 Skill 双加载**：工程 Task 命中 [skill-playbooks/README.md](skill-playbooks/README.md)（如 `rl-case-creator`、`mock-service-development`）时，同时加载对应 playbook 与业务 Skill 原文，原样遵守其汇报与清理要求。
2. **严禁私自建群**：新建独立 A2A 任务群必须先发极简 Step 0 确认单（中文群名、拓扑、首条目标），获用户明确确认后再 `summon --yes-user-confirmed`。
3. **卡片精简与产物交付铁律**：一屏扫清，表格 ≤ 4 列且单 cell ≤ 15–20 字。飞书模式下，所有面向用户的报告/调研产物必须先用 `publish-artifact` 发布到飞书云空间 `A2A 产物/<YYYY-MM-DD>/`，在卡片附真实可点击飞书文档/文件链接，严禁只给本机路径；`--mode local` 保持零飞书调用。
4. **已知模型防呆**：`claude-code` 仅限 `mac` 经 `claude-proxy` 且全程用软件工程 QA 话术；`codex` Worker 决策首句自动注入反过度防御提醒；同仓并行只用原生 `git worktree`（禁桌面 MCP `create_worktree`）。
5. **6 类不可逆红线停等确认**：① 未预批准合入 `main`；② 改白名单外外部/上游仓；③ `force-push`/改写历史；④ 删远端分支或共享基础镜像/他人资源；⑤ 改密钥/凭据/安全配置；⑥ 改 `protected_paths` 或向本群外发消息。

---

## 三、标准操作命令

```bash
A2A=~/.agents/skills/agent-to-agent/scripts/a2a.py

# 全局 Hub 管理（每机唯一 1 个监听）
python3 "$A2A" hub start --host BOE-CN
python3 "$A2A" hub status --host BOE-CN
python3 "$A2A" hub restart --host BOE-CN
python3 "$A2A" voice-probe --all-hosts

# Step 0 预检确认单（纯只读）
python3 "$A2A" plan <slug> --chat-name "<中文群名>" \
  --repo /data00/home/wenkangyu/workspace/<repo> \
  --coord-agent antigravity --coord-host BOE-CN --coord-model agy-cli:gemini-4-neon-high \
  --worker-agent codex --worker-host BOE-CN --worker-model codex-modelhub \
  --auditor-agent none

# Step 1 用户确认后建群并接入全局 Hub（支持 --worker-agent none --persistent 建常驻总控群）
python3 "$A2A" summon <slug> --yes-user-confirmed ...

# 动态热挂载 / 卸载 0..N 个 Worker 或 Auditor
python3 "$A2A" attach-role <task_id> --role worker-1 --agent codex --host BOE-CN --model codex-modelhub --post-feishu
python3 "$A2A" attach-role <task_id> --role worker-1 --agent none --post-feishu

# 跨任务查进度与旁路同步
python3 "$A2A" list --active --all-hosts
python3 "$A2A" inspect <task_id|slug|中文群名关键词>
python3 "$A2A" say <query> --body "现在进度如何？" --wait 90

# 发布面向用户的报告（.md 导入云文档，其他格式上传文件）
python3 "$A2A" publish-artifact /path/to/report.md --name "调研报告"
# 可指定归档日期；默认本机日期
python3 "$A2A" publish-artifact /path/to/report.pdf --date 2026-12-04

# 结项清理与归档（一次性工程 Task）
python3 "$A2A" close <task_id> --merge-to-devbox --kill-tmux
```

`publish-artifact` 使用 `lark-cli --as user`，自动查找/创建云空间根文件夹 `A2A 产物` 与日期子目录，并返回 JSON 中的 `url`。根/日期目录 token 缓存于 `tasks/.artifact-folders.json`（随全局 `--root` / `A2A_TASKS_ROOT`，仅本机运行态、不入 Git）。发布前读取 `lark-drive` / `lark-doc` 对应导入规范；同目录批量导入串行执行。若 CLI 返回导入处理中，按提示查询原 ticket，不重复上传；权限错误按 `lark-shared` 处理，不自动切身份。

---

## 四、参考文档

- **仓库工程约定与开发规范**：`~/workspace/kevin-yum-agent-to-agent/AGENTS.md` / `README.md`
- **特定 Skill 协同手册**：[skill-playbooks/README.md](skill-playbooks/README.md)
- **决策标准与通用清理细则**：[references/decision-standards.md](references/decision-standards.md)
- **角色 Prompt 模板**：[references/role-prompts.md](references/role-prompts.md)
