# kevin-yum-agent-to-agent

单主机 WebSocket Hub + 跨机（Mac / BOE-CN Devbox）多角色 Agent-to-Agent 协同引擎与全局 `agent-to-agent` Skill。

核心特点：
- **单主机一套监听（Single WebSocket Hub）**：全机仅 1 个常驻 `tmux a2a_hub` 进程 + 1 条 `lark-cli event consume im.message.receive_v1 --as bot` 长连接，**0 每群轮询、0 孤儿进程、闲置/暂停群严格 0 消耗**，断线自动重连并补漏。
- **灵活拓扑（`1 Coordinator + 0–N Worker + 0–1 Auditor`）**：支持纯 Coordinator 常驻群（如 `A2A 总控台`，`patrol=0m`，可直接查代码/答问题/改简单文件），也支持随时用 `attach-role` 热挂载/卸载多个并行 Worker（`worker` / `worker-1` / `worker-fe`）与 Auditor。
- **原生飞书群语音输入（方案 3 · 飞书 `speech_to_text`）**：在群里直接按住发语音条，自动经 `lark-cli` 下载 → `uv` 缓存的 `imageio-ffmpeg` 解码 16kHz PCM → 飞书开放平台 ASR（>55s 自动按 50s 分片）→ 蓝卡顶部回显转写原文并缓存归档。
- **即时表情确认 + 人类对话零 debounce 抢占**：收到消息 `<300ms` 自动贴 `OnIt` 表情确认、回复完成后自动撤销；连发消息直接 `SIGINT` 打断 Coordinator 的人类对话轮次，基于 `agy` `stream-json` 的 `user_input DONE` 精确 ACK 合并 Confirm 回显。巡检/Worker 交棒轮次不被普通消息误杀，排队后立即处理；`/new /pause /stop /close` 仍立即抢占。
- **置顶实时状态与收口提醒**：每群一张原位刷新的状态活卡，列清启用角色、模型@主机、运行态与 `始于 HH:MM`；仅状态变更和 `/status` 刷新，无定时推送。底部直接聚合 `model-health.jsonl` 的错误率、fair-share/排队/重连与慢步峰值。`NEED_INPUT` / `DONE_PAUSED` 自动 `@owner`；一次性群全部交付与合入完成才标 `[SOLVED]`，待拍板合入/推送时用 `NEED_INPUT`，恢复时移除前缀。
- **双模式通信 + 统一运行目录**：支持 `feishu`（默认）与 `local`（零飞书文件总线）双模式；所有任务与常驻群运行态统一存放在本仓被 `.gitignore` 忽略的 `tasks/` 目录下。

---

## 架构总览

```text
Feishu Groups (1..N rooms, text & voice)
        │
        │  1x App-wide WebSocket Push (im.message.receive_v1 --as bot, 0 polling)
        ▼
┌──────────────────────────────────────────────────────────┐
│  BOE-CN: tmux `a2a_hub` (single process: src/a2a/hub.py) │
│  ├─ Instant `OnIt` Reaction ACK -> auto-clear on reply   │
│  ├─ Voice Pipeline: download -> ffmpeg PCM -> Feishu ASR │
│  ├─ Fast Commands: /help /status /new /pause /resume     │
│  ├─ Per-Room Lazy Slots (0 idle threads for quiet rooms) │
│  │   ├─ Coordinator (agy stream-json + SIGINT/ACK)       │
│  │   └─ 0..N Workers (codex / agy, in-process handoff)   │
│  └─ Persistent State: <repo>/tasks/<slug>/manifest.json  │
└──────────────────────────────────────────────────────────┘
```

---

## 安装与双机部署

### 1. Mac 与 `BOE-CN` 软链全局 Skill `agent-to-agent`
```bash
REPO="$HOME/workspace/kevin-yum-agent-to-agent"
mkdir -p ~/.agents/skills ~/.codex/skills ~/.claude/skills
ln -sfn "$REPO/skills/agent-to-agent" ~/.agents/skills/agent-to-agent
ln -sfn "../../.agents/skills/agent-to-agent" ~/.codex/skills/agent-to-agent
ln -sfn "../../.agents/skills/agent-to-agent" ~/.claude/skills/agent-to-agent
```

### 2. 前置权限（飞书开放平台 Bot 应用）
- `im:message.group_msg`（接收群内全部消息，含不 `@Bot` 的文字与语音条）
- `im:resource`（下载语音附件）
- `speech_to_text:speech`（调用飞书语音识别）
- `im:message:update`、`im:message.pins:write_only`（状态卡原位刷新与置顶）
- `im:chat:update`（一次性任务完成/恢复时同步群名）
- 事件订阅：长连接模式 + `im.message.receive_v1`

### 3. 启动 / 查看 / 重启单机全局 Hub
```bash
A2A=~/.agents/skills/agent-to-agent/scripts/a2a.py

python3 "$A2A" hub start --host BOE-CN
python3 "$A2A" hub status --host BOE-CN
python3 "$A2A" hub restart --host BOE-CN
python3 "$A2A" voice-probe --all-hosts
```

---

## 常用命令速查

```bash
A2A=~/.agents/skills/agent-to-agent/scripts/a2a.py

# 1. Step 0 预检并生成确认单（纯只读）
python3 "$A2A" plan my-task \
  --chat-name "我的任务" \
  --repo /data00/home/wenkangyu/workspace/procurement-rl \
  --coord-agent antigravity --coord-host BOE-CN --coord-model agy-cli:gemini-4-neon-high \
  --worker-agent codex --worker-host BOE-CN --worker-model codex-modelhub \
  --auditor-agent none

# 2. 用户确认后建群并接入全局 Hub
python3 "$A2A" summon my-task --yes-user-confirmed ...

# 3. 长期常驻总控群（0 Worker、persistent 防误关、patrol=0m）
python3 "$A2A" summon a2a-concierge --yes-user-confirmed \
  --chat-name "A2A 总控台" --kind concierge --persistent \
  --worker-agent none --auditor-agent none \
  --repo /data00/home/wenkangyu/workspace

# 4. 在任意已有群里动态热挂载 / 卸载 0..N 个 Worker 或 Auditor
python3 "$A2A" attach-role <task_id> --role worker-1 --agent codex --host BOE-CN --model codex-modelhub --post-feishu
python3 "$A2A" attach-role <task_id> --role worker-1 --agent none --post-feishu

# 5. 跨任务查看与旁路同步
python3 "$A2A" list --active --all-hosts
python3 "$A2A" inspect <task_id|slug|中文群名关键词>
python3 "$A2A" say <query> --body "现在进度如何？" --wait 90

# 6. 单测与语音测试
python3 -m unittest discover -s tests -p "test_*.py" -v
python3 "$A2A" transcribe-audio /path/to/sample.opus

# 7. 发布产物到飞书 A2A 产物/YYYY-MM-DD/
python3 "$A2A" publish-artifact /path/to/report.md --name "调研报告"
python3 "$A2A" publish-artifact /path/to/report.pdf --date 2026-12-04
```

飞书模式下，所有面向用户的报告/调研产物必须先发布，再在卡片附真实飞书链接，严禁只给本机路径。`publish-artifact` 使用 user 身份；`.md` 导入云文档，其他格式上传文件；默认本机日期，根/日期目录 token 缓存在 `tasks/.artifact-folders.json`（全局 `--root` / `A2A_TASKS_ROOT` 可覆盖，不入 Git）。同目录批量导入串行执行；若导入仍在处理中，按报错提示查询原 ticket，不重复上传。`--mode local` 不强制发布，保持零飞书调用。

同机交棒不依赖 Bot 自发卡片的 WebSocket 回声：人类或 `say` 触发 Worker 后，即使已回复绿卡，只要回复目标是 Coordinator，仍由 Hub 直接唤醒；同轮 `attach-role` 后先刷新 manifest 再派活。

### 飞书群内快捷命令
- 直接发文字 / 🎤 语音：发给 Coordinator（连发打断人类对话轮，巡检/交棒轮排队；`<300ms` 贴 `OnIt` 表情、完成自动取消）
- `/worker` / `/worker-<名>`：直接向指定 Worker 发指令
- `/auditor <内容>`：直接向 Auditor 提问
- `/new`：零延迟归档当前 `cli_session_id` 并开启全新上下文（群与 Hub 不断）
- `/status` / `/help`：零大模型秒回当前状态或速查表
- `/pause` / `/resume`：暂停 / 恢复自动巡检
- `/stop` / `/close`：仅限一次性工程 Task 群结项归档（`persistent` 常驻群已禁用防误关）
