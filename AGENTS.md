# AGENTS.md

`kevin-yum-agent-to-agent` 是个人维护的跨机（Mac / BOE-CN Devbox）多角色 Agent-to-Agent 协同引擎与 `agent-to-agent` 全局 Skill 源仓库。

## 仓库与 Git 约定

- **个人仓库直推 `main`**：本仓为个人仓库（`origin: github.com/KevinYum/kevin-yum-agent-to-agent`），**所有改动验证通过后直接 `git commit` 并 `git push origin main`**，无需开 PR/MR 或等他人审批。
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
| `src/a2a/sync_skills.py` | 便携 Skill 跨机同步工具 |
| `skills/agent-to-agent/` | 全局 `agent-to-agent` Skill 本体（`SKILL.md`、`references/`、`skill-playbooks/` 与指向 `src/a2a/` 的薄壳 `scripts/`，**禁止在此复制业务源码**） |
| `tests/test_a2a.py` | 全量离线单元测试 |
| `tasks/` | Git 忽略的统一运行态目录（默认 `tasks_root`，可通过 `A2A_TASKS_ROOT` 覆盖） |

## 架构硬不变量

1. **单主机单一监听（Single WebSocket Hub）**：飞书模式下每台主机只运行 **1 个** `a2a_hub` 进程（`tmux a2a_hub`），禁止为每个群单独常驻轮询进程，彻底杜绝孤儿监听进程与飞书 QPS 频控。
2. **角色灵活热插拔（`1 Coordinator + 0–N Worker + 0–1 Auditor`）**：
   - `coordinator` 必选；`worker` / `worker-<name>`（0–N 个）与 `auditor`（0–1 个）均可随时通过 `attach-role` 热挂载或卸载；
   - 当前无活跃 Worker 时自动 `patrol=0m`（纯事件驱动），Coordinator 可直接查代码、回答问题、改简单文件；只有用户明确要求新开独立 A2A 任务群或本群挂 Worker 时，才按 Step 0 确认单流程执行。
3. **语音与交互体验不变量**：
   - 人类在飞书群发文字或语音时，Hub `<300ms` 贴 `OnIt` 表情确认，本轮回复完成（或转写失败回卡）后自动撤销该表情；
   - 语音消息仅由 Coordinator 下载转写与缓存，绝不触发 `/stop`/`/close` 等不可逆控制命令；
   - Coordinator 收到新人类消息时**零 debounce** 直接 `SIGINT` 打断当前轮次，严格依据 `agy` `stream-json` 的递增 `step_index` `user_input DONE` ACK 决定是否补发前一条，并在最终唯一回复卡顶部回显确认块。
4. **常驻群保护与安全边界**：
   - `persistent: true` 常驻群（如 `A2A 总控台`）屏蔽群内 `/stop`/`/close`，仅允许 `/new` 归档旧会话开新上下文；
   - `claude-code` 严禁在 `BOE-CN` 安装或运行，只能在 `mac` 经 `~/.local/bin/claude-proxy` 启动。

## 本地 CI 与双机同步流程

> 本仓库托管在个人 GitHub 且**无 GitHub Actions CI 额度**，禁止添加 `.github/workflows/`；所有验证统一走本仓 **`bash scripts/ci.sh`**（涵盖语法编译、Skill 薄壳与配置完整性、密钥/运行态卫生扫描、全量离线单测、CLI 冒烟）。

每次改动提交前**必须**执行：
```bash
# 1. 本地 CI 全门禁（必须全绿才允许 commit & push）
bash scripts/ci.sh

# 2. 个人仓直接提交并推送 main
git add <files> && git commit -m "<concise English summary>" && git push origin main

# 3. 同步到 BOE-CN Devbox（如有 Hub 代码变动，一条命令热重启全局 Hub）
ssh BOE-CN 'cd ~/workspace/kevin-yum-agent-to-agent && git pull --ff-only'
python3 skills/agent-to-agent/scripts/a2a.py hub restart --host BOE-CN
```
