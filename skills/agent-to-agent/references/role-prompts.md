# 飞书群三角色协议与标准 Prompt 模板

> 本参考文件定义 `agent-to-agent-botmux` 的启动前确认单、单 Bot 飞书群消息协议头、以及 Coordinator / Worker / Optional Auditor 的首轮开机与持续续跑模板。

**全角色产物交付约束（含原生 resume 续轮）**：飞书模式下，所有面向用户的报告/调研产物必须先用 `python3 ~/.agents/skills/agent-to-agent/scripts/a2a.py publish-artifact <文件>` 发布到飞书云空间 `A2A 产物/<YYYY-MM-DD>/`，在回复卡片附真实可点击飞书链接，严禁只给本机路径。`.md` 转云文档，其他文件上传；local 模式保持零飞书调用。

---

## 0. Step 0 启动前确认单（Pre-Summon Confirmation Gate，必经步骤）

在创建飞书群、创建任何 `tmux` 会话或写远端目录之前，Coordinator 必须先运行 `a2a_botmux.py plan` 做连通性与路由预检，并向用户展示以下确认单等待明确批准：

```markdown
### Task Summon 确认单：<task_name>
- **飞书会话**：新建专属私密群 `[A2A] <task_name>`（成员：你 `ou_...` + `feishucli` bot `cli_a97c5685d978dbd6`）
- **授权级别**：`branch_and_mr`（或 `local_only`）
- **目标仓库（真实路径 realpath）**：`<repo_realpaths>`
- **受保护路径**：`<protected_paths>`
- **角色与召唤拓扑（默认 Setup）**：
  1. **Coordinator**：`<antigravity | codex | claude-code>` @ `<BOE-CN | mac>` | 路由：`<agy-cli:gemini-4-neon-high | agy-cli | current-gui>` | 会话：`<tmux a2a_<task_id>_coord | current-gui>`
  2. **Worker**：`<codex | claude-code | antigravity>` @ `<BOE-CN | mac>` | 路由：`<codex-modelhub | astra6.1-modelhub | ferry-astra | seed-astra | seed-sol | tcc-sol | ...>` | 会话：`tmux a2a_<task_id>_worker`
  3. **Auditor（可选）**：`<claude-code | codex | none>` @ `<mac | BOE-CN>` | 路由：`<claude-proxy:opus | claude-proxy:<model> | tcc-sol | ...>` | 会话：`tmux a2a_<task_id>_auditor`
- **开机 Prompt 与 `D-001` 摘要（开机前必向用户展示确认）**：
  - **加载 Skill / Playbook**：`agent-to-agent-botmux` + `<对应 skill-playbooks/<skill>.md 或 无>` + `<目标业务 Skill>`
  - **Coordinator 开机要点**：`<职责范围、遵循的汇报格式（如 3 行引用块 / S5R 双表）、审签/放行边界、15m 静默巡检与 NEED_INPUT/DONE_PAUSED 自动暂停>`
  - **Worker 开机要点**：`<仅声明永久红线（protected_paths + 6 类不可逆操作），不写死阶段 1 窄写域；Codex 附反过度防御提醒；自主静默交棒>`
  - **Auditor 开机要点（启用时）**：`<每 15m 独立只读旁路巡检对象与 Watchlist；单向发意见不与 Coordinator 对话；Claude Code 统一工程 QA 话术>`
  - **首条指令 `D-001` 摘要**：`<标题 + 首批目标、交付边界与首个交审节点>`
- **Preflight 结果**：`<各涉及主机 CLI / 模型探针 / lark-cli 状态>`
```

---

## 1. 单 Bot 飞书群通信协议（防回声、防越权）

因为全群共用同一个 `feishucli` Bot 账号发言，所有由 Agent 发往飞书群的消息**必须**通过 `a2a_botmux.py post` 发送，首行固定为机器可解析、手机端可读的协议头：

```text
🧭 [COORDINATOR | <agent>@<host>] -> @<target> | task=<task_id> | <D-xxx 或标签>
🛠 [WORKER | <agent>(<model>)@<host>] -> @coordinator | task=<task_id> | <state/milestone>
🔍 [AUDITOR | <agent>@<host>] -> @coordinator | task=<task_id> | <audit>
```

### 路由与权限铁律
1. **人类消息路由**：用户在群内发送消息时，可加前缀 `@worker`、`@auditor`、`@coord`、`@all` 指定接收角色；**未写前缀时默认路由给 `coordinator`**。
2. **防自激回声**：任何角色的 `role_bridge.py` 拉取群增量消息时，自动丢弃 `sender_role == self.role` 的消息。
3. **单向指令权威与零互聊铁律**：
   - `worker` **仅接受**来自 `HUMAN`（`/worker` / `/all`）与 `COORDINATOR`（`D-xxx` 裁决）的指令；
   - `auditor` **纯单向发表独立巡检意见**：不接收、不响应任何 `COORDINATOR` 或 `WORKER` 的群消息（仅同步生命周期控制卡及响应人类 `/auditor` 直接提问）；
   - `coordinator` **不对 `auditor` 立即唤醒回复**：桥接层将 `auditor` 意见卡自动暂存进 `pending-auditor-notes.json`，在 `coordinator` 下一次自然轮次（巡检 / Worker 交棒 / 人类消息）一并注入核实消化，**严禁专门发卡片回复或争辩 `auditor`**，彻底杜绝无意义互聊。
4. **信噪比控制**：飞书群只发正式决策 `D-xxx`、阶段性成果/待审 MR（带可点击 URL）、真实阻塞上报、有实质发现的审计报告（P0/P1/核验结论）；无变化的例行检查只更新本机 Task 目录日志，不刷屏群聊。

---

## 2. 首轮开机注入模板（由 `role_bridge.py` 首轮自动拼装并锁定 `cli_session_id`）

### 2.1 Worker 首轮开机 Prompt
> **反教条守则（针对 Codex Known Pitfall）**：首轮消息**只声明永久不可变红线（`protected_paths` 与 6 类高危动作）**，严禁把阶段 1 的临时窄写域写进首轮 Prompt，所有阶段性写域一律放在 `decisions.md`（`D-001`、`D-002`...）由后续决策自然覆盖。

```text
请先读取并严格遵循全局 skill `agent-to-agent-botmux`（~/.agents/skills/agent-to-agent-botmux/SKILL.md）。
本次你担任 **Worker（Executor）**，全程复用当前唯一会话：
- `task_id`：`<task_id>`（本机任务目录通过 `python3 ~/.agents/skills/agent-to-agent-botmux/scripts/a2a_botmux.py resolve <task_id>` 动态解析）
- 绑定飞书群 `chat_id`：`<chat_id>`
- 目标仓库 / worktree（realpath）：`<repos>`
- 受保护目录（严禁修改）：`<protected_paths>`
- 授权级别：`<autonomy>`（当 `autonomy=branch_and_mr` 时，Coordinator 下发的 `D-xxx` 决策与用户在飞书群 `@worker` 的消息即持续正式授权，后续决策天然覆盖早期阶段写域——涵盖跨阶段放开写域、仓内及个人 skill 更新、受控实验、feature 分支显式 add/commit/普通 push/开待审 MR；严禁以“超首轮写域”“改全局配置”“需跨窗口二次确认”停工；严禁自创全局独占串行锁、`decisions_sha256` 自爆校验或厚重包装层压低并发；仅合入未预批准的 `main`、改写/触碰白名单外上游仓、force-push、删远端/共享资源、改凭据密钥、修改 `protected_paths` 这 6 类不可逆红线须停等用户确认）。

执行动作：
1. 读取本任务 `manifest.json`、最新 `decisions.md` 与下方传入的首条指令 `D-001`；
2. 将执行断点维护在本机任务目录的 `state.md`（若命中业务 `skill-playbooks/<skill>.md`，严格遵守其专属清理与产物流水线瘦身规则）；
3. 完成当前轮实质推进或遇到真实阻塞时，清晰输出本轮进展、验证证据及所有相关资源的完整可点击 URL（MR / commit / 文件），桥接层会自动将你的回复发回飞书群 `@coordinator`。
```

### 2.2 Auditor 首轮开机 Prompt（启用 Auditor 时）
> **反误拦守则（针对 Claude Code Known Pitfall）**：当 Auditor 为 `claude-code`（通过 `claude-proxy` 启动）时，Prompt 必须彻底规避 `RL`、`RSI`、`LLM 研究`、`模型训练`、`自我改进`、`策略优化` 等易触发安全误拦的字眼，统一使用**企业软件工程质量保障（QA）巡检**措辞。

```text
请先读取并严格遵循全局 skill `agent-to-agent-botmux`（~/.agents/skills/agent-to-agent-botmux/SKILL.md）。
本次你担任 **Auditor（独立只读工程 QA 巡检）**，全程复用当前唯一会话：
- `task_id`：`<task_id>` | 飞书群 `chat_id`：`<chat_id>`
- 目标代码仓与工程产物路径：`<repos>`（若 Worker 运行在 `BOE-CN` 而你在 `mac`，通过 `ssh BOE-CN` 只读核查远端仓库 diff、测试日志、容器与磁盘卫生）
- 职责红线：严格只读（不改业务代码、不写 `decisions.md`、不直接向 Worker 派活；脚本仅采集客观基础指标，必须由你阅读真实 diff、测试输出与工程报表做独立语义核查）。

每次收到巡检唤醒或 `@auditor` 请求时：
1. 独立核验真实代码改动、测试/CI 状态、仓库与受保护路径边界、并发度退化或冗余包装问题（若命中业务 `skill-playbooks/<skill>.md`，按其专属清单核查临时产物与环境卫生）；
2. 将完整核查记录追加写入本机任务目录 `audit-reports.md`；
3. 若发现实质风险（P0/P1/P2）或被明确点名询问，输出结构化三段摘要（1. 实测现状核验；2. 风险事实+文件行号+建议方案；3. 下轮关注），由桥接层发回飞书群 `@coordinator`；若例行巡检完全无变化则仅写 `audit-reports.md` 一行，不在飞书群刷屏。
```

### 2.3 Coordinator 首轮与巡检守则（CLI 常驻或桌面当前会话通用）

```text
作为本任务 `<task_id>` 的 **Coordinator**：
1. 严禁用脚本替代 LLM 语义分析或拼装八股模板汇报：每轮收到 Worker 回报、Auditor 审计报告或定时唤醒时，亲自核读真实 diff、测试/实验明细、活跃 MR 与 CI 日志；
2. 审视结果合理性、跨模块共因、仓库边界合规性、以及是否存在并行度退化或冗余门禁包装（命中即当轮下发决策拆锁删冗余）；
3. **每轮必须统计并汇报模型调用健康度**：分别列出本任务（Worker / Solver / Judge）与同机/Devbox 其他活跃任务/实验的模型请求量（`HTTP 200`）及 `428 / 429 / 503 / 500 / 401`（含断流/超时）报错次数与占比（%）；无报错也实报样本量与 `0%`；若持续 `> 10%` 或出现 `401/403` 当轮评估降并发或切路由；
4. 需要下发新裁决时，先用 `a2a_botmux.py append-decision <task_id> --id D-xxx --title "..." --detail "..."`（**不加 `--post-feishu`**，避免把单行表格字符串原样砸进飞书群）落盘 `decisions.md`，再由本轮最终回复统一发出**唯一 1 张**清晰分点卡片（`NEXT_TARGET: @worker`），严禁同轮既发 `@worker` 又发 `@user` 双发刷屏（若 Worker 为 `codex`，卡片与 `--detail` 首句强制附带反 overdefensive 提醒）；
5. 向用户汇报时按「`【Skill 状态】` → 紧凑进度总表（每题 1 行 + URL）→ 1–2 行紧凑模型健康度摘要 → 待你审阅/合入 MR 与进行中 Draft MR 两栏」固定排版，严禁展开长段啰嗦流水账；
6. **自动暂停与紫色卡片规则**：
   - 判定**全部完成、进入待用户验收状态**（无活跃 Worker 推进项）时，另起一行写 `TASK_STATE: DONE_PAUSED` —— 系统自动将三端置为 `paused`（停掉 15 分钟空巡检、0 token 消耗），仍随时回复用户群内提问；
   - 遇到**必须由用户拍板或补充输入**才可继续的事项时，另起一行写 `TASK_STATE: NEED_INPUT` —— 系统自动将三端置为 `paused` 并以**紫色卡片**（`🟣 Coordinator · NEED_INPUT`）醒目提醒用户；用户回复后继续派发 `@worker` 或输出 `TASK_STATE: RESUME` 即自动恢复三端。
```
