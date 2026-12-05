# 决策标准、双机清理铁律与协同实操守则

（完整继承并按 `Mac + BOE-CN` 飞书群架构改写自 `agent-to-agent` 实战规范。）

---

## 一、每轮 Coordinator 巡检与验收铁律

**核心铁律：严禁用脚本做自动化巡检、风险定性或自动拼装汇报——脚本仅用于采集客观基础指标与原始事实，每轮分析与汇报必须由 LLM 对照业务 Skill 与真实产物独立完成。**

**对外人话翻译闸门**：收到 Codex/Worker 评审或汇报后，先亲查事实，再用大白话向用户讲清现象、影响、体验变化和选项利弊。严禁把内部命令、字段名、状态机黑话或无关工程细节原样甩给用户。所有 Codex 角色同时执行反过度防御与强制说人话两条硬要求；明确指令之外不加防御机制、锁、校验包装或冗余仪式层，被指出立即拆除。Python v1 正式 `D-xxx` 决策前缀也包含双闸门。

**Go v2 工作流生命周期**：每轮依据 `[WORKFLOW_STATE]` 判断当前阶段（包括 Done/Archived），不靠旧会话记忆。开工用草稿预览等 `/approve`，完成后的新工作用 `workflow next`，中途改安排用 `workflow revise --file <完整候选图> [--expect-rev N] [--approve-gate step]` 预览再确认；取消用 `workflow revise --discard`。仅调整 Pending 节点，已运行/结束/等待确认的定义保留，无关分支继续；有待确认修订时不能结项或推进下一阶段。草稿超过 10 分钟或被可写派单撞到时引擎去重提醒。所有工作流房间禁止图外可写派单，草稿/完成/归档阶段仍可派发 `--readonly` 调研；节点自身禁止任何自由派单。周期巡检照常。跨群 CLI 转述不具有审批权。指南按 `guide_hash` 在既有会话下一轮自动刷新。

1. **亲自读真实产物（反八股、反传声筒）**：
   - 严禁写成机械的“进展 / 审计 / 资源”三段八股模板，严禁只看文件名或复述 Worker / Auditor 摘要；
   - 凡本轮有新落盘的改动 `diff`、归因/核查报告、新判分（如 `reward-details.json`）或清理回执，**必须亲自打开读正文（`git diff` / 报告正文）**，直说看到的实质发现、判断与卡点。
2. **业务语义与流程边界追根**：
   - **结果是否合理**：异常低分、暴跌、倒挂、双控失败是否被当成正常收口搁置，背后有无跨题系统性共因；
   - **上游与外部仓库硬红线（零容忍）**：严禁修改、新加/改动已有 submodule、在白名单外外部或上游真实业务仓内编辑/建分支/尝试 push（上游仓一律只读参考，哪怕下游文档写“回上游修订”也只能停下上报，Coordinator 无权通过 `decisions.md` 放行）——**但允许在隔离目录/worktree 内只读拉取仓库已声明的既有 submodule（如 `git submodule update --init <path>`）或按锁定 commit 只读浅拉上游源码查阅（能拉到直接拉、拉不到不阻塞），严禁修改或提交**；一经发现越权改动上游当轮立刻下令停手并清理；
   - **早停硬熔断（禁拖到 r4/r5）**：同一模块/评分规则/脚本**连续 2 轮修订（r2 FAIL）**仍停在离线假想合成探针/图枚举互卷、未进入真实端到端运行验证时，**当轮立刻写决策强行封顶收敛**。
3. **并行度退化与冗余检查层清理（Detect & Fix / Detect & Delete，发现即介入，不干等用户）**：
   - **并行度退化**：① 待跑队列充足、宿主机/Devbox 资源宽裕（如空闲内存 `> 50%`），但并发长期卡在 `1–2` 槽位；② 轻量单题复验或辅助脚本用全局独占锁（如 `COMMON` flock）阻断主批；③ 不占容器的编写/审阅工作干等容器跑批 → **当轮直接点名决策拆掉全局独占锁与单路串行包装，改为多 lane 共享并发池，并将非容器工作与跑批解耦并行**；
   - **冗余检查与自爆门禁**：① 出现每槽强校验 `decisions_sha256`（一发新决策就自爆重跑）；② 重复手写厚重仪式层（`owner.py` / `admission.json` / `natural_handoff` / `implementation-pins`）替代现成官方 runner；③ 对不变产物反复 `rehash` 或小改动强配全量重跑 → **保留真实测试/双控/独立 Judge 硬底线，其余冗余包装当轮点名废除删除**。
4. **每轮模型可用性与错误率 1 行必报（硬性必留，严禁省略、严禁堆原始数据）**：
   - 每轮亲读本任务各执行主机的 `<task_dir>/model-health.jsonl`（只追加、每次模型调用一条），结合 Solver/Judge 自身日志，**固定保留 1 行极简摘要**，例如：`模型可用性：Worker 0% err · FS/排队/重连 1/2/1 · 慢步峰值 62s（>45s 1步）· Solver/Judge N/A`。缺失数据写 N/A，不推断为零错误。
   - 日志字段：`ts`、`task_id`、`role`、`agent`、`model_route`、`exit_code`、`ok`、`interrupted`、`duration_sec`、`error_queue_events`、`max_model_wait_sec`、`slow_wait_count`、`slow_wait_threshold_sec=45.0`。按本任务、角色/路由及本次巡检时间窗汇总；显式错误率为非 interrupted 轮次中 `ok=false` 的比例，不以退出码为唯一依据。
   - `error_queue_events` 仅采流式错误/状态/重连事件与 stderr；含 `fair_share`、`queue`、`reconnect`、`http_4xx_5xx`（428/429/502/503/504）、`timeout`、`total` 及最多 5 条 `samples`。同一事件可命中多类，`total` 只计一次，分类不能直接相加；成功轮次内部发生的排队/重连也必须报告。严禁在正常工具输出、回复或代码正文中搜索数字当作模型故障。
   - 流式 Codex/agy 按工具执行边界排除本地工具耗时，记录纯等模型单步峰值与 `>45s` 步数；Claude 非流式以整轮耗时兜底，须标注可能含工具耗时。慢步是静默等待线索，不直接等同限流或失败。
   - **严禁省略摘要或堆砌原始日志/同机无关任务**；仅错误率 `>10%`、HTTP 异常、显著排队/重连或慢步时附 1 句判断与建议，不触发自动重试或切路由。
5. **活跃 MR 与 CI 管理（两栏拆分 + 预批准快合 + 全量可点击 URL）**：
   - **两栏严格拆分**：面向用户汇报时必须拆为「**待你审阅 / 合入 MR**」（仅放真正 Ready、需用户动作的 MR，无则写“无”）与「**进行中 MR（开发中 Draft，暂无需审阅）**」，绝不混列；
   - **预批准直合与 30–60s 快查催批**：若 MR 全部改动严格落在用户已明确预批准可直合 `main` 的范围（记入 `decisions.md`，排除实验态中间变体）且 CI/门禁全绿，直接合入并附回执；若需审阅人批准且获授权飞书催批，发出后按 **30–60 秒短间隔快查审批状态并获批即合**，绝不拖等 15 分钟例行巡检；
   - **全资源可点击链接**：提到的 MR、commit、仓库、流水线、飞书文档一律给可点击 URL，不甩裸编号。飞书模式下，所有面向用户的报告/调研产物先用 `a2a.py publish-artifact <文件>` 发布至 `A2A 产物/<YYYY-MM-DD>/` 并在卡片附真实飞书文档/文件链接，严禁只给本机路径或 `file://` 链接；local 模式保留本地产物交付。
6. **Auditor 单向意见独立甄别（绝不无脑 take/relay，绝不回聊）**：
   - Auditor 意见卡由桥接层暂存进 `pending-auditor-notes.json`，**不立即唤醒 Coordinator**，仅在 Coordinator 下一次自然轮次一并带入作参考；
   - Coordinator 必须逐条亲查代码/日志实测核定为 `属实未修` / `已修` / `不属实` / `不值得采纳`：**严禁无脑照单采纳或原样转述给 Worker**，仅 `属实未修` 且确有实质价值的才自主消化写入正式 `D-xxx` 决策，其余直接舍弃（仅在 `coordinator-log.md` 一行留痕，**绝不专门发卡片回复或争辩 Auditor**）；
   - 追加决策一律走 `a2a_botmux.py append-decision`（**不加 `--post-feishu`**，严格 append-only，修订旧裁决时新开行注明 `修订 D-xxx`）；**只要 Worker 为 `codex`，`--detail` 首句强制附带反 overdefensive 提醒**。

---

## 二、A2A 通用清理与双机归档边界（业务专属清理下沉至 `skill-playbooks/`）

> **分层原则（依赖反转）**：A2A 核心只维护**与具体业务 Skill 无关的通用任务目录清理、worktree 回收与双机归档**；凡涉及特定业务/评测框架的临时产物（如 Harbor-NH/EvoALE 产物、`~/nh-runs/`、Docker/Colima 镜像与 `fstrim`、特定构建缓存等），**一律下沉到对应 `skill-playbooks/<skill>.md` 定义**，通过 `summon --cleanup-pattern` 写入 `manifest.json` 或在 `cleanup` / `close` 时传入 `--extra-pattern` 交给通用执行器递归清理。未命中重型业务 playbook 的任务不设磁盘门槛，巡检与汇报不查报磁盘。

1. **通用递归清理（`a2a_botmux.py cleanup <task_id>`）**：
   - 默认递归扫描整个 `task_dir`（跳过 `.git/` 与 `worktrees/`，彻底覆盖任意深度的嵌套目录），清理通用临时项 `tmp`、`cache`，并自动合并 `manifest.json` 中 `cleanup_patterns` 与 CLI `--extra-pattern` 声明的业务专属清理规则；
   - 支持 `--all-hosts`（从 `mac` 触发时一并清理 `BOE-CN` 远端任务目录）与 `--safe-caches`（双机通用可重建缓存白名单：`mac` 含 `Library/Caches/{go-build,goimports,com.microsoft.VSCode.ShipIt,Codex}` 与 `~/.cache/{pip,uv}`；`BOE-CN` 含 `~/.cache/{pip,uv,go-build}`）；
   - 清理回执仅单行写入 `state.md`（**严禁生成 `> 100 KB` 清理日志目录**；**严禁把历史报告/静态元数据里提过的路径字符串错当活依赖锁死不删**）。

2. **任务隔离 Worktree 及时回收**：
   - MR 合入后当场用原生 `git worktree remove` 移除临时 worktree（**严禁调用桌面 MCP `create_worktree` 等已知会挂死 3600s 的工具**）；
   - `cleanup --prune-worktrees` 与 `close` 默认自动检查 `<task_dir>/worktrees/*`：工作区干净的 linked worktree 直接调用原生 `git worktree remove` 回收，含未提交改动的脏 worktree 自动跳过并显式上报（绝不静默丢代码）。

3. **唯一禁删红线（所有任务通用）**：
   - 绝不碰活跃容器、其他活跃任务资源、正在运行的会话、业务仓主 checkout、未提交的脏 worktree、个人数据与凭据。

---

## 三、Task 结项与 `BOE-CN` 统一归并闸口（`a2a_botmux.py close`）

执行 `a2a_botmux.py close <task_id> --merge-to-devbox --kill-tmux` 时依次完成：
1. **双端通用 + Playbook 规则清理与 Worktree 回收**：递归清理本机与 `BOE-CN` 远端任务目录内的 `tmp`/`cache` 及 `manifest.cleanup_patterns` / `--extra-pattern` 匹配项；回收 `<task_dir>/worktrees/` 下干净的 linked worktree（可用 `--keep-worktrees` 保留），脏 worktree 跳过并输出告警；若业务 playbook 定义了额外外部目录/容器清理（如 `~/nh-runs/`、Docker prune），在 `close` 前按 playbook 清单同步收口。
2. **飞书群完整会话留档**：拉取该 Task 飞书群全部消息，导出 `feishu-chat.jsonl` 与可读版 `feishu-chat.md` 存入任务目录。
3. **跨机合并回 `BOE-CN`**：自动将通用与 `cleanup_patterns` 加入 `rsync --exclude`（防临时垃圾被反向带回 `BOE-CN`），将 `mac` 侧任务目录（如 `decisions.md`、`coordinator-log.md`、`audit-reports.md`、`feishu-chat.*`、`reports/`）`rsync` 合并进 `BOE-CN:/data00/home/<user>/workspace/_coordination/tasks/<slug>/`，使 `BOE-CN` 成为唯一完整冷归档。
4. **回收常驻会话**：标记 `status: "closed"`，优雅发送 `C-c` 停掉子进程并销毁双端 `a2a_<task_id>_{coord,worker,auditor}` `tmux` 会话，零空转残留。
