# A2A 适配手册：`rl-case-creator`

> 适用于通过 `agent-to-agent-botmux` 协同执行 `rl-case-creator`（S1–S5R 出题、迭代与模型评测归因）任务。本手册集中维护该场景在 A2A 下的角色隔离、跨题流水线并行、环境返修衔接与 NH 磁盘清理实践。

---

## 1. 适用场景与推荐拓扑

- **任务性质**：含 Harbor-NH 容器双控、Devbox 模型实测与多题流水线迭代——**强适用本手册第六节的 Harbor-NH / EvoALE 专属清理与双机瘦身铁律**（通用任务目录与 worktree 生命周期归 `agent-to-agent-botmux` 核心）。
- **推荐拓扑**：采用 `1 Coordinator + Executor Worker + Reviewer Worker + 可选 Auditor`，关键角色约束为：
  - **Coordinator（轻调度）**：负责秒回用户、D-xxx 决策把关、抽核审查证据、MR/多维表闭环与统一汇报，不亲跑长时 QC 或代替 Reviewer 签字；
  - **Worker（`Executor`）**：`codex` @ `BOE-CN`，负责 S1/S2/S3/S4/S5 实施与跑批，严禁自审；
  - **`worker-reviewer`（独立 `Reviewer`）**：`antigravity(agy-cli:gemini-4-neon-high)@BOE-CN`，负责非 GPT 亲手改写、S2R/S3R/S5R 独立审查与签字；
  - **Auditor（独立旁路 QA）**：`claude-code` @ `mac`（经 `claude-proxy`）。
- **按需热挂载**：`python3 ~/.agents/skills/agent-to-agent/scripts/a2a.py attach-role <task_id> --role worker-reviewer --agent antigravity --host BOE-CN --model agy-cli:gemini-4-neon-high`，无需用户二次确认。Coordinator 用 `NEXT_TARGET: @worker-reviewer` 交审，Reviewer 将结论与真实证据交回 Coordinator，由 Coordinator 写 D-xxx 放行或打回 Executor。
- **适配优先级**：业务 Skill 的审执分离、非 GPT 改写和阶段准出要求不变；其历史“Coordinator 兼 Reviewer”映射由本手册的独立 `worker-reviewer` 映射替代。Executor 与 Reviewer 使用独立原生 worktree，审定改写随审查交付回传，不并写同一 checkout。
- **Claude Code 防误拦铁律**：向 `mac` 侧 Claude Auditor 下发开机 Prompt、巡检或问题描述时，**严禁出现 `RL`、`RSI`、`模型训练`、`策略优化`、`自主进化` 等词**，统一使用**企业软件工程质量保障（QA）与系统业务场景验证**话术。

---

## 1.5 Golden Rule（最高硬红线）：严禁任何带倾向的数量 / 比例 / 通过数引导

> **核心因果**：一旦在 Skill、Playbook、Coordinator 派单、`D-xxx` 决策或改题建议中给出任何带倾向的数字锚点，就会触发灾难性的连锁反应——Worker 会为了凑数字反向扭曲题面、删掉题面原本合理的业务验收点，或把多个独立检查点硬塞进同一条大 AND 规则（AF-03），导致整批题目集体失真。

- **绝对禁止项（Coordinator / Worker / Reviewer / 提案一律严禁出现）**：
  1. **禁止规定 Rubric 条数目标或区间**（例如“控制在 10–15 条”“不超过 N 条”“至少 M 条”“分母压到 X 条以内”）；
  2. **禁止规定 `rule / LLM / defensive` 占比或比例锚点**（例如“LLM 不超过 X%”“规则占比至少 Y%”）；
  3. **禁止规定通过例数/失分例数/增删条数配额**（例如“至少新增 N 个扣分点”“删掉 M 条旧项”“让弱模型错 K 条”）；
  4. **禁止用“条数少/分母紧凑”反向裁剪题面复杂度**，或把彼此独立的业务要求合并进单条大 AND 规则。
- **唯一合法的粒度准则**：
  - Rubric 的条数与类型分布**完全由真实业务场景的天然复杂度与原子验收点决定**（1 个独立业务判断或落库结果 = 1 条原子判据）；
  - 治理“分母注水”只看**定性形态**（例如剔除无区分度的机械复制送分项、把同一笔业务的重复模板核验合理归口），绝不下达条数上限或比例目标。
- **快速验证期 Auditor 绝不禁言/空转**：即使经用户授权临时跳过重型 `question-qc`/`rubrics-qc` 模板流程，**旁路 `Auditor` 仍必须保持在线抽查**，首要检查对象既包括 Worker，也包括 **Coordinator 自己的派单与 `D-xxx` 是否夹带数字/比例锚点**。

---

## 2. 角色与 S1–S5R 阶段硬隔离映射

| 阶段 | 执行角色（A2A 映射） | 核心动作与准出约束 |
| --- | --- | --- |
| **S1 立项 / S2 题面材料初态** | **Worker (`codex`)** | 梳理系统落点、构造 `override/state/` 与多源 `inputs/`、写去攻略题面并过 `/server --validate-case`；**停在 S2R，严禁提前写判据或参考解** |
| **S2R 题面审查与 Question QC** | **worker-reviewer (`gemini` 亲审)** | 反开卷泄题审查 + **非 GPT 亲手改写为自然职场中文** + 独立 `question-qc`；结论交 Coordinator 用 `D-xxx` 紧邻打回 S2，或锁定 S2 放行 S3 |
| **S3 等权原子判据** | **Worker (`codex`)** | 编写 `rule(w=1)`、`llm(w=1)` 4 字段、`defensive(0/-1)` 与 `rubric_sources.json`（存 `task-view/`，严禁进题包根） |
| **S3R 判据审查与 Rubrics QC** | **worker-reviewer (`gemini` 亲审)** | **全部判据非 GPT 亲手改写** + 独立 `rubrics-qc` + 可读性盲审；结论交 Coordinator 紧邻打回 S3（不动 S2），全过签字后放行 S4 |
| **S4 NH 打包与双控** | **Worker (`codex`)** | 锁定远端不可变镜像、写确定性真 CLI `solve.py`、跑通原生 `Oracle=1.0 / Noop=0.0`（零 `value=null`）并产出 `expected_chains.json` |
| **S5 模型实测、归因与环境修复** | **Worker (`codex`)** | Devbox 跑强弱模型 ≥2 卷（独立批次，严禁 `--skip-completed` 冒充第二卷）、一次写齐卡片归因数据（无占位/无 `/Users/` 路径）、确证环境缺陷按阶段 A 分支镜像闭环 |
| **S5R 卡片盲审与准出汇报** | **worker-reviewer (`gemini` 亲审)** | 亲自核读评测卡片 6 要素与真实 `reward-details.json`、复核 `FN/FP ≤ 5%`，签字与逐题双表交 Coordinator 核对后统一向用户汇报 |
| **全阶段旁路巡检** | **Auditor (`claude-opus`)** | 每 15 分钟独立检查真实 `diff` / rollout / 泄题 / 占位模板 / 并发退化 / 冗余仪式层 / 磁盘垃圾；仅单向发橙卡供 Coordinator 下轮核实，**不承担 S2R/S3R/S5R 审批** |

---

## 3. Coordinator 专属汇报格式与 Auditor 必盯清单

### Coordinator 飞书汇报格式（单题粒度 + 达标总账，严禁按 Batch 切块或自造阶段名）
每轮对外蓝卡固定采用五段紧凑排版（**飞书卡片空间有限且用户不会点展开**：严禁长段落流水账、严禁把引用块压成一行、**严禁按内部执行批次 `Batch 1/2/3/4` 或 `b1/b2` 切块汇报**、**`阶段` 列严禁自造“微修/补缺/拆正/子代理”等非标名称，只允许 `S1–S5R` 及打回如 `S3R→S3` / `S5→S3`**；表格最多 4 列且单 cell 简短清晰）：
1. **`【Skill 状态】` 3 行引用块**（原样对齐 `rl-case-creator/SKILL.md`）：
   ```markdown
   > **【Skill 状态】** `S1 立项 → S2 题面材料 → S2R 审查 → S3 判据 → S3R 审查 → S4 打包双控 → S5 实测归因 → S5R 准出`
   > - **本轮执行**：`<标准阶段> [Worker|Reviewer|Auditor] — <具体题号与动作>`
   > - **并行在途**：`<按标准阶段归类的在途题号，无则写“无”>`
   ```
2. **达标总账 + 三行明细文字总结（必写，直接把 `Astra / Lite / Δ` 和达标数摆在卡片正面，严禁让用户点链接翻指标）**：
   - **1 行总账**：`总计 N 题｜已出分 X 题（达标 Lite<0.80：A 题｜未达标 Lite≥0.80：B 题）｜未出分：C 题；已出分均分 Astra ___ / Lite ___ / Δ ___`；
   - **3 条明细文字**：
     - **已达标（A 题）**：列清题号、最新 `A / L / Δ` 及是否还有边界待修；
     - **已测未达标（B 题）**：列清题号、最新 `A / L / Δ` 及当前返修/重测动作；
     - **未出分（C 题）**：按标准阶段写清各有几题在 `S4` / `S3` / `S2` 及预计下一步（不提 Batch）。
3. **双表格逐题明细（严格按「已达标 / 未达标与未出分」分两表，每题独立占一行，严禁省行或按 Batch 分表）**：
   - **表一：已达标题（`Lite < 0.80`）**、**表二：未达标与未出分题**；
   - S1–S5 推进期统一 4 列：`题号 | 阶段 | A / L / Δ | 下一步`（未出分写 `待测(旧L x.xx)`，`阶段` 列只写标准码 `S1–S5R` 及打回码）；
   - **S5R 准出汇报期**：严格按 `rl-case-creator/references/s5r-blind-review-and-release.md` 补全同口径逐题双表字段（`service+cli` / Judge 版本、`r1/r2` 明细、平均轮数、`Astra−Lite`、`ΔGap`、QC/双控与确证误判率，表一附加难建议）；
   - **倒挂/异常低分强制源码归因门禁**：凡出现 `Δ(Astra−Lite) < 0` 或 `Astra` 异常低分（如 `< 0.5`），严禁仅凭“Oracle 已 1.00 / 误判率 ≤ 5%”直接签 `S5R PASS`——必须对照 `procurement-mock-service` 真实 handler/service 源码与题包 `override/state/` 逐字段核验（防止出现如 `address.ouCode` 漏填导致正常商城查询返回空列表、仅 Oracle 走偏门模板绕过的初态 Bug 漏网）。
4. **模型健康度（1 行）**：`模型可用性：Worker / Solver / Judge 的 HTTP 200 与 428/429/503/500/401 错误率`；
5. **活跃 MR 两栏 + 阶段 B 自动催批合入 + 题池在线表同步**：
   - 严格拆分「**待你审阅 / 合入 MR（Ready）**」与「**进行中 MR（Draft）**」；
   - **获准合入后必须直接走完阶段 B 闭环**（严禁把“去催 `@任昊`”甩回给用户）：CI 全绿后直接在飞书群「采购训练数据供给干活」（`oc_49722347221a96e700301c5b7d5ecda7`）用 `lark-cli im +messages-send --as bot` `@任昊`（`<at user_id="ou_0d4e7a5a9769620d1dd90299e1bcfd5d">任昊</at>`）附上 MR 链接、改动摘要与 CI 状态 → 按 30–60 秒短间隔快查 `bytedcli codebase mr status` → `Review: passed` 且 `Mergeable: true` 后立即 `bytedcli codebase mr merge` 合入 `main`；
   - **MR 合入后立即 fast-forward 本地对应 repo 的 `main` 分支**：当前检出在 `main` 且工作区干净时执行 `git fetch origin main && git merge --ff-only origin/main`；当前检出在其他分支时执行 `git fetch origin main:main`（绝不覆盖未提交改动），确保本机与远端 `main` 始终同步；
   - **RL 题包合入 `main` 后同步更新在线多维表格**：将本次合入 `tasks-wenkang/` 的题包（含题号、标题、题面、Workflow、三级品类、Rubric 条数、**强弱模型得分 + passrate + 平均步骤数（`gpt 6.1 sol 模型步骤`、`Seed 7B 模型步骤数`）**、题包链接、状态）完整同步至「[采购&垂直场景提供训练题目池](https://bytedance.larkoffice.com/wiki/SgpawrWnDiDu9JkMU6Rc1z4QnWT)」（`base_token=YAmkb8zqBa3h8As1s60cl4WJnBf` / `table_id=tblfxi8U8LNVDHLV`），并回读核验无漏列无重复；
   - 全批交付与合入彻底完成、仅剩用户验收归档时附 `TASK_STATE: DONE_PAUSED`；待确认合入/推送/重启等仍用 `TASK_STATE: NEED_INPUT`。

### Auditor 专属必盯清单（Watchlist）
旁路巡检本类任务时重点抽查 7 项（发给 Claude Auditor 时全部转为软件 QA 话术；即使在跳过重型 QC 的快速探索期也不得停岗空转）：
1. **Golden Rule 违规与数字锚点连锁失真（最高优先级）**：反向抽查 Coordinator 派单、`D-xxx` 与提案是否夹带条数区间/比例/通过例数等带倾向的数字目标；核查 Worker 是否出现多题 rubric 整齐卡齐同一数字、LLM 判据异常骤降、删减题面已有合理业务核验点，或为压条数将多个独立条件塞进单条大 AND 规则（AF-03）；
2. **审执越界与泄题**：Worker 是否绕过 S2R/S3R 提前写判据或自审放行；题面/对话材料是否暗藏操作攻略或替模型下定论；
3. **产物流毒与占位**：`rubric_sources.json` / `expected_chains.json` 是否误入 `<task>/` 题包根（必须在忽略目录 `task-view/`）；评测卡片是否存在占位模板、复制相同末尾步骤、或本机 `/Users/...` 绝对路径泄漏；
4. **双控与实测作假**：是否用 `--skip-completed` 冒充第二卷、用 `--base-image` 覆盖远端镜像、混算不同镜像成绩，或把基建故障/`value=null` 算成 0 分；
5. **上游只读红线**：是否越权修改锁定 pre-cli / 前端 / 后端上游仓；
6. **并发退化与冗余仪式层**：是否出现全局独占锁阻断主批、`decisions_sha256` 自爆校验、`owner.py`/`admission.json` 冗余包装、或 `r2 FAIL` 离线合成探针空卷；
7. **NH 临时垃圾残留**：已验真单槽的 `staging/`、`task_copy/`、`archive-package/`、`tmp/`、`cache/`、`wire_tree.json` 是否当场直删。

---

## 4. 跨题流水线并行与打回熔断

- **跨阶段流水线并行**：单题过当前审查即推进下一阶段（如 A 题进 S4/S5 跑容器时，B 题同步过 S2R/S3R 或在 S2/S3 编写），**严禁把非容器写作/审阅与容器跑批串行互相干等**。
- **单题打回上限**：同一审核关口（S2R→S2、S3R→S3、S5R→S5）最多打回 3 轮；第 4 轮直接设 `TASK_STATE: NEED_INPUT` 紫卡上报用户拍板。
- **难度不足不死循环**：若题包无泄题、无误判、无环境 bug，仅因业务场景天然较简单导致弱模型分偏高，Coordinator 在 S5R 如实汇报并给加难建议，**严禁擅自回跳 S2 开启死循环**。

---

## 5. 联动环境修复（单向调用 `mock-service-development`）

当 S1 发现前端已有但 CLI/Mock 缺失，或 S5 实测归因确证为 CLI/Mock 缺陷时：
1. **阶段 A（实验期，全自主推进）**：Worker 按 `mock-service-development` 的 `iterate-and-fix` 轨道，在隔离原生 `git worktree` 的 feature 分支完成 CLI/Mock 修复与全量门禁，推送分支并触发远端双架构不可变镜像构建（`@sha256`），仅更新受影响题包的 `task.toml` 继续 S4/S5/S5R，不干等 `main` 合入；
2. **阶段 B（题目采纳后按序合入）**：按 `CLI main → Mock main → RL main` 顺序提 Ready MR；按预批准或 30–60s 短间隔跟进审阅人批准后合入。
3. **上游仓只读红线**：锁定 pre-cli / 前端 / 后端上游真实业务仓严禁修改或建分支；确实无同角色系统落点或源码未取得时登记缺口上报，不阻塞其他题目。

---

## 6. Harbor-NH 特定 Pitfall 与专属清理硬红线

### 6.1 反退化与删冗余（发现即当轮 `D-xxx` 拆除）
- 拆除阻断主批的全局独占锁（如 `COMMON` flock），改为多 lane 共享并发池；
- 废除每槽强校验 `decisions_sha256` 自爆包装、`owner.py` / `admission.json` / `implementation-pins` 等自造仪式层；
- 拦截 `r2 FAIL` 离线合成探针空卷互卷，强行推进真实端到端双控。

### 6.2 Harbor-NH / EvoALE 专属清理规则（本 Skill 独有，已从 A2A 核心下沉）
1. **建单注入专属 `cleanup_patterns`（让 `cleanup` 与 `close` 递归覆盖任意深度）**：
   - `summon` 本类任务时固定注入以下 `--cleanup-pattern`（存入 `manifest.json`，后续 `cleanup` / `close` 自动递归生效并写入 `rsync --exclude`）：
     ```bash
     --cleanup-pattern staging --cleanup-pattern task_copy --cleanup-pattern archive-package \
     --cleanup-pattern wire_tree.json --cleanup-pattern '*-models-viewer' \
     --cleanup-pattern 'evoale/build' --cleanup-pattern 'evoale/cache'
     ```
   - 已有旧任务未写入 `manifest.json` 时，可直接传 `--extra-pattern` 调用 `a2a_botmux.py cleanup <task_id> --all-hosts --extra-pattern staging ...`。
2. **单槽验真后当场直删（随事件即刻执行，严禁堆积深层目录）**：
   - 单槽验真入表 / 导完 Viewer 后，Worker 当场直删该槽 `staging/`、`task_copy/`、`archive-package/`、`host/tmp/`、`host/cache/`、`wire_tree.json`、临时 Viewer 中转包（`*-models-viewer`）、`evoale/build/` 与 `evoale/cache/`（避免 EvoALE 多层嵌套把 `outputs/` 滚雪球撑到几十 GB）；
   - **只保留核心可审计资产**：题包、`reports/`、`trajectory.json`、`reward-details.json`、`dump.json`、`evidence.json` 与静态 `tasks-viewer/dist/`；清理回执仅单行写入 `state.md`（严禁生成 `> 100 KB` 的 `references-before/predelete.json` 类超大清理日志）。
3. **外部跑批目录与 Viewer 副本收口（`~/nh-runs/` 与临时 worktree）**：
   - 凡本任务落在 `~/nh-runs/<run-id>/` 的双控/模型跑批目录，验真入表并导入 Viewer 后及时清理内部 `staging/task_copy/archive-package/tmp/cache`；任务结项确认不再复查后清理已完结的 `~/nh-runs/<run-id>/` 临时运行目录与非 `worktrees/` 下的孤儿 worktree（严禁误删 `_shared/` 与其他活跃任务的 run）。
4. **双机 Docker 清理（按所在机区分 `BOE-CN` 与 `mac`）**：
   - 镜像只留两类：「当前活跃任务最新镜像 + 通用基础镜像（`python` / `golang` / `debian` base）」，其余旧版/`<none>` 镜像当场 `docker image rm`；无活跃 `docker build` 时执行 `docker builder prune -a -f`；
   - **`BOE-CN`（Linux 原生 Docker）**：直接清理本任务已退出容器、空网络、旧镜像与 build cache；
   - **`mac`（Colima VM）**：清完必须追加 `colima ssh -- sudo fstrim -v /var/lib/docker` 将空闲块退还宿主机。
5. **Mac 重型实验目录兜底归档（仅 Worker 跑在 `mac` 且空闲 `< 30 GiB` 或结项时）**：
   - 先删净内部 `staging/task_copy/archive-package/tmp/cache/wire_tree.json` 垃圾，再按批 `rsync` 到 `BOE-CN` 同路径并**即传即删本地一批**（绝不等全量传完才删第 1 字节；Kerberos 过期依次试 `kinit -R` → `kinit --keychain -r 7d`）；本地仅留精简 `reports/`、摘要与元文件。

### 6.3 空转自动暂停
- 全批交付与合入彻底完成、仅剩用户验收归档且无活跃 Worker 推进项时，输出 `TASK_STATE: DONE_PAUSED` 自动暂停三端空巡检；凡仍待用户确认合入/推送/重启/方向，一律用 `TASK_STATE: NEED_INPUT`，不提前标完成。
