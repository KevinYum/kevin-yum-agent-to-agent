# A2A 适配手册：rl-case-creator

通过 Go v2 `agent-to-agent` 协同出题、迭代和评测时使用。先双加载业务 Skill 与本手册：业务标准唯一归 `rl-case-creator`，控制面唯一归 [agent-to-agent](../SKILL.md)，本层只维护角色映射、交接、并发与呈现。不得用实验目标覆盖业务定义。

业务阶段参考按已安装的 Skill 根目录解析：下列相对链接指向相邻 `rl-case-creator/references/`；在源码 checkout 中先定位实际安装目录，不复制业务规则或依赖个人绝对路径。

## 1. 角色并发池与逐题写域

业务 Author / Executor 映射为执行 Worker，Reviewer 映射为独立非 GPT Worker，Coordinator 不代审。审阅、代码审计各默认 2 个实例（不超过题数）；周期巡检与交付另有专席，不抢执行席位。

| 角色 | 默认部署 | 独占写域 | 只读域与责任边界 |
| --- | --- | --- | --- |
| coordinator | boe-cn / agy / gemini-4-neon-high | decisions.md、任务级 state.md、汇总报告 | 全部 worktrees/、review/、audit/ 只读；轻调度、秒回用户、签发决策、抽核证据、统一对外汇报，不亲跑长时 QC |
| worker-exec-1..K | boe-cn / codex / model_hub / gpt-6-astra | 独占 lanes/exec-N/ 轻量控制目录；每题独立 worktrees/case-<id>、分支 rl/<track>/case-<id> | 其他题、review/、audit/、原 Skill 只读；实施 S1/S2/S3/S4/S5，严禁自审、严禁以指标/刷分为导向或 Reward Hacking |
| worker-reviewer-1..R | boe-cn / agy / gemini-4-neon-high | 独占 review/rev-<r>/；逐题产出 review/rev-<r>/case-<id>/<stage>/round-N/ | 全部 worktrees/、decisions.md 只读；负责 S2R/S3R/S5R，交报告、rewrites/、rewrites-sha256.json、QC JSON 与档案增量草案 |
| worker-auditor-1..A | boe-cn / agy / gemini-4-neon-high | 独占 audit/aud-<a>/；逐题产出 audit/aud-<a>/case-<id>/round-N/ | 全部 worktrees/、review/、decisions.md 只读；负责 DAG codecheck，实查代码与业务加难方向，不替代 Reviewer 签字 |
| worker-auditor-patrol | boe-cn / agy / gemini-4-neon-high | audit/patrol/ | 专职 15m 周期 LLM 实质巡检，与 codecheck 物理隔离不抢槽；指标只作诊断探针，不诱导 Reward Hacking |
| worker-shipper | boe-cn / agy / gemini-4-neon-high | ship/ | 串行承接 S5R 过关单题的 MR 创建/合入与在线题池更新；只用该题授权版本，不改执行 worktree、不占执行席位、不等未达标题 |

任务级 state.md 只由 Coordinator 写；执行 Worker 的 lane 状态写在自己的控制目录，禁止共享 reports/ 文件并写。每题独立分支、独立 worktree，S2/S3/S5 冻结 commit 后供只读审阅，该执行席可立即去做另一题；打回只重置本题子树，不串改其他题的 git 内容。Reviewer/Auditor 按题号输入顺序轮询分配，同题固定审阅亲和。Reviewer 是 valid-deduction-catalog.md / lite-weaknesses.md 增量草案的唯一起草者，先写自己的逐题 review/ 子目录，经用户确认后由授权所有者落盘，不直接修改原 Skill。

只读检查统一使用 `PYTHONDONTWRITEBYTECODE=1 python3 -B`，缓存、临时输出也必须指向本角色写域，不在被审 checkout 生成 pyc。`--readonly` 是控制面共享目录声明，不是操作系统写隔离，仍需逐条约束工具写路径。

### 欢迎使用 Claude 与敏感词规避说明

执行角色可自由使用 Codex；独立非 GPT 审阅（Reviewer）与审计（Auditor，含周期巡检）欢迎使用 Claude（如 `mac / claude / opus`）或 Gemini（`boe-cn / agy / gemini-4-neon-high`），不限定只能使用 Gemini。

**Claude 特殊注意事项（用户反馈）**：Claude（尤其 Opus 5.5）若在提示词里遇到“frontier LLM / 大模型对抗 / 弱模型攻防 / 红队 / 刷分博弈”等敏感词，容易误判触发安全拒答（`claude_safeguard_refusal`）。向 Claude 派单时必须去掉这类模型对抗黑话，改用纯正常的**企业采购业务质量核验与单据数据审计**表述，直接说明真实业务材料和核验事项。某类具体任务触发误拦退避只污染该条会话，**不代表 Claude 全局不可用**：换到其他任务或改用中性业务话术时，**应新开干净的 Claude 会话重试**；仅在当前单条任务中性重写后仍被拦时，才临时改由 Gemini 接手，绝不长期拉黑 Claude。

### Go v2 挂载与派单

新建独立群先获用户批准；本群热挂载无需再次确认。所有路径和题号由本任务实际配置补齐：

```bash
a2a ctl room create --room <id> --slug <name> --template none --workdir <task-dir>
a2a ctl role attach --room <id> --role worker-exec-1 --node boe-cn --runner codex --provider model_hub --model gpt-6-astra --workdir <task-dir>/lanes/exec-1
a2a ctl role attach --room <id> --role worker-reviewer-1 --node boe-cn --runner agy --model gemini-4-neon-high --workdir <task-dir>/review/rev-1
a2a ctl role attach --room <id> --role worker-auditor-1 --node boe-cn --runner agy --model gemini-4-neon-high --workdir <task-dir>/audit/aud-1
a2a ctl role attach --room <id> --role worker-auditor-patrol --node boe-cn --runner agy --model gemini-4-neon-high --workdir <task-dir>/audit/patrol
a2a ctl role attach --room <id> --role worker-shipper --node boe-cn --runner agy --model gemini-4-neon-high --workdir <task-dir>/ship
a2a ctl timer set --room <id> --role worker-auditor-patrol --at <RFC3339> --interval 15m --count 32 --text "【企业采购业务质量核验与单据数据审计】直接阅读题面、初态、判据、轨迹、diff和总控决策，不用脚本汇总代替实审。核查代码合规、双控，以及是否从 external_corpus_mining/ 取材形成 .xlsx/.docx/.pdf/.eml 富格式业务原件和多实体系统写态，拒绝小卡片或手写几行凑数；拦截仅靠已衰减的单层额度减法或静态筛选表。实查 S3 及返修是否按分数/指标合并判据（AF-03）或故意拆碎注水，严守 Golden Rule。最终指标只作问题探针，发现未遵循 rl-case-creator Skill，必须在昂贵 S4/S5 前单向回 Coordinator 纠偏 Worker，附精确路径与分级。"
```

按实际 K/R/A 补挂其余编号实例，先绑定题目真实路径再激活流程。巡检次数按任务时长续订，不因探索模式停岗。每次周期巡检必须由大模型直接读产物做实质内容与质量审查，严禁用简单脚本拼装进度表敷衍交差。发现长轮次先查日志、产物、进程是否有进展，确认卡死才由 Coordinator 调用 `a2a ctl turn cancel`。Auditor 发现风险单向回 Coordinator，不向 Worker 派单、不互聊、不直接刷屏用户。

## 2. 三轨隔离与门禁交接

正式收口 release、探索摸底 explore、专门返修 rework 使用独立房间，或明确分池执行席位。例如全局 5 个 GPT 槽按 release: 2 / rework: 1 / explore: 2 分配，先扣除其他任务占用；探索长任务永不挤占正式收口。**同题同刻单写**：转轨前原轨交清冻结 commit 并停止写入，新轨再接管，不能两边同时返修同题。

### 永不豁免的底线

- **Golden Rule**：不得在派单、决策或改题建议中规定判据条数区间、rule/LLM/defensive 比例、通过/失分例数或增删配额。粒度只由真实业务的独立判断点决定；不得为压分母裁剪合理业务要求或合并为大 AND。**S3 与返修严禁根据模型分数/指标故意合并判据（AF-03），也严禁人为拆碎注水**，不能为改变指标而改变判据粒度。
- **强制资料库丰富化（Corpus Enrich）**：S1/S2 构题与加难必须从本地真实语料库 `external_corpus_mining/` 取材，构造 `.xlsx`/`.docx`/`.pdf`/`.eml` 等富格式业务原件并落到多实体系统写态；严禁用干瘪小卡片或手搓几行文件凑数。S3 据此提炼真实业务的独立判断点，不能把丰富原件缩水为几行材料。
- **正向加难方向**：绝不靠调确定性 rubric、合并 rubric 或配额 gating。优先基于 `rl-case-creator/references/lite-weaknesses.md` 第一部分已实证的真实多实体系统状态交互深度构建业务场景：LW-01 全量保存与回读保真、LW-02 真实系统附件归档、LW-04 多源变更与具名责任人持久化、LW-06 异构生命周期并行分流与恢复、LW-07 严格字段契约、LW-09 多实体复合结构化关联负载。严禁单靠第二部分 Lite 已掌握/衰减的单层历史占用减法、清晰单文档文本冲突或静态多选筛选表敷衍加难，不生造文字陷阱、不违背 Golden Rule。
- **S4 前 Auditor 实质审查**：每题约 3–5 分钟，核查实际 diff、泄题、防御误杀、AF-01–AF-08、Golden Rule 与上述多实体业务深度，给出逐题 PASS/REJECT 和版本证据。codecheck 必查两项：① 对照 `external_corpus_mining/` 实际原件，确认富格式材料与多实体系统写态，不接受小卡片、手写几行、仅贴已衰减的单层额度减法/静态筛选表；② 实查 S3 与返修是否存在按分数/指标合并判据（AF-03）或故意拆碎注水。不能只查格式/SHA；任一不符必须在昂贵 S4/S5 前向 Coordinator 亮黄/红牌纠偏，禁止建议增删/合并判据条数或 Reward Hacking。探索轨也不可跳过。
- **S4 原生双控**：Oracle=1.0 / Noop=0.0、零漏评、无 value=null，才允许 S5；基础设施失败不记作模型 0 分。
- **成绩口径诚实**：探索分、冻结旧答卷重评、正式锁版新答卷分开记录，不能跨版本或镜像混算。旧分不得冒充修订后新分。

业务门禁细则分别读取 [S2R](../../rl-case-creator/references/s2r-question-review-and-qc.md)、[S3R](../../rl-case-creator/references/s3r-rubrics-review-and-qc.md)、[S4](../../rl-case-creator/references/s4-package-and-controls.md)、[S5](../../rl-case-creator/references/s5-eval-attribution-and-env-fix.md)、[S5R](../../rl-case-creator/references/s5r-blind-review-and-release.md)。本层只规定交接，不另设业务配额。

### 正式准出轨 release（默认）

S1 → S2 → S2R → 回写锁版并执行 S3 → S3R → 回写锁版 → Auditor 代码与方向审查 → S4 → S5（每模型 ≥2 卷）→ S5R → 单题批准 → 单题交付。

1. Worker 在 S2/S3/S5 交付时停在该题只读快照，给 Coordinator 版本、文件和证据清单；其他题可继续推进。
2. Reviewer 在 review/rev-<r>/case-<id>/<stage>/round-N/ 输出全部非 GPT 改写定稿 rewrites/、rewrites-sha256.json 和独立 QC JSON。不得直接回写 Worker checkout。完成时在最终回包列明题号、阶段、版本、QC 路径及抽核请求并结束本轮；自由派单由 Hub 自动以 `[WORKER_RESULT]` 回调 Coordinator，DAG 则由显式 Coordinator 核验后继节点签发版本绑定决策后再推进回写。Worker 不原地等待、不调用 `a2a ctl dispatch` 或 `a2a ctl say` 手动交接，也不直接派单其他 Worker。
3. Coordinator 抽核实际 `validate_scope_result.py` 的 schema 2.0 结果与退出码 0，再签发回写或相邻打回。
4. Worker 在下一阶段开头逐字节回写并核验 SHA-256，运行原生 `--validate-case` / 单测。S3 开头锁 S2；S3R 后用独立回写节点锁 S3，之后 Auditor 检查这个实际版本。
5. Auditor PASS 绑定当前内容摘要；后续改动题面、判据、初态或受检代码会使证据失效，必须重审。S4 打包/参考解修复也应审查变更后重过双控，不得拿旧 PASS 放行 S5。

### 探索速验轨 explore（用户显式授权）

Coordinator 在 decisions.md 记录用户批准、题目范围和待补门禁。S1 → S2 → S3 → Auditor 代码快检 → S4 → S5（每模型 1 卷），暂缓 S2R/S3R/S5R 重型流程，不删除对应业务要求。

所有汇报必须显式写“1-roll 摸底期（非正式准出）”。探索结束只汇总机制证据，不能合入 main 或入题池；转正式准出必须补齐 S2R/S3R/S5R、审定回写、Auditor 复检、原生双控与每模型 ≥2 卷锁版新答卷。严禁把探索结果放进正式“表一：质量达标题”。

### 专门返修轨 rework

按缺陷选 `--entry s2|s3|s4|s5`，默认 s2；非 rework 传非 s2 会报错。进入点之前的审定稿与证据由 plan 接收，不把缺失门禁伪装为已通过。

| 入口 | 返修范围与后续链 |
| --- | --- |
| s2 | 与 release 同链，从题面初态重做，完整走审阅、双控、实测、盲审与单题交付 |
| s3 | 从判据重做，接 S3R、回写锁版、代码审查、S4、S5、S5R 与单题交付；题面变更退回 s2 |
| s4 | 执行者先 s4_fix 修环境/打包/代码，再 codecheck → s4 → s5 → s5r → ship_decide → ship；修改判据/题面须退回 s3/s2 轨 |
| s5 | 执行者先 s5_fix 纯补卡、归因、补卷，再 s5r → ship_decide → ship；严禁夹带未复检的代码/判据修改，须沿用同版审计与双控证据 |

### 合格即合入：单题连续交付

release/rework 每题通过 S5R（盲审与题级误判率 ≤5% 等全部准出标准）即进入自己的 `ship_decide → ship`，不等其他题。默认 `--ship-gate per-case` 请用户单题快批，例如 `/approve c_nm11_ship_decide`；`--ship-gate preapproved` 则在 plan 人工确认时记录用户对达标题自动合入和题池更新的预授权，之后不再逐题等批。

Coordinator 先发布单题云文档报告，Shipper 在授权内基于本题独立分支串行开/合 MR、更新在线题池并回读，分别回报 **MR 已开 / 已合入 / 题池已更新** 的真实链接，不能把“已开”说成“已交付”。失败或表二缺陷题留在自身返修链或表二，绝不卡住已过关题合入。`batch_summary` 只做全批全量对账（已合入清单、表二/挂起清单、第四关档案沉淀），它和第四关档案都不是单题合入前置条件。存在失败题时总控仍按全量汇报契约报告，不等批次汇总节点才披露。

### 小批 DAG 与大批 K 路流水线

零第三方依赖生成器位于仓库 [scripts/gen_rl_workflow.py](../../../scripts/gen_rl_workflow.py)（从仓库根执行下面命令；脚本实际路径为 scripts/gen_rl_workflow.py）：

```bash
python3 scripts/gen_rl_workflow.py --cases 56,NM06 --mode release --lanes 2 --reviewers 2 --auditors 2 --out <task-dir>/workflow.json
a2a ctl workflow set --room <id> --file <task-dir>/workflow.json
a2a ctl workflow show --room <id>
```

- 所有题入口仅依赖 plan，彻底删除同 lane 前题依赖；K 只决定执行席位数，每题都有自己的 worktree 和分支。节点用真实题号小写，如 c_nm11_s3、c_nm11_ship_decide，审批/跳过/重试能直接认题。失败题保留失败状态和红色告警，只挡自己的下游；其他就绪题继续。
- 小批（1–3 题）可直接加载 [三路示例](rl-case-creator.workflow.json)，补实际路径、版本与 prompt 后请人类激活。节点把 S4 与 S5 完全拆开，原生双控不是模型实测的一句附带说明。
- Hub 每阶段最多 128 节点、每房间最多 16 阶段；release 每题 13 节点，explore 每题 5 节点，rework 的 s2/s3/s4/s5 入口分别每题 13/10/7/4 节点，均另加首尾 2 节点。容量按 `(max_nodes - 2) // nodes_per_case` 计算：默认每阶段 release 最多 9 题、explore 最多 25 题。Worker 回包交证据，不原地等总控、不 ctl dispatch。
- 大批默认 `--split-stages auto --max-nodes-per-stage 128` 按完整题组均衡拆分，保留各阶段 K 路。21 题 release 输出 93/93/93 节点三阶段，21 题 explore 单阶段 107 节点。中间阶段 checkpoint=true；完成后原始 checkpoint Coordinator 用 `workflow next --wf stage-2 --file ... --activate` 推进。单题在自己所在阶段一旦达标就可交付，不等最终阶段；若某中间阶段存在已记表二或转 `rework` 的失败题，对该题分支 `/skip`（或确认 `/retry`）后即可顺利结清本阶段并推进下一阶段；归档阶段图保留在聊天历史。
- 每个审阅关口 max_bounces=3；第 4 次转 NEED_INPUT 请求用户拍板。DAG 用 `NODE_RETRY: <严格上游节点> <原因>`，自由派单由 Coordinator 记录等价回退和计数。质量过关但弱模型高分只给加难建议，不自动回跳 S2。

## 3. Coordinator 手机汇报契约

### S1–S5 推进期：方案 A

卡片顶部只写 **3 行总账**：标准阶段总进度、任务级实验目标统计、质量口径与当前动作。不要先念一遍逐题分数再贴表。任务级目标（如 Lite<0.80）不能重定义质量达标。

下列为格式示例，不代表任何真实任务结论；实际使用时替换所有数据：

```markdown
> **【Skill 状态】** S5 已测 2 / S4 双控 1 / S2 构题 1
> **实验总账**：4 题｜已测 2（Lite<0.80：1｜≥0.80：1）｜待测 2；均分 A 0.96 / L 0.76 / Δ +0.20
> **质量口径**：1-roll 摸底期（非正式准出），QC/S5R 待补；先完成 S4 再进 S5

**一、已出分摸底（2 题，按 Lite 升序）**

| 题号 | A/L | Δ | 状态 |
| --- | ---: | ---: | --- |
| NM06 | 1.00/0.66 | +0.34 | S5 已测 |
| 56 | 0.92/0.86 | +0.06 | S4 待复测 |

**二、推进中待出分（2 题，按阶段排序）**

| 题号 | 阶段 | 当前推进 |
| --- | --- | --- |
| 19 | S4 | 双控验证中 |
| 32 | S2 | 构造题面初态 |

注：56 展示旧版摸底分，修订后待复测；不计作新版有效分。
```

格式铁律：

- **优先级为「用户要求 > 本 Playbook 全量逐题契约 > A2A 默认简洁风格」**；每次进度、阶段或准出汇报必须 100% 列出任务范围内全部题号（跨阶段也不能漏题），严禁折叠、抽样、只列代表题或写“其余略/见文档”。全量逐题表与必报字段完整保留；新消息可先简短确认，后续正式汇报不得以简洁为由缩水。
- **表头、单元格和摘要分数 0 反引号**；A/L 紧凑无空格，Δ 独立一列且右对齐，正数带 +、零写 0.00、负数带 -，均保留 2 位小数。
- Δ 先从同口径原始值相减再四舍五入，不用卡片上已舍入的 A/L 相减；均分仅用口径相同的有效成绩，并注明样本数、旧分和缺失，不拿失败槽补零。
- 已出分表按 Lite 升序；待出分表按 S4、S3R、S3、S2R、S2、S1 等实际阶段排序。仅用 S1/S2/S2R/S3/S3R/S4/S5/S5R 及明确打回码，不自创阶段。
- 状态写标准阶段加简短人话；长原因移到表下，不把内部 Batch 编号、决策号、代码字段名或“快检”当成面向用户的阶段。
- 逐题数据只出现一次；旧分、待修和待拍板诚实标注。两张推进表**不称官方表一/表二**，正常推进不等于质量已经达标。

### S5R 正式准出：恢复业务双表原义

**表一：质量达标题**：QC、原生双控、完整卡片盲审、题级误判预算等业务准出门禁全部通过。弱模型高分或分差窄仍留表一，附具体加难建议，由用户决定是否再迭代。

**表二：仍存真实缺陷或待拍板题**：质量/误判/环境问题未闭环、超过 3 轮未收敛或无同角色系统落点。分数再低也不能掩盖质量缺陷；尚在正常推进的题目不冒称准出，应继续列推进表。

正面分别用“题号 | A/L | Δ | 准出结论”和“题号 | 阶段 | 缺陷与拍板事项”，保留顶部 3 行总账，分开报质量达标数和实验目标达成数，所有题号都要出现。业务 S5R 必报字段包括 service+cli / Judge 版本、r1/r2、平均交互轮数、Astra−Lite、ΔGap、QC/双控、题级确证误判率与建议；手机卡可用逐题分段承载，但不能省略或折叠。完整报告同时发布飞书云文档附真实链接，链接是证据补充，不替代全量逐题表与必报字段。

倒挂或异常低分必须对照真实 handler/service 源码与题包初态逐字段归因，不能仅凭 Oracle=1.0 或误判率达标直接签 S5R PASS。误判分母和 information_gap/boundary 的计入规则原样继承业务 S5R，不另造算法。

### 运行和交付摘要

- 模型健康一行：显式错误、fair-share/排队/重连、纯模型慢步峰值和 >45s 步数；同时给 Solver/Judge 可用性。无样本写 N/A，不把主动中断或纯慢步算作错误。
- MR 分 Ready（待审阅/合入）与 Draft（进行中），不混称已交付。完整归因用 `a2a ctl artifact publish --room <id> --file <report.md> --name <title>`，拿真实链接再发卡，禁止占位链接。
- 团队交付端点、审阅人与题池字段映射单独读取 [采购交付目标](references/procurement-delivery-targets.md)。发送群外消息、合入、更新在线表必须在授权范围内，回读核验后才记完成。
- 尚待决策用 TASK_STATE: NEED_INPUT；全部交付完成仅剩用户验收且无活跃推进项才用 TASK_STATE: DONE_PAUSED，不自验收。

## 4. Auditor 双向监督

### 实质巡检与双层指标分工（硬红线）

- **codecheck 与 15m 实质巡检共同必查**：① 必须对照本地 `external_corpus_mining/` 检查 `.xlsx`/`.docx`/`.pdf`/`.eml` 富格式业务原件与多实体系统写态，拦截干瘪小卡片、手搓几行，以及孤立的已衰减单层额度减法/静态筛选表；② 必须检查 S3 及返修是否根据模型分数/指标合并判据（AF-03）或故意拆碎注水，严格执行 Golden Rule。15m 巡检以最终指标作问题探针，发现未遵循 `rl-case-creator` Skill，必须在昂贵 S4/S5 前立即单向回 Coordinator 纠偏 Worker，不直接向 Worker 派单。
- **代码审查与周期巡检都审方向**：`worker-auditor-1..A` 的 S4 前 codecheck 和独立 `worker-auditor-patrol` 的 15m 巡检均必须实查代码合规、双控与加难设计，杜绝“只查格式/SHA 划水”。正向方向沿用 lite-weaknesses.md 第一部分：LW-01 保存/回读、LW-02 系统附件归档、LW-04 多源变更/具名责任人持久化、LW-06 异构生命周期分流/恢复、LW-07 字段契约、LW-09 多实体结构化关联。若仅叠加第二部分已衰减的单层减法、单文档文本冲突或静态筛选，而系统写态仍单薄，必须在昂贵 S4/S5 前向 Coordinator 亮黄/红牌，说明真实业务深度缺口。严格禁止建议确定性 rubric 调参、增删/合并判据条数、配额 gating、文字陷阱或诱导 Reward Hacking，不能突破 Golden Rule。
- **彻底杜绝「脚本式报进度」假巡检**：严禁 Auditor/QA 用简单脚本汇总进度表或复述状态来敷衍巡检；每次周期巡检都必须由**大模型（LLM）直接阅读真实产物**（题面、初态、判据、模型轨迹、代码 diff、decisions.md），做实质性内容与质量审查，核查推进中的产出是否真正正确。
- **双层分工——Worker 不以指标导向，Auditor 以最终指标作问题探针**：
  - 执行 Worker（`worker-exec-*`）仍严禁以指标/刷分为导向、严禁任何形式的 Reward Hacking；
  - 周期 Auditor **必须把最终指标（如强弱分差拉不开、弱模型异常高分、强模型异常失分/倒挂）作为问题探针**，主动挑出指标表现不佳的题目，下钻检查其真实题面、初态、判据、模型轨迹与 diff，明确区分并指出根因：
    1. **题目设计过简**：业务链路太直白、决策深度不足，导致强弱模型拉不开差距；
    2. **未严格遵循 `rl-case-creator` Skill**：存在需求漏项、判据误杀/过松、环境边界未处理、未锁版或双控不合规等执行偏差。
- **守住防偏航红线**：指标探针只用于发现真实业务深度缺口与合规缺陷，**严禁钻牛角尖、严禁借提分之名建议塞入文字陷阱/人为复杂化，严禁诱导或放行任何形式的 Reward Hacking**，始终严守 Golden Rule（零判据条数/比例/例数配额）。

### 双向审计重点

每次重大派单、切轨、扩并行、加难方法改变后，在下一巡检检查 decisions.md 增量；发现违规立即向 Coordinator 报 P0/P1/P2，由 Coordinator 当轮撤销纠偏。审计重点：

1. Golden Rule 数量/比例锚点、独立判断被合并、删题面合理要求；既查代码也查 Coordinator 指令。
2. AF-01–AF-08、泄题、防御误杀、未锁定审定稿就跑测；代码快检不替代 S2R/S3R/S5R。
3. 同版本双控与实测、零漏评、不用旧答卷或跳过已完成槽伪装第二卷。
4. 写域越界、上游只读红线、题包根污染（归因与参考链应在 task-view/）、占位证据。
5. 指标探针下钻诊断：围绕低 Δ、弱模型高分、强模型失分/倒挂的题目，核实是题目过简还是未遵循 Skill（如漏项/误杀/环境边界），给出不钻牛角尖、不 Reward Hacking 的实质诊断。
6. 磁盘垃圾、长跑是否真卡死、全局锁引起的并发退化和无收益审批包装；不按纯耗时强杀。

## 5. 环境修复与清理适配

环境缺陷按 [mock-service-development 适配手册](mock-service-development.md) 单向路由：阶段 A 在获授权的隔离 feature worktree 修 CLI/Mock、全量门禁后构建不可变远端镜像，仅更新受影响题并重过 S4/S5/S5R，不等待 main；阶段 B 经采纳和授权按 CLI main → Mock main → RL main 合入，审批通过且可合并后及时完成，不将催审甩回用户。锁定 pre-cli / 前后端上游源码始终只读。

合入后在授权且干净的对应 checkout fast-forward；main 被其他 worktree 占用时交给所有者处理，严禁从子任务强改他人 checkout。入题池后回读检查漏列、重复及模型步骤数。

Go v2 没有业务专属递归清理命令；由执行 Worker 在自己写域按 run-id 清理，不伪造控制面参数：

- 单槽验真与 Viewer 导出后清理该槽 staging/、task_copy/、archive-package/、host/tmp/、host/cache/、wire_tree.json、临时 Viewer 中转包与 evoale/build/、evoale/cache/；先核对所属任务与无活跃进程。
- 保留题包、reports/、trajectory.json、reward-details.json、dump.json、evidence.json 与静态 tasks-viewer/dist/。只在 lane state.md 写简短清理回执，不生成巨型预删除日志。
- 外部 nh-runs/ 按任务归属处理，不碰 _shared/ 或其他活跃 run；结项后再清理不需复查的临时运行目录和本任务 worktree。
- Docker 只清本任务已退出容器与无引用旧镜像；共享基础镜像、他人资源需确认，无活跃构建才清相关 build cache。Mac Colima 清理后可执行 fstrim；空间不足时精简后逐批迁移到授权归档位置。
