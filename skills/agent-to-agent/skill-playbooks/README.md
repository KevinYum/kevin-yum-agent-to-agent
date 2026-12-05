# Skill 协同适配手册

## 三层依赖反转

| 层级 | 唯一职责 | 不得承担 |
| --- | --- | --- |
| 业务 Skill | 业务逻辑角色、阶段、质量门槛、准出定义，单 Agent 也能独立执行 | 物理主机、A2A 角色进程、飞书群与控制面命令 |
| 通用 agent-to-agent 引擎 | Go v2 控制面、角色、隔离、DAG、卡片、产物发布 | 特定业务阶段、模型成绩、团队交付常量 |
| 本目录适配层 | 单向引用前两层，映射物理角色、写域、交接、并发、呈现与交付 | 复制业务细则或反向修改业务定义 |

依赖方向仅为“适配层 → 业务 Skill”和“适配层 → 引擎 Skill”，业务 Skill 不反向依赖 A2A。

**红线：不得篡改业务 Skill 的核心定义。** 例如 rl-case-creator 的表一是质量达标题，表二是真实缺陷或待拍板题；任务级压分线只能进入实验总账，不能劫持质量分桶。业务规则变更必须另行获得授权，不通过适配层偷换阶段名或放宽门槛。

## 手册索引

| 目标 Skill | 适配手册 | 核心协同形态 |
| --- | --- | --- |
| a2a-self-evolution | [A2A 自身迭代](a2a-self-evolution.md) | 路径 A 小修直推、路径 B **架构双审 + 审批边界 + 固定 GPT Worker worktree 实施 + 实现双审（Codex+Claude）**与全集群无损收敛发布 |
| mock-service-development | [代码与环境修复](mock-service-development.md) | CLI / Service 原生 worktree、互斥写域、按序合入 |
| rl-case-creator | [出题与评测](rl-case-creator.md) | Coordinator 轻调度、Executor 实施、Reviewer 独立审改、Auditor 常驻双向监督 |

## 使用方式

1. 创建独立任务群前先获批准，同时读取业务 Skill 与对应手册。通过 `a2a ctl room create` / `a2a ctl role attach` 建立角色，将所有权、只读范围、轨道与授权写入任务决策；Go v2 运行态唯一归 a2a.db，不手改数据库。
2. 有标准 DAG 时用 `a2a ctl workflow set --file`，先核对角色和工作目录，再请人类激活；大规模自由派单用 `a2a ctl dispatch`，沿用同一逐题状态与门禁，不能因规模而跳步。
3. Coordinator / Auditor 对照真实 diff、QC/CI 回执与运行证据巡检，不把角色自述当作验证。用户只接收 Coordinator 的统一汇报，报告通过 `a2a ctl artifact publish` 交付。
4. 团队群、审阅人和外部表等部署信息放 references/，使用前现场核验；不污染通用流程，不保存访问凭据。

## 新手册结构

保持薄适配，只沉淀实证有效且跨任务可复用的约束：

1. 适用场景、规模与拓扑。
2. 逻辑到物理角色映射、独占写域及只读域。
3. 门禁证据、回写协议、并发和打回边界。
4. Coordinator 呈现适配与 Auditor 监督重点。
5. 业务特有交付、环境修复与资源清理，端点常量单独引用。

不要把运行记录、一次性决策或整段业务规范复制成新的真相源。
