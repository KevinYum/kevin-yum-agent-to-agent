# Skill 协同适配手册（`skill-playbooks/`）

## 设计原则：依赖反转

- **业务 / 工程 Skill 保持自包含、不反向依赖 A2A**：像 `mock-service-development` 这类可随仓库交付或独立执行的 Skill，只写业务与工程规则本身，不绑定 `agent-to-agent-botmux`、飞书群、Coordinator/Auditor 或 `D-xxx`。
- **A2A 侧集中维护特定 Skill 的分工兼容实践**：当一个任务通过 `agent-to-agent-botmux` 多角色协同执行某个具体 Skill 时，由本目录按需提供对应的角色映射、写域/worktree 隔离、门禁交接、并发防退化与合入顺序实践，避免每个业务 Skill 各自复制一套 A2A 规则导致漂移。

---

## 已有适配手册索引

| 目标 Skill | 适配手册 | 核心协同形态 |
| --- | --- | --- |
| `mock-service-development` | [mock-service-development.md](mock-service-development.md) | 纯代码/CI/多仓联动：CLI + Service 隔离 worktree、多域互斥写域、先 CLI 后 Service 顺序合入、零磁盘门槛 |
| `rl-case-creator` | [rl-case-creator.md](rl-case-creator.md) | 强审执分离：Executor(Codex) 严禁自审、独立 worker-reviewer(Gemini) 承担 S2R/S3R/S5R、Coordinator 轻调度与闭环 |

---

## 使用方式

1. **Step 0（`plan` / `summon`）**：若本任务明确以某个业务 Skill 为主流程，Coordinator 在起草 Summon 确认单与 `D-001` 前读取对应 `skill-playbooks/<skill-name>.md`，将里面的角色分工、`protected_paths` 模板与阶段交接约束直接落入 `manifest.json` 和 `D-001`。
2. **持续巡检**：Coordinator 与 Auditor 按手册中的常见拦截点核查真实 `diff`、CI 日志与并发度；手册只补充 A2A 分工兼容，不替代目标 Skill 本身的业务规范。

---

## 新增适配手册模板（标准结构）

后续沉淀新的高频 Skill 协同实践时，在本目录新建 `<skill-name>.md`，保持紧凑且只写 A2A 适配层实证有效约束：

1. **适用场景与推荐拓扑**（是否需要 Auditor、主机与模型建议、是否纯代码免查磁盘）
2. **三角色映射与交接红线**（Coordinator / Worker / Auditor 各自承接哪些步骤）
3. **Coordinator 专属汇报格式与把关点**（适配该 Skill 的飞书卡片结构与放行门槛）
4. **Auditor 专属必盯清单（Watchlist）**（旁路审计针对该 Skill 重点抽查哪些高发风险）
5. **仓库/Worktree、并发策略与合入顺序**（`protected_paths`、互斥写域、多仓合入先后）
6. **该 Skill 在 A2A 下的特定 Pitfall、清理规则与拦截动作**（过往真实任务踩过的坑，以及本 Skill 专属 `cleanup_patterns`、外部产物目录与容器清理要求）
