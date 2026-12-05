# A2A 适配手册：`a2a-self-evolution`（A2A 引擎与 Skill 自身迭代）

> 适用于在 `kevin-yum-agent-to-agent` 仓库内迭代 A2A 引擎（Go v2 Hub / Node / Guardian / Console / Workflow / 探针）或 `agent-to-agent` Skill 本身。沉淀「**架构双审 → 审批边界 → 固定 GPT Worker 实施 → 实现双审 → 全集群无损收敛发布**」的默认闭环，避免每次重复叮嘱。

---

## 1. 分级路径与审批边界（核心规则）

判断是否需要停下来向用户确认，只看两个维度：**改动量级**与**用户是否已给出明确方向/预授权**。

| 路径 | 触发条件 | 审批边界 | 默认执行闭环 |
| --- | --- | --- | --- |
| **A｜小修 / 明确单点改动** | 用户明确说「小 fix」或单点 UI/文案/Bug 修复，无架构分歧 | **无需二次请示** | Coordinator 或固定 GPT Worker 直接修复 → 跑通 `go vet` / `go test -race` / `scripts/ci.sh` → 直推 `origin/main` → 平滑上线（零打断在途任务） |
| **B｜架构级 / 跨模块迭代** | 涉及协议、并发/状态机、数据库、CI/CD 发布、跨节点运维或新子系统 | **看是否已明确方向/授权**：<br>- 用户已给出明确方向或授权「定稿后直接开搞」→ 架构双审收敛后直接实施，仅遇真正未拍板的歧义/破坏性取舍才问用户；<br>- 用户未给明确方向且未预授权 → 架构双审收敛后给精简摘要，**等用户拍板后再写代码** | **架构双审（Codex + Claude）**收敛 → 隔离原生 `git worktree` 交固定 GPT Worker 实施并跑通 `scripts/ci.sh` → **实现双审（Codex 只读代码复核 + Claude 纯软件审计）**清零阻塞项 → 合并直推 `origin/main` → 统一全集群无损发布收敛 → 清理临时角色/worktree |
| **C｜独立子任务群** | 用户要求单开一个 A2A Task 群承接大型 A2A 专项改造 | 按用户指示建群 | `a2a ctl room create` 建群 + 挂固定 GPT Worker 与按需评审角色 + 启用标准 DAG/双置顶推进，上线仍经总控群统筹 Hub/Node 平滑切流 |

---

## 2. 物理角色映射与独占写域

| 角色 | 物理配置 | 职责 | 写域 / 红线 |
| --- | --- | --- | --- |
| **Coordinator（总控）** | `boe-cn` / `Gemini (gemini-4-neon-high)` | 定界与分流（路径 A/B/C）、并发征集双专家评审、把控审批边界、复核真实 diff 与测试日志、合入推 `main`、统筹全集群发布与清理 | 不在未收敛架构时直接乱改核心并发/协议层；不打断其他业务群在途容器/Worker |
| **固定执行 Worker（GPT Worker）** | `boe-cn` / `ModelHub GPT` 或 `Ferry-GPT`（`codex`，如 `worker-a2a-dev` / `worker-<topic>`） | 在独立原生 `git worktree` 中落地代码、补全离线 `-race` 单测与文档、跑通 `bash scripts/ci.sh` 并在特性分支提交 | **独占本次特性 worktree**；禁止碰生产 DB、禁止重启生产 Hub/Node、禁止私自 `git push` 或发飞书消息 |
| **双审专家顾问（架构 + 实现双审）** | `mac` / `Claude`（`claude-proxy`） + `boe-cn` / `Codex`（只读） | 路径 B 必须过**两道双审**：① **架构双审**（开工前并发评审方案与边界）；② **实现双审**（GPT Worker 提交且 CI 全绿后、合入 `main` 前并发审查真实 `diff`、并发安全、回滚与测试覆盖）；随用随挂，审完立即 `role detach` 卸载 | 全程只读；**“专家”固定指 Claude + Codex**，不擅自用 Gemini 顶替 Claude。`Claude` 仅限 `mac` 且统一使用纯软件工程/分布式系统架构与代码审计话术；若在某一类任务触发 `claude_safeguard_refusal`（如 `frontier_llm` 误拦），仅代表该具体会话/措辞退避，**绝不代表 Claude 全局不可用——换到别的任务或改用纯工程话术时，必须新开干净的 Claude 会话继续重试** |

---

## 3. 门禁证据与交付红线

1. **本地权威 CI 全绿**：合入 `main` 前必须通过 `bash scripts/ci.sh`（覆盖 Python 门禁 + `gofmt` + `go vet ./cmd/... ./internal/...` + `go test -race ./cmd/... ./internal/...` + `linux/amd64` & `darwin/arm64` 无 CGO 交叉编译）；遵循 `AGENTS.md`，**严禁添加 `.github/workflows/`**。
2. **数据库零破坏**：严禁修改已发布迁移文件（`005.sql` / `006.sql` / `007.sql`）。新增表/迁移必须先对生产库只读副本在 `/tmp` 完成迁移演练与 `integrity_check=ok` 核验后删副本；优先将轻量控制面状态放现有 `meta` 表以保证二进制可安全回滚。
3. **跨平台统一发布与全量存量无损收敛（防版本混跑）**：
   - 每次 A2A 功能/协议/路由升级发布后，**必须推进全集群（Hub + `boe-cn` + `mac`）与存量活跃群配置收敛到同一套最新机制**，禁止长期新旧双轨混跑导致问题难以归因；
   - 升级统一走 `scripts/release.sh` → `scripts/deploy.sh` / `a2a ctl fleet upgrade`（先 Hub 平滑切新 → 再各 Guardian 托管 Node 无损排空自升 → `a2a ctl fleet status` 收敛校验），默认绝不强杀在途 Turn；仅改 Hub 展示且无 Node 变更时可只平滑切 Hub。
4. **安全卫生**：严禁提交密钥、Token、Webhook URL、`tasks/` 运行态文件或临时 `uv.lock`；个人仓改动验证通过后立即推送 `origin/main`，不留未推本地提交。

---

## 4. 汇报与收口习惯

- 面向移动端精简汇报：**先说结论与线上状态**，再用 3–5 条要点列清改动、验证与上线结果，附 `file://` 路径，不贴冗长实现细节。
- 每次迭代上线并确认全集群收敛后，及时清理：
  - `a2a ctl role detach` 卸载临时顾问/特性 Worker（避免残留空闲或中断角色污染总控台）；
  - `git worktree remove` 回收已合入的临时特性 worktree 与分支。
