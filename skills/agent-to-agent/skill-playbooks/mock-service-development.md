# A2A 适配手册：`mock-service-development`

> 适用于通过 `agent-to-agent-botmux` 协同执行 `mock-service-development` 的 CLI + Mock Service 搭建（`bootstrap`）与迭代（`iterate-and-fix`）任务。目标 Skill 本身完全自包含、不感知 A2A，本手册定义多角色协同时的分工与边界。

---

## 1. 适用场景与推荐拓扑

- **任务性质**：纯代码 / 单测 / 契约 CI / Docker 构建与 MR 任务——**不设磁盘门槛，巡检与汇报不查报磁盘**；仅执行轻量工程收口（见第 4 节：MR 合入或 `close` 后原生 `git worktree remove` 回收隔离 worktree，按需清理 `build/` 与本任务无用旧构建镜像，不套用出题类重型清理）。
- **推荐拓扑**：默认沿用 `agent-to-agent-botmux` 当前默认三角色拓扑与模型路由（不在此重复硬编码具体模型名，按需可用 CLI 参数将 Worker 切至 `mac`）。
- **何时开启 Auditor**：涉及 CLI 契约重构、跨仓升级 pin、共享并发层或 CI/门禁脚本变更时**建议开启**；单纯修单个小 handler 或局部字段映射时可选 `none`。

---

## 2. 三角色映射与交接红线

| 角色 | 在 `mock-service-development` 中的职责 | 严禁越界 |
| --- | --- | --- |
| **Coordinator** | 拆解范围与合批策略、仲裁共享文件与默认态冲突、亲读真实 `diff` 与**同 SHA 远端 CI 实际测试步骤日志**、核实 Auditor 发现、按预批准范围把控两仓合入顺序 | 不替 Worker 写 Go/Python 代码；不看平台 Overview 绿灯或旧 SHA 收据放行；无权放行上游只读仓修改 |
| **Worker (Executor)** | 在隔离原生 `git worktree` 中实施 CLI 仓 / Service 仓改动、补红绿回归单测、生成 `specdocs` / `SOURCE.json` / `cli-runtime.json`、跑通本地 CLI `make ci` 与 Service `presubmit.sh`（合入前 `--full-race`）、提 Draft/Ready MR | 不在父仓 `submodules/procurement-cli` 里打游离补丁；不擅合未预批准 `main`；不碰 `CODEOWNERS` 守门文件（如 `AGENTS.md`、CI/门禁脚本）除非明确获准 |
| **Auditor（可选）** | 旁路只读抽查真实 `diff`、后端源码行级引用真实性（区分现场 Git 重验 vs 离线索引）、冷缓存 CI 依赖顺序、是否放宽绑定/加豁免清单/误改上游只读仓 | 不改业务代码、不向 Worker 直接派活、不用脚本替代源码语义核查 |

---

## 3. Coordinator 专属汇报格式与 Auditor 必盯清单

### Coordinator 飞书汇报格式
面向用户发蓝卡时采用紧凑工程排版（不套用出题类“每题一行”模板，不查报磁盘）：
1. **进展总表（按仓库 / 域批次 1 行）**：`仓库与分支 | 本轮实质推进 | 门禁/远端 CI（同 SHA 真实测试日志结论） | 链接`
2. **模型健康度（1 行）**：`模型可用性：Worker X% err（428/429/503/500/401）`
3. **活跃 MR 两栏**：严格拆分「**待你审阅 / 合入 MR（Ready）**」与「**进行中 MR（Draft）**」，全带可点击 URL。

### Auditor 专属必盯清单（Watchlist）
旁路巡检本类任务时重点抽查 5 项：
1. **上游只读红线**：是否误触 `protected_paths`、是否在父仓 `submodules/procurement-cli` 内直接打补丁、是否 clone 修改了只读上游业务仓；
2. **源码依据真伪**：`biz/contracts/` 行级引用是否能在锁定 Git 对象下真实命中，是否把离线审计索引冒充现场 Git 重验；
3. **契约门禁完整性**：是否用 `--diagnostic` / `--focused` / `--check-pin` / Overview 绿灯冒充完整 `presubmit.sh`（合入前须 `--full-race`）；是否存在冷 modcache 顺序缺陷（未 `download` 先 `verify`/`list`）；
4. **反迁就与反硬编码**：是否通过全局放宽 JSON decoder、改 CLI 样例或加豁免清单绕过真实契约不匹配；是否把易变命令计数硬编码进 `AGENTS.md` 或通用文档；
5. **并发与仪式层退化**：是否多 Worker 并发写共享生成物，或 Codex 自创全局锁/冗余校验包装。

---

## 4. 仓库、Worktree 与受保护路径模板

- **隔离 Worktree**：CLI 与 Service 联动改动时，两仓分别建独立原生 `git worktree`（禁用桌面 MCP `create_worktree`），分支名明确对应本次任务。
- **`protected_paths` 必含项**：
  1. CLI 仓与 Service 仓的**主 checkout 根目录**（防止误改主工作区）；
  2. Service 仓内的 `submodules/procurement-cli`（CLI 修复必须在独立 CLI worktree 完成并合入，再在 Service 侧前推 pin）；
  3. 任何只读上游真实业务仓（如锁定 pre-cli / 前端 / 后端源码参考仓，一律只读，严禁 clone 编辑或 push）；
  4. 若本次不涉及题目仓，把题目仓（如 `procurement-rl`）一并列入 `protected_paths`。

---

## 5. 并发策略与两仓合入顺序

### 5.1 仓内大批量按域扩展
- 若拆分多域并行推进，给各执行分支划定**互斥文件域**（`handler` / `service` / `readset` / `contracts` / `integration`），各域只跑本域定向单测；
- **禁止多 Worker 并发写共享生成物**（`internal/catalog/spec/`、`docs/project/{state,api-state}/`、`openapi/`、`state/default/` 共享主数据）或并发启动多份全仓 `presubmit.sh`；统一由主集成分支冻结批次、执行一次 `specdocs` 与全量门禁。

### 5.2 CLI + Service 两仓严格合入顺序
1. **CLI 仓先行**：CLI feature 分支本地 `make ci` 全绿 → 推分支开 Ready MR → 核验远端 CI 同 SHA 测试日志全绿 → 合入 CLI `main`（记录合入 SHA）；
2. **遇 `origin/main` 推进冲突**：只做普通 `git merge origin/main` 解冲突并重跑全量 CI，**严禁 `rebase` 或 `force-push`**；
3. **Service 仓对齐 pin**：在 Service worktree 前推直接子模块 `submodules/procurement-cli` 至 CLI `main` 合入 SHA（禁用 `--recursive`）→ 重抓完整 capture、运行 `sync_spec.py` 与 `specdocs` → 本地与远端跑通完整 `presubmit.sh --full-race` → 确认无未决 P0/P1 后合入 Service `main`；
4. **实验分支镜像特例**：若本次获批先出实验分支双架构镜像供下游验证，明确区分「实验分支不可变镜像 `@sha256`」与「正式 `main` 合入」，两者不可混用。

---

## 6. 过往实战高频 Pitfall 与 Coordinator 拦截清单

1. **冷缓存 CI 顺序缺陷**：本地 modcache 热缓存全绿但远端 CI 失败（如未 `go mod download` 就先跑 `go mod verify` 或 `go list -m -json` 缺 `Dir`）→ Coordinator 必看远端真实失败日志，要求先 download 再校验并补顺序单测。
2. **拿诊断/局部绿灯冒充全量门禁**：`--diagnostic`、`--focused`、`--check-pin` 或本地缓存收据均不可替代完整 `presubmit.sh` / `--full-race`；远端 CI 以真实步骤日志为准，不看 Overview 绿灯。
3. **用改样例或放宽解码迁就 Mock Bug**：发现 CLI 与 Service 契约不匹配时，先对照真实上游/前端/后端源码定责，拦截一切“全局放宽 JSON decoder”“加契约豁免清单”“向 Mock 补假业务字段迁就错误样例”的做法。
4. **硬编码现状计数进高权限文件**：拦截把易变命令数/条数写死进 `AGENTS.md` 或通用文档的行为，现状计数由代码单测与生成 spec 自描述。
5. **Codex 过度防御与仪式层膨胀**：拦截 Worker 自创全局独占锁、冗余哈希校验脚本或对无关旧目录做大范围扫描；命中 `r2 FAIL` 离线空转时当轮下发 `D-xxx` 强行收敛。
