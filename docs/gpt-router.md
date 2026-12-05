# GPT 动态模型来源路由

`internal/gptrouter` 是 Node 内嵌的进程级 HTTP 路由器，不是新 Hub、守护进程或飞书监听。每个 Node 进程共享一个 ModelHub 并发预算，覆盖所有接入的 Turn 及其 Codex 内部子 Agent；不同 Node 的预算独立。

## 启用与配置

- Codex Turn 的 `Agent.Provider=auto`，或直接收到未指定 provider 的 Turn 时，Node 首次按需读取 `$CODEX_HOME/config.toml`（默认 `~/.codex/config.toml`）。两段 `[model_providers.model_hub]` 与 `[model_providers.ferry]` 均加载成功才启用；缺失、凭据失败或配置无效时不阻止原有节点运行，`auto` 不传给 Codex，回退到 Codex 自身默认 provider。
- 显式 `provider=ferry` / `model_hub` 仍直连，不受自适应限流影响。既有 Agent 不会被修改；新挂载且未显式指定 `--provider` 的 Codex Worker 默认采用 `provider=auto`（`model=gpt-6-astra`），自动接入动态路由；如需固定来源可显式指定 `--provider model_hub` 或 `--provider ferry`。
- 上游读取 `base_url`、`http_headers`、`env_http_headers`；凭据优先级为 `env_key` → `auth.env_key` / `auth.env` → `auth.token_file` / `auth.file` → `auth.command` + `auth.args` → 已配置的认证 Header。相对 token 文件路径基于 config 所在目录，支持 `~/`。命令不隐式经过 shell，超时 5s、输出上限 64KiB，错误不携带命令、输出或凭据。配置及凭据按 Node 进程首次启用时读取，轮换后须经授权重启 Node。
- TOML 使用 `github.com/pelletier/go-toml/v2` 解析，不自行实现不完整的 TOML 子集；无 CGO、无额外运行进程。

可在 Codex 配置中增加独立可选段（不要把真实凭据提交到仓库）：

```toml
[a2a_gpt_router]
max_inflight = 5
first_byte_timeout = "25s"
cooldown = "120s"
sticky_cooldown = "3m"
ramp_clean_count = 3
```

Go `Config` 同样可以直接指定上游、参数、`Now` 时钟和 `OnMetric` 回调。零值采用默认值，负数无效；TOML 时长必须为正。全局熔断冷却上限 15 分钟，Turn 级 `StickyCooldown` 默认 3 分钟、上限 12 分钟，测试可配置更短窗口。

## 请求路径与安全

1. 只绑定 `127.0.0.1:0`，生成进程随机 256-bit Bearer Token。每个 Turn 使用 `/t/<turn_id>/v1`；只接受带正确认证的 POST，请求体上限 32MiB，必须为 JSON 对象。
2. Node 给 `model.Start` 注入 `RouterBaseURL` / `RouterToken`，两字段均 `json:"-"`，不进入 WS、SQLite、journal 或结果 outbox。Runner 以 `-c model_provider=a2a_gpt` 等配置覆盖 provider，将 key 仅放入 `A2A_GPT_ROUTER_KEY` 环境变量，不放命令行。resume 使用相同机制；子 Agent 继承同一地址与 Turn 关联。非路由 CLI 不继承残留的 router key。
3. 上游请求保留 JSON 各字段（包括大整数、`store`、`previous_response_id` 与输入内容），仅重写 `model`：ModelHub 为 `gpt-6-astra`，Ferry 为 `ferry-gpt-6-astra-ap`。本地认证不会转发，使用各上游独立凭据；禁止跟随 HTTP 重定向。`responses/compact`（远程上下文压缩端点，仅 Ferry 支持）直接走 Ferry（`reason=compact_fallback`），不消耗 ModelHub 错误分母，也不把当前 Turn 锁死到 Ferry，后续正常 `/responses` 请求继续优先走 ModelHub。ModelHub 不支持的 `/responses/compact`（或 `*/compact`）端点直接走 Ferry（`reason=compact_fallback`），不计入主站失败，也不触发该 Turn 的 Ferry 粘滞锁定。
4. 在提交下游 Headers 前，最多预读 64KiB 诊断前缀：SSE 以首个完整事件为界，非流式 JSON 以响应结束或上限为界。首字节超时覆盖连接、响应 Headers 和此前缀；开始流式转发后撤销超时，每个读取块立即 Flush，不缓存整个 SSE。超时同样约束 Ferry 的响应前缀，但 Ferry 失败不重试。
5. ModelHub 的传输错误、429、5xx、前缀错误/排队/公平份额/限流或首字节超时，先释放主站槽位、更新状态并报告主站失败，再立即在 Ferry 重放一次。**只要 Headers 或任何字节已交给调用者，就绝不 failover**；之后发生错误仅统计，截断流中止下游连接，不能伪装正常 EOF。
6. 这是无输出重复的传输边界，不是对任意上游业务操作的 exactly-once 承诺：超时无法证明上游未进行推理或计费。跨源切换依赖已验证的 Codex 无状态 Responses 调用（`store=false`、`previous_response_id=null`），不应把它当作任意有副作用 API 的重试网关。

- **同任务 ModelHub 并发上限单调递减**：每个任务（`room_id`）首次在 ModelHub 触发 PTU 限流熔断后，其在该任务生命周期内的 ModelHub 最大 Worker 并发数永久 `-1`（例如原本 4 路 → 限流后最高只能回到 3 路、第 4 路留在 Ferry；再次限流 → 2 → 1 → 0，降到 0 后该任务永久留在 Ferry，绝不反弹冲回旧上限）。
- **跨源加密推理历史 400 自动切回 Ferry**：若某会话在 Ferry 产生了带签名的 `rs_*` 加密推理项，重启或回切打到 ModelHub 收到 HTTP 400（`encrypted content` 解密失败或 `Item with id 'rs_...' not found`）时，不计入主站故障，立刻透明 failover 到 Ferry 并锁回 Ferry。
- **保守迟滞回切（Ferry → ModelHub）**：Turn 因溢出、熔断或预吐流 failover 切到 Ferry 后，按 `turn_id` 记录冷却期限和回切失败次数。初始 3 分钟内的后续 ReAct 请求固定走 Ferry（`reason=sticky_ferry`），不随瞬时空闲抖动。
- 仅当 Turn 冷却到期、全局熔断器为 `closed` 且 `InFlightModelHub < EffectiveLimit` 时，放行该 Turn **一条** `reason=primary_return` 请求；该请求未结算时，同 Turn 其他请求仍走 Ferry。`open` / `half_open` 不允许此回切，原有全局探针逻辑不变。
- 回切成功清除 Turn 锁定，恢复 ModelHub 优先；回切失败（包括已吐流后失败）按 `3m → 6m → 12m` 退避，上限 12m，`finish` 后紧接的 failover 不重复加倍。主动取消只释放回切占位、不算失败；Turn 结束释放锁定。新 Turn 仍在 ModelHub 有空闲容量且未熔断时优先使用 ModelHub。

## AIMD 与熔断

| 状态 / 事件 | 行为 |
| --- | --- |
| `closed` | 主站在途数小于 `effectiveLimit` 才接入，其余立即 `overflow` 至 Ferry；初始上限 K=5 |
| 单次拥塞 | `effectiveLimit=max(1,effectiveLimit/2)`，例如 `5→2→1`，清零干净计数 |
| 集中拥塞 | 60s 内 3 次 queue，或 30s 内 2 次 429/503/fair_share（PTU 限流错误），或 60s 内 2 次超时/超慢（含单次 >90s 次级限流错误），进入 `open`、有效限额置 0 |
| `open` 冷却中 | 全部直接 Ferry，reason=`breaker_open`；首轮 120s，后续失败探针重开时 240s、480s、900s，上限 15m |
| 冷却到期 | 按请求驱动进入 `half_open`，仅一条 ModelHub 探针；并发请求 `overflow` 至 Ferry，不主动发模型探测请求 |
| 探针失败 / 成功 | 失败重新熔断；成功 `closed`、限额 1，清零重复熔断与滚动拥塞历史 |
| 干净恢复 | 连续 3 次主站干净完成，且距上次加量/拥塞/探针恢复至少 15s，限额仅 `+1`，直至 K |

已发出的请求不被熔断强杀，仍占槽至结束；旧代际请求的迟到成功不能关闭新熔断或帮助加量。主动取消只释放槽位，不减半、不判为模型错误；取消的探针允许后续请求重新探测。任何时刻都不突破硬上限 K。Ferry 的结果不影响 ModelHub 状态。

## 指标与生命周期

- `OnMetric(turnID, provider, modelName, ok, tags, at)` 每次上游 HTTP 尝试完成恰好调用一次；主站失败 + Ferry 成功就是两条来源独立的请求结果。未完成时主动取消仍标记 `Cancelled`，不计入模型错误分母。如果成功结束事件已写给客户端，Codex 随即断开连接仍计为成功，不丢失成功样本，也不阻断并发恢复和回切 ModelHub。
- 正常响应只检查结构化 error/status/SSE 诊断字段，不扫描正常模型输出、工具参数或工具正文；支持分块、CRLF 与多行 SSE。超过 64KiB 的诊断负载仍跳过解析，但保留 `event: response.completed` 表示的正常结束，不增大缓存。
- HTTP 非 2xx 在原首字节超时内最多读 4096 字节错误正文，纯文本和 JSON 都可识别已确认的 fair-share、排队、限额与超时提示，429 仍计限额。日志只附来源、状态码、重试时间、请求编号和前 256 字节错误摘要；不回退时向调用方保留最多 512 字节摘要及 `Retry-After`，不再吞掉真实原因。成功请求超过 60 秒只记一次等待/总耗时提醒，不计错误、不改变回退规则；不记录请求内容或凭据。
- 自动路由默认从 ModelHub 起步，卡片始终只按实际来源显示 `ModelHub GPT (gpt-6-astra)` 或 `Ferry-GPT (gpt-6-astra)`，不再显示策略类占位标签。
- Node 在现有内存 health buffer 内原子累加为 `(node,run_epoch,turn_id,runner,provider,model,minute)` 累积桶，复用现有 HealthReport/ACK/重连重放及 `model_request_metrics_1m` 的 MAX 幂等合并。路由 Codex Turn 禁用 Runner 的估算请求计数，避免一条请求既按真实上游计数又按 CLI 输出计数；非路由 Codex、agy、Claude 行为不变。
- `Server.Status()` / `Node.RouterStatus()` 提供无密钥快照：`state`、`max_inflight`、`effective_limit`、`inflight_model_hub`、`inflight_ferry`、`cooldown_until`、`total_primary`、`total_overflow`、`total_failover`、`last_event`。`total_primary` 含探针；`total_overflow` 不含 breaker-open 与失败重放，后者单列 `total_failover`。
- Node Shutdown 取消 Turn 并等待 Runner 收尾后关闭监听。Hub 断连不关闭 Router，也不杀在途请求。所有自适应状态仅驻内存，Node 重启重新从 K 开始；本次不增加持久状态、控制接口或 schema migration，不修改 `005.sql` / `006.sql` / `007.sql`。

## 离线验收

`go test -race ./internal/gptrouter ./internal/node ./internal/runner ./internal/model` 覆盖固定时钟熔断/指数退避/加法恢复、Turn 级回切冷却/单请求探测/失败退避与 HTTP 来源指标、并发 K=5、首字节超时、取消、单次 fallback、流后禁止重试、分块诊断、配置认证、resume、子进程继承、运行态保密、分钟累积桶与临时 SQLite 重放。完整门禁仍为 `bash scripts/ci.sh`。测试不需要真实模型、生产数据库、Hub/Node 或飞书；配置修改不代表获准上线。
