# 第二轮 Peer Review 修复记录（SDK 重试 / 预留利用率 / capture / 热点锁 / Loop Guard）

> 日期：2026-12-19。对象：另一位 Agent 对 RunLedger 文档的 5 条评审意见。  
> 结论：**5 条都成立或部分成立，均已处理；其中 4 条进入 Core v1，1 条（Agent 味）用最小版 Runaway Loop Signal 补进 Core v1，进阶能力留 v1.1。**

## 0. 评审意见与处理总览

| # | 评审意见 | 判断 | 处理 |
|---|---|---|---|
| 1 | HTTP 409 被 OpenAI SDK 自动重试 | **完全成立，严重** | 新增 `x-should-retry` 契约：所有终态 409 强制 `false`，`step_in_progress` 用 `true` + 短 `Retry-After`；新增 C10b 用真实 SDK 验证（语言切换后主测 OpenAI Java SDK，Python/TS 作为跨语言对照） |
| 2 | 保守预留在长上下文/高缓存命中下虚高 | **成立**（评审给的“14×”略高，按统一价格示例约 7.5×） | ADR 量化；默认输出上限 2048 / 策略上限 8192；Core v1 支持 opt-in `allow_output_clamp` + 显式响应头；Run 摘要暴露 `reserve_breakdown`；新增 C1b |
| 3 | capture 大字段写进 OLTP、孤儿流放大内存 | **成立** | 默认 capture ≤1 MiB、硬上限 4 MiB；per-replica 捕获内存预算；**capture 独立连接池/短事务，绝不进结算事务**；`detached_stream_limit` 限制断连孤儿流；新增 C6/C6b |
| 4 | 无限额 Tenant 行热锁 + Run 锁内重算价格 | **成立** | `limit_micros IS NULL` 的 Project/Tenant 跳过热路径预留/加锁/ledger；只对有上限账户同步记账；Run 锁内重算限定为 O(1) 内存价格快照，不查 DB/不 tokenize；热点基准加入计划 |
| 5 | 后端味足、Agent 味偏淡 | **成立（部分）** | Core v1 新增最小 **Runaway Loop Signal**（FR-18）：从流式 tool_calls 提取 HMAC 指纹，在 Run 窗口内检测精确重复，默认 `warn`、`block` opt-in；零新中间件；进阶（错误风暴/无进展/工具结果）留 v1.1 |

## 1. 为什么 409 问题必须修

OpenAI 官方 Python SDK 的 `_should_retry` 逻辑明确把 `408/409/429/>=500` 视为可重试，并优先读取 `x-should-retry` 响应头；TypeScript SDK 同样实现 `x-should-retry`。([openai-python `_base_client.py`](https://raw.githubusercontent.com/openai/openai-python/main/src/openai/_base_client.py)、[openai-node `client.ts`](https://raw.githubusercontent.com/openai/openai-node/master/src/client.ts))

因此此前设计把所有终态冲突映射为 `409`，即使正文写了“不要重试”，SDK 仍会重发 2–3 次。修复后：

- 终态 409（`idempotency_key_reuse`、`step_terminal_no_retry`、`step_already_succeeded`、`run_cancelled`、`max_steps_exceeded`、`run_loop_detected` 等）→ `x-should-retry: false`；
- `step_in_progress` → `x-should-retry: true` + 短 `Retry-After`；
- 402/400/422/401/403 默认不重试；
- `x-should-retry` 不是 HTTP 标准，其他 SDK 可能忽略；README 仍需错误码分类说明；
- C10b 必须同时测“带 `false` 只请求一次”和“无该头的 409 会被 SDK 重试”的对照，避免 mock 写错造成假阳性。

## 2. 预留放大的量化与处理

按 `/M` 单价示例（80K 输入、90% 缓存读、非缓存/写 $3.75、缓存读 $0.30、输出 $15、`max_tokens=8192`、实际输出 300）：

- 保守预留：`80,000×$3.75/M + 8,192×$15/M = $0.300 + $0.12288 = $0.42288`；
- 实际（72K 缓存读、8K 未缓存）：`$0.0216 + $0.030 + $0.0045 = $0.0561`；
- 预留约为实际的 **7.5×**（若实际输出更短、缓存占比更高会更大；评审的 14× 来自其特定单价/实际花费口径，方向正确）。

这是“硬上限”的固有代价，不能靠悄悄按缓存命中/实际输出预留来消除。处理方式是：

1. 默认 `default_max_output_tokens=2048`、`max_output_tokens_cap=8192`，拒绝“不传就按模型最大值”；
2. Core v1 支持 **opt-in `allow_output_clamp`**：预留失败但余额足够 `min_output_tokens` 时，在同一事务内降到可负担的最大输出并注入上游，响应头 `X-RunLedger-Output-Clamped: true`、`X-RunLedger-Effective-Max-Output: N`；默认关闭，不静默降低质量；
3. 暴露 `reserved_micros`/`reserve_breakdown`，编排器据此设置 Run 上限；
4. 不完整 usage 暂估在 clamp 开启时也会更小；正常路径靠默认 capture + 断连 continue 拿到终态 usage；
5. P1 再评估供应商对账或显式软上限模式，Core 不承诺。

## 3. capture 与孤儿流的边界

- `capture_max_bytes` 默认 1 MiB、硬上限 4 MiB；超限即停止缓冲，只标记不可回放；
- 每副本 capture 内存预算（示例 256 MiB）用加权信号量控制；拿不到预算则跳过该 Step 的 capture（`capture_skipped_total`），转发/结算不受影响；
- capture 用**独立 DB 连接池/短事务**（示例 500ms 超时），不进入结算事务，避免大 `BYTEA` 的 TOAST/WAL/持锁拖慢 `budget_accounts`；推荐顺序：结算提交 → capture best-effort 写入 → 发 `[DONE]`；
- `detached_stream_limit`（示例 32/副本）限制客户端断开后继续运行的孤儿流；额度满时取消上游并按不完整 usage 保守暂估（`detached_stream_rejected_total`）；
- capture 失败/超时不影响结算与成功终态，只让之后同 key 重试返回 `409 step_already_succeeded`；测试 C6/C6b。

## 4. 热锁与事务内重算

- 账户层面：`limit_micros IS NULL` 的 Project/Tenant **不参与热路径同步预留/加锁/ledger**；Run 账户必有上限，始终参与；无上限层级的报表从 Run 级账本/遥测去重汇总。
- 带限额的 Tenant 行仍是跨 Run 全局热点，基准必须单独测“单租户设限额 + 多 Run 并发” vs “无限额跳过热锁”的对照；扩展路径仍是租户分片/账户租约，不在 v1 引入 Redis 双写。
- 新 Step 准入在 Run 行锁内若发现并发 pin 不同：只允许用**已缓存的价格快照 + 事务前算好的 token 上界**做 O(1) 内存重算；不查 DB、不重新 tokenize、不访问网络；缓存失效则回滚后锁外重试。clamp 路径用“锁定账户余额 → 算可负担输出 → 精确更新”，非 clamp 路径保持条件 `UPDATE reserve-if-fits`。

## 5. Agent 味：Core v1 的最小 Loop Guard

新增 FR-18（§6.10）：

- 仅从**成功完成**的 Step 的流式 `tool_calls` 提取 `(name, canonical_args)` 的 HMAC-SHA256 指纹，不存原始参数；`run_tool_fingerprints` 随结算事务写入（小行，不是 capture 大字段），成功终态前可见；
- **检测在 Step t 的结算事务中完成**（该事务已持有 Run 行锁）：写入 `run_tool_fingerprints` 后统计最近 `window=8` 条；若最新指纹出现 ≥ `threshold=3` 次，写 `loop_suspected` 事件并置 `runs.loop_suspected_at`；`block` 模式同一事务再置 `runs.loop_blocked_at`；
- **Step t 已经完成，照常结算/回放，不被拒绝**；阻断发生在 **Step t+1** 的准入/重试：新 Step 事务 `UPDATE runs ... AND loop_blocked_at IS NULL` 0 行 → `409 run_loop_detected` + `x-should-retry:false`，不创建 Step/Attempt、不扣预算、不派发；已成功 Step 的 capture 回放不受影响；
- `warn`（默认）：不置 `loop_blocked_at`；Step t+1 正常准入 + `X-RunLedger-Loop-Signal` 响应头 + `run_events(loop_suspected)`；
- 明确边界：只抓精确重复；抓不住每轮上下文增长的语义循环、也看不到工具结果；合法轮询可能误报；不替代预算/步数/截止时间；工具错误风暴/无进展/工具结果检查留 v1.1；
- 测试 C11b（跨步置位、Step t 成功、Step t+1 warn/block、参数不同/窗口淘汰/失败 Step 不计/不存原文/回放不受阻断）。

## 6. 更新文件

- [docs/02-first-principles-and-design.md](02-first-principles-and-design.md)：FR-02/05/10/14/18、§6.2.1 ADR、§6.2.2 热锁、§6.3 capture、§6.4.4 孤儿流、§6.9 错误表、§6.10 Loop Guard、C1b/C6b/C10b/C11b、风险/面试
- [README.md](../README.md)：摘要、不变量、下一步
- [docs/03-alternative-proposal-review.md](03-alternative-proposal-review.md)：把最小 Loop Guard 提升进 Core v1 并保留进阶版 v1.1
- [docs/sources.md](sources.md)：OpenAI SDK 源码证据、补充核查

## 7. M0 已拍板 / 仍需校准的问题

以下已在 `docs/adr/` 与 `migrations/0001_init.sql` 中定稿：

1. `capture` 默认开启（可显式关闭），1 MiB 默认 / 4 MiB 硬上限、per-replica 内存预算、独立连接池；若未来改为隐私优先默认关闭，只需改默认值并在 README 保留“无回放只能 409”说明（ADR-0004）。
2. 无上限账户 epoch / Run 绑定规则（ADR-0002）：tracked 模式不可原地切换，关闭旧 epoch + 新建；旧 Run 保持旧绑定；DDL 触发器强制。
3. Loop Guard 跨步阻断时序（ADR-0008）：Step t 结算时置位，Step t+1 在准入/重试前 409；Step t 本身成功结算；capture 回放不受阻断。
4. SDK 重试契约（ADR-0007）：终态 409 `x-should-retry:false`；`step_in_progress` `true` + 短 `Retry-After`。
5. 初始 schema 17 张表、索引、状态 CHECK、append-only/immutability 触发器已落盘；**已在 PostgreSQL 16.16 容器上以单事务应用成功，并通过 10 项负向冒烟（2026-12-19）**，详见 [docs/05-environment.md](05-environment.md)。

仍需实现后校准：

- `detached_stream_limit`、capture memory budget、`max_output_tokens` 默认值需以基准/真实成本调参。
- Loop Guard 的 `block` 是否会误伤轮询型 Agent，需要真实 Agent 轨迹评估（默认 `warn`）。
- `run_tool_fingerprints` 的保留/清理策略（建议与 Run 同期或 24h）需在实现中定稿。
- 非 OpenAI SDK 可能忽略 `x-should-retry`，README 需保留错误码分类说明。
- 性能/预留数字是算式或目标，需由实现后的基准验证；不得当作实测结果。

## 8. 后续变更：运行时切换为 Java

用户确认主栈为 Java 后，设计/ADR/README 的运行时由 Go 切换为 **Java 25 LTS + Spring Boot 4.2.x + 虚拟线程 + 原生 Servlet 延迟提交 + JdbcClient/Flyway + OkHttp**，详见 [ADR-0011](adr/0011-java-runtime-and-web-stack.md)。账本、锁序、DDL 与协议契约不变；C10b 主测 SDK 改为 OpenAI Java SDK（5.x），Python/TS 保留为可选跨语言对照。注意纠正一条旧建议：JDK 24+ 已移除 `-XX:+ZGenerational`，在 JDK 25 上只用 `-XX:+UseZGC`；JDK 21 仍存在 synchronized 虚拟线程 pinning。
