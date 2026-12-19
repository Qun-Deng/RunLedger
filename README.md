# RunLedger：面向 Agent Run 的 AI Gateway

> 为 **[后端 + Agent]** 求职方向做的深度调研 + 第一性原理项目设计。  
> 调研截止：2026-12-19 · 设计版本：v1.1（Java 25 / Spring Boot 4.2 运行时；暂定项目代号 RunLedger）

## 先看结论

**现有 AI Gateway 的竞争焦点**已经从“统一接入多少家模型”转移到“云原生流量治理”和“Agent 协议（MCP/A2A）连接”。这两层都已经有高星或强背书项目（LiteLLM、Bifrost、Agent Router、agentgateway、ContextForge 等）。再做一个“多提供商代理克隆”既没有差异化，也难以由一个人做出深度。

**真正的缺口在请求生命周期的缝隙里**：

- 预算多是“读后扣/响应后计费”，并发和流式请求可能穿过上限（[LiteLLM #34732](https://github.com/BerriAI/litellm/issues/34732) 仍开放；[Agent Router 文档](https://theagentrouter.ai/docs/capabilities/traffic/usage-based-ratelimiting/) 明确已放行流可超出限额）。
- 流式请求首段语义输出后失败时，多数网关只能截断；配置 fallback 时，独立源码审计（固定 commit）发现 LiteLLM 会用另一个模型“续写”，并非真正恢复，且会重复计费输入、拼接两个模型的输出。
- 推理请求缺少可供网关依赖的 provider 幂等保证（截至调研未发现 OpenAI/Anthropic 推理 API 提供，SDK 也不发送）；Agent 重试、网关 failover、超时都可能产生第二次真实生成与账单。
- Agent 长上下文反复重发前缀，但每请求的“最便宜模型”路由会击穿 prompt cache、改变模型行为，且难以审计。

**推荐项目**：**RunLedger** —— 一个 OpenAI 兼容入口、以 **Agent Run** 为治理单元的 correctness-first AI Gateway：

1. **并发安全的 Run 级硬预算**：**Java 25 LTS + Spring Boot 4.2.x（虚拟线程）+ PostgreSQL 单一服务**；单事务对**有上限**的 Tenant/Project/Run 账户做 `reserve-if-fits` + 逐账户 append-only 账本（无上限层级跳过热路径锁）；保守预留 + 真实结算 + 终态 usage 不完整时按预留上限暂估；默认输出上限 2048/opt-in clamp 缓解长上下文预留放大；租约 + `unknown_hold` + 幂等 `resolve_unknown`；不依赖 Redis 双写。
2. **流式语义提交点**：首段语义输出前不向客户端发 200/内容，可透明 failover；提交后不换模型、不伪造成功终态；无终态 usage 的中断不做乐观释放；同时诚实说明“无终态 EOF 需要客户端校验”的兼容性边界。
3. **强制 Step 幂等 + capture 回放 + Attempt 账本**：受治理调用必须带 `Idempotency-Key`；同 key 不重复生成（在途/已成功/可能已生成终态不再派发；只有确认未生成、未计费的瞬态失败可原子重试）；受治理 Run 默认开启加密/短 TTL 的 capture，同 key 可回放已成功结果（可显式关闭）；客户端断连不取消已派发 Step，避免结果丢失后重复生成；每次上游派发独立结算。
4. **Run 级路由固定与缓存亲和**：首次派发前在准入事务中固定 route/cache domain（并行 fan-out 首步也共享同一 pin）；显式回退才可能改变 pin，并记录缓存亲和破坏与旧 route 在途例外；工具 schema 变化（含重排）可观测。
5. **轻量 Agent 行为信号（Runaway Loop Signal）**：复用已解析的流式 `tool_calls`，对 Run 内重复的 `(tool_name, canonical_args)` HMAC 指纹发 `warn`（默认）或按显式策略 `block`；零新中间件。**它是启发式，不替代预算/步数/截止时间**。
6. **信任边界**：编排器持有 `runs:create`，Agent 只拿 run-scoped key；Project/Tenant 上限与 Run 创建策略兜底，防止“新开一个 Run”绕过预算。
7. **可验证的深度**：不变量测试、并发/崩溃注入、SSE fuzz、协议差分、真实 OpenAI SDK 重试契约、故障注入与可复现基准；拒绝 semantic cache、自动降级、MCP 代理等高风险/低差异化功能。**Core v1 聚焦 OpenAI Chat profile；Anthropic 跨协议转换放在 v1.1。**

> 真实工期：Core v1 约 **6–8 周兼职 / 3–4 周全职**；v1.1 再加 2–3 周。范围以设计文档 §4.4 为唯一权威，且设置了“C1–C5/C8/C12 未通过前不扩围”的 stop line。

## 文档导航

| 文档 | 内容 | 适合什么时候读 |
|---|---|---|
| [docs/01-landscape-research.md](docs/01-landscape-research.md) | 成熟高星项目深读、冷门高质量项目、横向对比、六个系统性缺口、商品化 vs 稀缺 | 想了解“别人做到哪、为什么选这个楔子” |
| [docs/02-first-principles-and-design.md](docs/02-first-principles-and-design.md) | 第一性原理推导、定位与场景、PRD、架构、账本/流式/幂等/路由机制、验证计划、里程碑、风险、面试表达 | 要直接落地项目 |
| [docs/03-alternative-proposal-review.md](docs/03-alternative-proposal-review.md) | 对另一份“LLM + MCP 双平面 / 4–6 周”方案的逐项事实核查、架构评审、可吸收点与合并建议 | 想比较不同 Agent 的方案、决定 v1.1 方向 |
| [docs/04-review-fixes.md](docs/04-review-fixes.md) | 第二轮 Peer Review 的 5 条意见核查与修复记录：SDK 409 重试、预留放大、capture/孤儿流、热点锁、Loop Guard | 想知道本轮改了什么、为什么改、还留了哪些 ADR 决策 |
| [docs/05-environment.md](docs/05-environment.md) | **本地开发环境（已配置并验证）**：JDK 25、Maven Wrapper、Docker Desktop、PostgreSQL 16 容器、M0 schema 实跑与负向冒烟、常用命令 | 开工前/环境排障 |
| [docs/adr/README.md](docs/adr/README.md) | **M0 ADR 索引（0001–0011）**：账本/锁序、账户 epoch、提交点、幂等/capture、unknown/租约、Run pin、SDK 重试、Loop Guard、trust model、输出上限/clamp、**Java 25/Spring Boot 4.2 运行时** | 开工前核对实现契约 |
| [migrations/0001_init.sql](migrations/0001_init.sql) | **M0 Core v1 初始 Postgres DDL**：17 张表、索引、CHECK、append-only/immutability 触发器；M1 时纳入 Flyway `V1__init.sql` | M1 前先在有 PostgreSQL 的环境执行验证 |
| [docs/sources.md](docs/sources.md) | 一手/二手来源清单、版本锚点、补充核查、证据限制 | 核对事实与引用 |

## 与其他 Agent 方案的关系（摘要）

另一份方案在 **Agent/MCP 问题意识**上很强：工具膨胀、工具投毒、Confused Deputy、渐进式工具发现、Schema Pinning、失控循环、影子流量与可回放评估，都是真实痛点；其中 **vLLM Semantic Router、Katanemo Plano、Tuskira ai-agent-gateway** 也是本次调研漏掉的有效补充。

但它有四个不能直接照搬的问题：

1. **事实时效**：MCP 2026-07-28 已无状态化，以 `Mcp-Session-Id` / Encrypted Session ID 为中心的“有状态 MCP”已不是 2026 之后的主假设；TensorZero 已归档，Grafbase Nexus 约 9 个月无更新，RouteLLM 2024-08 后无更新，SGLang Router 不是独立仓库，Agent Router 早已不叫 Envoy AI Gateway。
2. **账本安全**：Redis Lua + TTL + 本地 Tokenizer 兜底无法覆盖“TTL 到期但上游仍在生成”“缺 usage 时低估实际用量”“崩溃后未知结果”等场景；RunLedger 的 Postgres 逐账户账本 + 租约/`unknown_hold` + 不完整 usage 按预留上限暂估更可证明。
3. **范围失控**：4–6 周内同时做 LLM 数据面、MCP 联邦、CEL、BM25、Redis/PG/ClickHouse、Shadow/Replay 与 Dashboard 不现实；先把 RunLedger Core v1 做硬，再选一个 MCP/Agent 深点做 v1.1。
4. **若干安全表述过强**：`readOnlyHint` 不能作为可信只读证明；CEL 正则不是 SQL 安全边界；Schema Pinning 需要版本/审批；渐进式 Tool Search 需要客户端显式开关；LLM 输出没有 bit-for-bit“确定性回放”。

**合并建议**：保留 RunLedger Core v1（6–8 周兼职，OpenAI Chat profile + 账本/幂等/流式/trust model + 轻量 Runaway Loop Signal）；v1.1 再吸收 **MCP 治理 sidecar（Schema Pinning + 审批 + 逐工具授权）、进阶 Loop Guard（工具错误风暴/无进展）、自托管前缀亲和、异步遥测**；Shadow/Tool-Mock Replay 放 R&D。详细对照见 [docs/03](docs/03-alternative-proposal-review.md)。

## 关键调研数据（2026-12-19 GitHub API 快照）

| 项目 | Stars | 许可证 | 一句话判断 |
|---|---:|---|---|
| LiteLLM | 65.3k | Other（核心 MIT + 企业目录，需核对） | 生态最广；会话预算并发缺口仍开放（#34732） |
| new-api | 53.7k | AGPL-3.0 | 分发/计费枢纽；计费语义是深水区 |
| Kong | 44.5k | Apache-2.0 | 传统 API 网关；高级 AI 能力大量在企业版 |
| one-api | 37.6k | MIT | 2026-01 后无提交；分发元老 |
| APISIX | 17.5k | Apache-2.0 | 云原生 API 网关 + AI 插件 |
| Portkey Gateway | 13.5k | MIT | 开源数据面 + 商业控制面 |
| TensorZero | 11.7k | Apache-2.0 | **已归档**；平台型项目风险提示 |
| Bifrost | 10.5k | Apache-2.0 | 高性能 Go 网关；显式插件顺序值得学 |
| Higress | 10.0k | Apache-2.0 | AI 原生插件全；顺序/原子性有真实缺陷 |
| agentgateway | 6.9k | Apache-2.0 | Rust；LLM + MCP + A2A + 推理路由；AAIF |
| IBM ContextForge | 5.0k | Apache-2.0 | MCP/A2A 联邦与注册；与 LLM 网关互补 |
| llm-d | 5.5k | Apache-2.0 | K8s 推理调度/前缀缓存路由；不是 API 网关 |
| Agent Router（原 Envoy AI Gateway） | 2.5k | Apache-2.0 | Envoy 派 Agent 网关；响应后计费，无 Run 硬预留 |
| Lunar MCPX | 0.5k | MIT 文件（边界需核对） | MCP 治理/安全；开源与商业边界需核对 |
| ToolHive | 2.4k | Apache-2.0 | MCP Server 运行隔离与 Cedar/OIDC 策略 |
| Pomerium | 5.1k | Apache-2.0 | 零信任代理；MCP 工具级访问控制 |
| aimux | 0.3k | MIT | 极新 Rust 统一接入层；说明 provider 归一化在商品化 |

> 详细分析、冷门项目的架构/取舍、以及带引用的证据见调研文档。星数只是入口，正文的结论主要基于架构、源码审计与公开 issue。

## 设计核心不变量（TL;DR）

- **I1 准入不超支**：任意新 admission/retry 认领都满足任一**有上限**账户的 `spent + reserved + unknown_held + r ≤ limit`（固定顺序 Tenant → Project → Run，同一个 Postgres 事务条件更新；`limit_micros IS NULL` 的层级跳过热路径锁，不参与同步账本）。
- **I2 逐账户结算守恒**：每个**参与预留的有上限**账户每次状态转换各有一条 ledger 条目（无上限层级跳过）；实际大于预留时记录 overshoot 并阻断后续 admission；无终态 usage 合同时按预留上限保守暂估，不乐观释放；普通结算与 `resolve_unknown` 互斥、幂等。
- **I3 不丢账/不重复入账**：活跃 Attempt 有租约；崩溃/歧义失败 → `unknown_hold`，租约过期由 Sweeper 接管，到 `resolve_after` 后 `resolve_unknown` 按预留上限入账；迟到 usage 不能重复结算；逐账户账本可重建。
- **I4 提交点不可回退**：v1 OpenAI Chat profile 的首段语义输出决定提交（role-only/空内容块仍在 prelude）；提交前可透明 failover，提交后只发流内错误对象、不换模型、不发 `[DONE]`；Anthropic 为 v1.1。网关崩溃时以无终态 EOF 结束，客户端需做终态校验。
- **I5 Step 幂等**：受治理调用强制 `Idempotency-Key`；在途/可能已生成的终态重试返回 409；已成功时，受治理 Run 默认开启的 capture 可用则回放原响应（不派发、不记账），capture 关闭/过期则 409；只有确认未生成、未计费的瞬态失败允许重试，且通过 `UPDATE ... WHERE state='retryable_failed'` 原子认领；客户端断连默认继续到终态，不丢结果。
- **I6 信任边界**：Run 上限是委派预算，不是防绕过边界；run-scoped key 不能创建 Run，多 Run 总花费受 Project/Tenant 上限约束。
- **真实 SDK 重试契约**：OpenAI Java（主）/Python/TS SDK 默认重试 409；所有终态 409 强制 `x-should-retry:false`，`step_in_progress` 用 `true` + 短 `Retry-After`，由 C10b 用真实 SDK 验证。
- **显式放宽而非静默降级**：输出上限策略默认 2048/上限 8192；只有 opt-in `allow_output_clamp` 才按剩余额度降低输出上限并加头；保守预留的利用率代价在 ADR 中量化，不静默破坏硬上限。
- **Runaway Loop Signal（启发式）**：精确重复 tool_calls 指纹检测，默认 `warn`、`block` opt-in；不是硬保证，不替代预算/步数/截止时间。

## M3 已完成（故障切换、崩溃恢复、跨副本取消与断连 Continue），下一步 M4

**M0 已完成**：ADRs 0001–0011、`migrations/0001_init.sql`、PostgreSQL 16 容器与 Maven/JDK 环境均已配置并验证；细节见 [docs/05-environment.md](docs/05-environment.md)。

**M1 已完成（分支 `feature/m1-protocol-kernel`，tag `m1-protocol-kernel`）**：Maven/Spring Boot **4.2.0** / Java 25 工程、`maven-enforcer-plugin`、Flyway `V1`+`V2`、`openai_chat_v1` 协议内核、SSE 增量状态机解析器（C9）、`x-should-retry` 与 OpenAI Java SDK 5.10.0 契约（C10b）、真实 Tomcat 延迟提交探针与差分测试（C4/C10）。

**M2 已完成（分支 `feature/m2-governed-gateway`，提交 `2e95cbd`）**：双连接池隔离（`runledger-ledger` / `runledger-capture`）、HTTP 层 10 MiB 请求限流（含分块 413）、Bearer/AES-GCM 安全基础、前置租户/项目/Scope 鉴权、`max_active_runs` 行锁串行化、JTokkit BPE 上界估算 + 精确 micros 计价（cached/cache_write/reasoning + opt-in clamp）、三层硬预算账本 + 强制 `Idempotency-Key` + 加密 Capture 回放 + FR-18 Loop Guard、`LedgerReconciler` 逐账户零误差对账。

**M3 已实现并完成复审加固（2026-12-19；分支 `feature/m3-resilience-and-lifecycle`）**：

- **单事务保存点 Failover 与条件 Pin 切换（C4 / C11 / C11b / P1-2 / P2-1）**：首段语义输出前失败时，由 `LedgerService.transitionToFallbackAttempt` 在**单一事务 + JDBC Savepoint** 中原子完成“旧 Attempt 结算（429/连接失败释放预留；5xx/prelude 截断/超时转 `unknown_hold` 不释放预留）+ 下一候选路由预留”；若新候选因预算/策略/状态被拒，仅回滚 Savepoint 保留旧 Attempt 结算并原子终结 Step，彻底消除两段事务间的孤儿 `in_progress` Step 窗口与多层级部分预留泄漏。流式备用路由在提交点短事务条件切换 `runs.pinned_route_id`；非流式备用路由仅在确认完整 usage 后于 `settleSuccess` 事务内原子切换 pin（usage 不完整返 502 且绝不改变 pin）；记录 `fallback_route_switch` / `cache_affinity_broken` / `concurrent_old_route_step` / `pin_race_lost` 审计事件；被动熔断器 `RouteHealthTracker` 采用 CAS 冷却窗口与半开单探针（先判策略/次数再探测，零探针浪费）。
- **提交后严格语义边界（C5）**：首段语义输出已提交后永不切换候选路由、永不发送 `[DONE]`，尝试输出流内错误对象并按预留上限保守结算 `incomplete_usage`。
- **单主选主 Recovery Sweeper 与 CAS 租约保护（C2 / C2b / C2c / P1-1 / P1-2）**：基于 PostgreSQL 会话级咨询锁 `pg_try_advisory_lock` 实现多副本单主扫描与崩溃接管；租约回收与到期 `resolve_unknown` 全部通过 `FOR UPDATE SKIP LOCKED` 在持锁事务内重验状态与 `lease_expires_at < cutoff` / `resolve_after <= now()`，杜绝 Sweeper 抢占刚续租或已推进 `dispatching` 的活跃 Attempt；新增孤儿 `in_progress` Step 对账兜底与 `completeRun` 在途 Step 拦截；独立 `V3__runs_idle_ttl_seconds.sql` 存储 `idle_ttl_seconds`，强制 `idle_expires_at = min(now + idle_ttl_seconds, deadline_at)` 并在新 Step/重试/Failover 准入时续期；在独立 `capture` 池清理过期 `step_responses`。
- **跨副本 Run 取消与派发前竞态封闭（C7 / C7b / C7c / P2-2）**：独立平台线程持有非池化 `PGConnection` 监听 `LISTEN run_events`（`cancel:<runId>`），辅以 1s 活跃 Run 兜底轮询与退避重连，实现跨副本 ≤2s 取消传播；`InFlightAttemptRegistry` 提前至 `markDispatchingChecked` 之前注册，`markDispatchingChecked` 在锁 Run 事务内校验 `state='active'` 与 `deadline_at`，准入后派发前取消则直接释放预留而不触达上游。
- **客户端断连 Continue 与孤儿流限流（C6 / C6b）**：已提交流遇客户端断连默认获取每副本 `detached_stream_limit` 信号量继续读至终态 usage 并写入加密 Capture（同 key 重试完整回放、零重复上游调用）；信号量耗尽时主动取消上游并保守结算 `aborted / incomplete_usage`。
- **全量实跑测试**：**`.\mvnw.cmd -B -ntp clean test` → 88 tests，0 failures / 0 errors / 0 skipped**（JDK 25 + Enforcer + Testcontainers PostgreSQL 16 + Flyway V1–V3 + `@DirtiesContext` 零后台关闭噪音 + 真实 Tomcat + OpenAI Java SDK 5.10.0）。

### 下一步（M4）

1. 可观测与审计接口：Micrometer / Prometheus 指标、结构化 JSON 日志、Run/Step/Attempt 审计与事件查询、最小 Admin/Seed 控制面入口。
2. 工程交付：Dockerfile + Docker Compose 一键启动栈、CI 工作流。
3. 端到端演示与基准：失控循环 Agent 演示（预算/步数/Loop Guard/取消/断连重放）与可复现 Mock 基准（P50/P99 代理开销、并发账本吞吐、GC/RSS 报告）。
