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
| [docs/06-benchmark-and-demo.md](docs/06-benchmark-and-demo.md) | **M4 演示与基准报告（已实跑）**：5 幕失控 Agent 演示输出、直连 vs RunLedger vs 三层热点锁实测表、ZGC/RSS 报告与瓶颈归因 | 面试展示/复现基准 |
| [docs/07-agent-on-runledger.md](docs/07-agent-on-runledger.md) | **M4 后真实应用验证（已实跑）**：未改核心代码的 `nanobot v0.5.1` 经 [runledger-bridge](examples/runledger-bridge/) 接入 RunLedger + DeepSeek，涵盖 13 步真实研究任务（91.1% 缓存命中）、Loop Guard `warn`/`block`、429/409/断流恢复、同 key 重放与 11 账户零误差对账 | 真实 Agent 接入与复现验证 |
| [docs/08-agent-evaluation.md](docs/08-agent-evaluation.md) | **多任务真实评测与故障注入汇总（已实跑）**：基于干净 `uv` 环境实跑 5 个真实 `nanobot` 任务（简单调研 / 多文件对照 / 长报告 `2048` vs `4096` A/B / 工具失败自愈）+ 8 项故障与治理演练，汇总成功率、88.63% 缓存命中、零重复扣费与 15 账户零误差对账 | 查看量化评测表与工程观测 |
| [docs/09-interview-and-demo-playbook.md](docs/09-interview-and-demo-playbook.md) | **简历项目描述、面试诚实边界与 5 分钟现场演示脚本**：可直接使用的简历 Bullet、4 条核心诚实边界（adapter 规范化 / 跨 tokenizer 漂移 / 内容哈希 key / `7.94×` 配置对比）及 5 幕现场演示路径 | 准备简历与技术面试展示 |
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

## M4 已完成（Core v1 全里程碑 M0–M4 交付完毕）

**M0 已完成**：ADRs 0001–0011、`migrations/0001_init.sql`、PostgreSQL 16 容器与 Maven/JDK 环境均已配置并验证；细节见 [docs/05-environment.md](docs/05-environment.md)。

**M1 已完成（分支 `feature/m1-protocol-kernel`，tag `m1-protocol-kernel`）**：Maven/Spring Boot **4.2.0** / Java 25 工程、`maven-enforcer-plugin`、Flyway `V1`+`V2`、`openai_chat_v1` 协议内核、SSE 增量状态机解析器（C9）、`x-should-retry` 与 OpenAI Java SDK 5.10.0 契约（C10b）、真实 Tomcat 延迟提交探针与差分测试（C4/C10）。

**M2 已完成（分支 `feature/m2-governed-gateway`，tag `m2-governed-gateway`）**：双连接池隔离（`runledger-ledger` / `runledger-capture`）、HTTP 层 10 MiB 请求限流（含分块 413）、Bearer/AES-GCM 安全基础、前置租户/项目/Scope 鉴权、`max_active_runs` 行锁串行化、JTokkit BPE 上界估算 + 精确 micros 计价（cached/cache_write/reasoning + opt-in clamp）、三层硬预算账本 + 强制 `Idempotency-Key` + 加密 Capture 回放 + FR-18 Loop Guard、`LedgerReconciler` 逐账户零误差对账。

**M3 已完成（分支 `feature/m3-resilience-and-lifecycle`，tag `m3-resilience-and-lifecycle`）**：单事务 + Savepoint 原子 Failover 与条件 Pin 切换（非流式仅在完整 usage 结算事务内切换 pin）、被动熔断器 `RouteHealthTracker`、单主选主 `RecoverySweeper`（`pg_try_advisory_lock` + `FOR UPDATE SKIP LOCKED` 租约 CAS 回收 + 孤儿 `in_progress` Step 对账 + Flyway `V3` 独立 `idle_ttl_seconds`）、独立 `PGConnection` `LISTEN/NOTIFY` + 1s 兜底轮询跨副本取消、`markDispatchingChecked` 派发前取消竞态封闭、客户端断连 Continue + `detached_stream_limit` 信号量限流。

**M4 已实现并完成复审加固（2026-12-19；分支 `feature/m4-observability-demo-bench`）**：

- **Micrometer / Prometheus 可观测与 MDC 关联日志**：接入 `micrometer-registry-prometheus`，`/actuator/prometheus` 暴露低基数指标（`runledger_admissions_total`、`runledger_settlements_total`、`runledger_budget_overshoot_*`、`runledger_failover_total`、`runledger_pin_events_total`、`runledger_loop_guard_total`、`runledger_detached_streams_total`、`runledger_idempotency_total`、`runledger_sweeper_items_total`、`runledger_cancellations_total`、`runledger_inflight_attempts`、`runledger_capture_memory_bytes`，以及 admission / TTFT / request 直方图）；事务内指标统一延后至 `TransactionSynchronization.afterCommit()` 提交后递增（回滚/重试认领失败绝不虚增）；日志关联 `[run=... step=... att=... route=...]` MDC，容器化默认 ECS JSON 输出。
- **Run 审计查询与双信任边界 Admin HTTP 控制面（ADR-0009 / FR-12 / FR-13）**：
  - 审计接口：`GET /v1/runs/{id}/steps`（含嵌套 Attempts）、`GET /v1/runs/{id}/events`、`GET /v1/runs/{id}/ledger`（含实时 `LedgerReconciler` 对账与跨账户 parity 检查），强制 `runs:read` + 租户/项目/run-scoped 隔离。
  - **Platform Operator vs Tenant Admin 分离 + SSRF 防护**：全局资源（`POST /v1/admin/tenants`、`/tenants/{id}/admin-keys`、`/providers`、`/price-books`、`/routes`）由独立 `runledger.admin.operator-token` 控制（默认空 fail-closed，租户 Key 越权返 `403 forbidden_platform_scope`）；`OutboundUrlValidator` 在 Provider 注册期与 OkHttp 运行期 DNS 解析双层拦截 loopback/RFC1918/169.254 云元数据/CGNAT/ULA（默认全拒，仅显式 `allowed-private-hosts` 放行）；租户管理员（`admin:write`/`admin:read`，Flyway `V4` 在 DB 层禁止 run-scoped key 持有）管理本租户项目、预算 epoch、策略、API Key、对账与 `GET /v1/admin/audit-logs`（`admin_audit_log` 记录所有配置变更且不含明文密钥）；所有含明文密钥的响应强制 `Cache-Control: no-store`；`DevBootstrapSeeder`（默认关闭）采用单事务 + `pg_advisory_xact_lock` 防止部分失败与并发竞态，绝不向日志打印明文 token。
- **容器化与 CI**：多阶段 JDK 25 `Dockerfile`（`-XX:+UseZGC`、非 root、基于 `bash /dev/tcp` 的零外部依赖 HEALTHCHECK）、`docker-compose.yml`（PostgreSQL 16 + RunLedger + Prometheus）与 `.github/workflows/ci.yml`（`mvnw` `100755` 可执行位、对齐 `$HOME/.m2/repository` 缓存 + `docker build` 验证）。
- **端到端失控 Agent 演示与可复现 Mock 基准**：[RunawayAgentDemo.java](src/test/java/com/runledger/demo/RunawayAgentDemo.java)（`.\scripts\run-demo.ps1`，5 幕全部通过、LISTEN/NOTIFY 取消实测 82 ms、零账本误差）与 [RunLedgerBenchmark.java](src/test/java/com/runledger/bench/RunLedgerBenchmark.java)（`.\scripts\run-bench.ps1`，实测无上限租户跳过带来 **7.94×** 吞吐与 **17.9×** P99 改善、ZGC 0 ms 停顿、62/62 账户零误差）；详见 [docs/06-benchmark-and-demo.md](docs/06-benchmark-and-demo.md)。
- **全量实跑测试**：**`.\mvnw.cmd -B -ntp clean test` → 110 tests，0 failures / 0 errors / 0 skipped**（JDK 25 + Enforcer + Testcontainers PostgreSQL 16 + Flyway V1–V4 + 真实 Tomcat + OpenAI Java SDK 5.10.0）。

### 后续演进（v1.1 候选，不在 Core v1 范围内）

1. Anthropic 跨协议适配与独立 usage profile（含 5m/1h cache write）。
2. MCP 工具治理 sidecar（Schema Pinning + 审批流 + 逐工具授权）与进阶 Loop Guard（工具错误风暴/无进展检测）。
3. 高并发有上限租户的分片子账户（Striped Budget Accounts）与供应商账单对账 `adjust` 任务。
