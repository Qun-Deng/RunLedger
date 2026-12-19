# 对另一份「Agent 网关」调研方案的对照评审

> 评审日期：2026-12-19。对照对象：用户提供的另一份方案（三代分类、四条公理、LLM+MCP 双平面、4–6 周 P0–P3 路线）。  
> 结论：**它在 Agent/MCP 问题意识上更强，值得吸收；但在最新事实、账本正确性、范围控制和若干安全假设上有明显风险，不能整体照搬。** 建议保留 RunLedger 的 Core v1，把它的强项放入 v1.1/v2 扩展，而不是把双平面、Redis 账本、ClickHouse、影子回放同时塞进 4–6 周。

---

## 0. 总评：强在“Agent 叙事”，弱在“工程自洽”

| 维度 | 另一份方案 | 评价 |
|---|---|---|
| Agent 问题意识 | 工具膨胀、工具投毒、Confused Deputy、失控循环、工具结果缓存、影子/回放 | **强**：比“又一个多模型代理”更贴近 Agent 真痛点，面试记忆点好 |
| 前沿项目覆盖 | 补充了 vLLM Semantic Router、Katanemo Plano、Tuskira、Grafbase Nexus 等 | **有增量，但真伪/时效混杂**：Nexus/RouteLLM/TensorZero 不活跃或已归档，SGLang Router 不是独立仓库 |
| 账本/并发正确性 | Redis Lua 两阶段预留 + TTL；断连/缺 usage 用本地 Tokenizer 兜底 | **不足**：TTL 释放与真实上游运行竞态、无持久账本/未知结果处理、Tokenizer 估算可能低估实际用量 |
| 范围控制 | 4–6 周内做 LLM 数据面 + MCP 联邦 + CEL + BM25 工具检索 + Redis/PG/ClickHouse + Shadow/Replay + Dashboard | **明显过度**：任何一项做深都能吃掉 4–6 周；按此路线大概率得到“演示很多、边界条件没跑通”的半成品 |
| 协议时效性 | 以“有状态 MCP / Encrypted Session ID”为核心卖点 | **过时风险**：MCP 2026-07-28 已移除协议级 session/handshake，现代 MCP 是无状态的；Encrypted Session ID 只适用于旧版/双时代兼容 |
| 事实引用 | 若干具体数字/项目状态无来源 | **需核验**：见 §1 核查表 |

一句话：**它适合作为 RunLedger 的“v2 候选需求池”，不适合直接替换 Core v1。**

---

## 1. 事实核查表

> 核查日期 2026-12-19。以下“成立/不成立/部分成立”只针对该方案中的具体表述；项目本身可能仍然优秀。

| 方案中的表述 | 核查结果 | 依据与说明 |
|---|---|---|
| Envoy AI Gateway 是当前项目名 | **过时** | 2026-09-10 已更名 **Agent Router** 并转入 AAIF；仓库迁移到 `theagentrouter/agent-router`。([公告](https://github.com/theagentrouter/agent-router/blob/main/site/blog/2026/2026-09-09-agent-router-announcement.md)) |
| MCP 是有状态协议；用 Encrypted Session ID 做无状态水平扩展 | **部分成立，但作为核心前提已过时** | Envoy AI Gateway 2025-12 的 MCP routing 博客确实描述了 token-encoded session 设计；但 [MCP 2026-07-28 changelog](https://modelcontextprotocol.io/specification/2026-07-28/changelog) 已移除 `Mcp-Session-Id`、`initialize`、GET stream 与 `Last-Event-ID` resumability，MCP 变成每个请求携带 `_meta` 的无状态协议。该设计现在只适合 **legacy（2025-11-25 及更早）/ 双时代兼容**，不能作为 2026 之后的核心架构假设。([Envoy MCP routing blog, 2025-12-08](https://github.com/envoyproxy/ai-gateway/blob/4abfe58d2280a94f369ce1ae2616ab8316223d34/site/blog/2025/2025-12-08-mcp-routing.md)) |
| TensorZero 是值得学习的当代项目 | **部分成立；遗漏了归档事实** | 其“网关 + 观测/实验/评测”的范式仍有借鉴价值；但仓库已于 2026-06-11 归档（GitHub API `archived=true`），是平台型项目收缩/停止维护的风险案例。([GitHub](https://github.com/tensorzero/tensorzero)) |
| Grafbase Nexus 是“第三代前沿项目” | **不准确（时效）** | `Nexus-Router/nexus` 存在（Rust、MPL-2.0、440 stars），但最后 push 为 2026-03-16；截至 2026-12-19 已约 9 个月无更新。其“上下文感知工具检索”想法值得看，不宜作为活跃基础。([GitHub](https://github.com/Nexus-Router/nexus)) |
| RouteLLM 是可用路由方案 | **不准确（时效）** | 研究框架本身有价值，但最后 push 为 2024-08-10；截至调研已约 28 个月无更新（5.8k stars）。([GitHub](https://github.com/lm-sys/RouteLLM)) |
| SGLang Router 是独立项目 | **不准确** | `sgl-project/sglang-router` 和 `sgl-project/sgl-model-gateway` 均返回 404；相关 router/调度代码在 `sgl-project/sglang` 仓库内，应把 SGLang 当作推理引擎/推理栈，而不是独立网关。 |
| ENTERPILOT 的 `ai-gateway-reproducible-benchmark` 是成熟基准 | **部分成立** | 仓库存在（Python、MIT、创建于 2026-08-20、最近 push 2026-12-15），但仅 **7 stars**，不是社区公认基准；其“自带可复现压测”的思路值得学。更成熟的独立数据与工具是 [cuihuan/llm-gateway-bench](https://github.com/cuihuan/llm-gateway-bench) 和 [awesome-ai-gateway](https://github.com/cuihuan/awesome-ai-gateway)。([ENTERPILOT 仓库](https://github.com/ENTERPILOT/ai-gateway-reproducible-benchmark)) |
| LiteLLM 因 Python GIL 被迫用 Rust 重写数据面 | **结论方向可解释，但归因未证实** | LiteLLM 仓库描述确为 “Rust core with Python SDK”；但“GIL 导致 500+ RPS 尾延迟飙升、迫使官方重写”是该方案自行归因，无一手来源。独立基准（2026-11-30）测得 LiteLLM 约 6.62ms/请求开销，Bifrost 0.57ms，但测试是本地回环顺序请求，不能直接推出 500 RPS 长连接尾延迟。([GitHub](https://github.com/BerriAI/litellm)、[基准说明](https://github.com/cuihuan/awesome-ai-gateway)) |
| Portkey OSS “自动重试与 Fallback 体验好” | **与 OSS 源码审计不符** | 固定 commit 审计（2026-05）显示 OSS 默认 LLM 重试为 0，回退/重试层次与商业版不同；OSS 缺少完整预算账本。它仍然是好的数据面与配置体验，但不应把它当作 OSS 自动重试/治理标杆。([审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md)) |
| Bifrost “p50 开销 2–4ms、4 级预算、Worker Pool 隔离” | **需按版本与方法核对** | 独立基准在本地回环顺序请求下测得约 **0.57ms**（2026-07-10）与 Bifrost 自报 11µs@5k RPS 方法不同；其 OSS 治理存储/读后扣与熔断器商业版的边界在源码审计中有明确记录。“4 级预算”与“同一 Virtual Key 管控 MCP 白名单”未在本次一手材料中验证，引用前需逐个核对。([virtual-keys-metering](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/virtual-keys-metering.md)、[failover-reliability](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md)) |
| Higress “纯 Wasm 承载不了长连接 MCP，因此演进到 Native Go Filter” | **部分可验证，具体断言需一手确认** | Higress 的 MCP 能力是真实的（`mcp-server` 插件等），但“纯 Wasm → Native Go Filter”的架构演进在本次材料中未找到官方一手说明；同时该仓库有 MCP filter 内存重建 PR（#3922）与 streamable HTTP 侧调用绕过 Envoy filter 链的 issue（#4597），说明 MCP 长连接治理仍在快速迭代，不能当作稳定结论引用。([PR #3922](https://github.com/higress-group/higress/pull/3922)、[issue #4597](https://github.com/higress-group/higress/issues/4597)) |
| Katanemo Plano 是 Agent/Envoy Prompt Gateway | **基本成立，需要修正细节** | `katanemo/plano` 活跃（2026-12-13 push，7.2k stars，Rust，Apache-2.0，Environ 主题），定位 AI-native proxy server/data plane，包含 LLM 路由/观测/Agent 编排/护栏；但它不是 MCP 联邦网关，主要价值在 prompt/intent/guardrail 层。([GitHub](https://github.com/katanemo/plano)) |
| vLLM Semantic Router 是独立前沿项目 | **成立** | `vllm-project/semantic-router` 活跃（2026-12-19 push，6.8k stars，Go，Apache-2.0），定位 models/compute 的决策层；它与 Gateway API Inference Extension（EPP/KV-cache 调度）是相邻但不同的项目，方案把两者混在一行里容易造成误解。([GitHub](https://github.com/vllm-project/semantic-router)) |
| Tuskira / ToolMesh / DADL | **部分可验证** | `Tuskira/ai-agent-gateway` 真实存在（Go、Apache-2.0、84 stars、2026-10 创建，覆盖 LLM + MCP 工具治理），但很新、采用量低；`ToolMesh` 与 `DADL` 没有找到可核对的一手仓库/文档，建议不要写入正式调研结论。([GitHub](https://github.com/Tuskira/ai-agent-gateway)) |
| vLLM Semantic Router / GIE 做“意图/难度/安全路由 + KV 实时感知” | **混淆了两个平面** | GIE/llm-d 主要做推理副本选择（前缀缓存、KV cache、队列/负载）；意图/难度/安全路由更接近 vLLM Semantic Router 或 Plano 这类决策层。可以组合，但不是同一个项目的能力。 |
| Agent 多轮对话 80%–95% 前缀重复；Prompt Cache 折扣 50%–90% | **无来源且不精确** | 前缀重复比例依赖 Agent 形态（coding agent 可能很高，普通对话低很多）；主流旗舰的 prompt cache **读**通常为 0.1×（90% off），但写为 1.25×（Anthropic 5m / OpenAI GPT-5.6+）或 2×（Anthropic 1h），存在 21.74% / 52.63% 的盈亏平衡命中率。把读折扣笼统写成“50%–90%”会掩盖缓存写入成本。([caching-economics](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md)) |

---

## 2. 架构与范围评审

### 2.1 最大的风险：范围失控

该方案的 P2 包含：MCP 多传输联邦（Streamable HTTP/SSE/stdio）、OpenAPI-to-MCP、Encrypted Session Token、渐进式工具检索（BM25+可选 embedding）、Schema Pinning、CEL 参数级策略、幂等工具缓存、失控循环熔断；P3 再加 ClickHouse 异步管线、Shadow Routing、确定性回放 CLI、Dashboard。**这已经是一个 3–5 个工程师的季度项目**，不是 4–6 周 solo 项目能高质量交付的范围。

尤其对于求职项目，面试官不会因为你接了 8 个特性就给高分；他们会挑一个边界条件追问到底（例如“Redis 预留 TTL 到期但上游仍在生成，会怎样”“MCP 工具描述被篡改后，正在运行的 Session 会怎样”）。**范围越大，边界条件越不可能逐个闭合。**

### 2.2 账本：Redis Lua + TTL + Tokenizer 兜底不够“硬”

该方案把配额放在 Redis Lua、TTL 防悬挂，断连/缺 usage 用本地 Tokenizer 估算兜底。这比普通“先读后扣”强，但仍有几个硬伤：

1. **Redis 不是持久账本**：AOF 配置、逐出、主从切换、进程崩溃都可能丢失或回退已结算记录；需要额外的持久化意图日志、幂等与对账机制。该方案没有定义未知结果、重复结算与崩溃恢复。
2. **TTL 释放与上游运行竞态**：TTL 到期自动释放预扣，可能发生在上游仍生成/计费时；之后另一请求复用额度，就会超卖。
3. **Tokenizer 兜底会低估**：可见文本看不到推理 token、未完成的 `tool_calls` 参数、缓存写/读差异；流中断时用 Tokenizer 估算结算，会释放本应保留的额度。**正确做法是“没有终态 usage 合同 → 按预留上限保守暂估，P1 再对账”**，而不是乐观估算。
4. **无分层账本**：Redis 预扣三层在单个 Lua 中看似原子，但缺少按账户 append-only 账本、逐账户重建与三层一致性校验；账务审计与对账会很弱。

RunLedger 选择 Postgres 单一账本、逐账户 ledger、租约 + `unknown_hold` + `resolve_unknown`，不是“Postgres 比 Redis 更时髦”，而是让**预算不变量在并发、崩溃、流中断下可证明**。该方案在这一点上风险最高。

### 2.3 流式提交点：不要用“首字节”当提交点

该方案以“首 SSE chunk 是否已 flush”划分 Pre-First-Byte / Post-First-Byte。这比不少网关正确，但**首 SSE chunk 可能只是 role-only 元数据**（OpenAI 第一个 chunk 通常只有 `delta.role`），把它当作不可回退点会白白丧失透明 failover 的窗口，也容易把“已经发了 role chunk 但还没内容”的失败误判为不可切换。

更严格的定义是 **首段语义输出**（非空 content / reasoning / tool_call delta，或 Anthropic 非空内容/工具调用身份）。在此之前客户端没有可见语义内容，可以丢弃 prelude 后重试/回退；之后才不能换模型。([RunLedger §6.4](02-first-principles-and-design.md))

### 2.4 前缀亲和：排序工具 Schema 可能反而击穿缓存

- 该方案提出“按名称字典序规范化 Tools Schema”再算前缀。**如果只是用于网关内部指纹**，可以检测集合变化，但会漏掉“顺序变化击穿上游缓存”；**如果网关真的把排序后的 Schema 发给上游**，可能改变模型行为并让缓存前缀与客户端原始顺序不一致。
- Prompt cache 的亲和域是 **provider + account/workspace + model + 精确前缀 + 缓存控制参数**；不同 provider、不同账号之间换路由不会共享缓存。
- 对云端多供应商网关，Run 级 pin 比每请求一致性哈希更符合缓存语义；**有界负载一致性哈希**更适合自托管副本（同模型的多台 vLLM/SGLang，前缀 hash 映射到副本，并受负载上限约束）。两者不是替代关系。([RunLedger §6.5](02-first-principles-and-design.md)、[caching-economics](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md))

### 2.5 失控循环检测：适合做“信号”，不适合做核心硬保证

该方案把“精确重复 `(tool_name, args_hash)`、错误抖动、成本/步数斜率”作为核心熔断卖点。这个演示效果很好，但有三个问题：

- 真实 Agent 循环往往**每轮上下文都在增长**，`args` 或请求体并不相同，精确重复只能抓住最退化的循环；
- 错误重试与合法重复查询可能被误伤；
- 循环检测不能替代硬上限：预算/步数/截止时间才是无论循环形态如何都成立的边界。

建议把它做成 **advisory signal，而不是默认硬阻断**：解析流式 `tool_calls`，在 `run_id` 内按精确 `(tool_name, canonical_args_hash)` 重复计数，写入 Run 事件与响应头（`X-RunLedger-Loop-Signal`），允许策略显式 `block`。**最小版已提升进 Core v1（FR-18，默认 `warn`、`block` opt-in）**；连续错误计数、工具结果检查、无进展语义放 v1.1。无论哪版都不替代预算/步数上限。

### 2.6 MCP 安全：几个“看起来很强”的点需要降级表述

- **`readOnlyHint` 只是下游 Server 给的提示**，不是可信证明；一个被投毒的 Server 可以把写操作标成只读。工具结果缓存必须基于**管理员显式白名单 + 参数哈希 + TTL + 租户隔离**，不能把 `readOnlyHint` 当事实。
- **CEL 正则拦 SQL 关键字不是可靠安全边界**：注释、编码、函数、多语句、存储过程都能绕过；危险工具应做参数化解析/白名单/人工审批，而不是依赖 `matches("(?i)\\b(DROP|DELETE...")`。
- **Schema Pinning 需要版本/审批工作流**：工具合法升级不应一律拒绝；应记录待审批 diff、允许管理员显式批准新指纹，并只对审批通过的版本开流。
- **渐进式 Tool Discovery 不是标准 MCP 行为**：`tools/list` 暴露元工具 `search_tools` 会让不识别它的客户端/模型不知道怎么加载新工具；需要客户端配合或策略开关，不能默认对所有 Client 开启。
- **MCP 2026-07-28 的无状态化**还引入了 `Mcp-Method`/`Mcp-Name` 头与 header/body 一致性校验（不匹配 `-32020 HeaderMismatch`）；任何 MCP 网关设计都要以此为前提，而非继续围绕 `Mcp-Session-Id` 展开。([MCP changelog](https://modelcontextprotocol.io/specification/2026-07-28/changelog))

### 2.7 可观测、Shadow 与“确定性回放”的过度承诺

- 零阻塞异步遥测、有界队列、背压降级是正确方向；但**计费事件不能和普通 trace 一样被丢弃**（该方案也提到要保证计量，不过需单独定义持久化/重试路径）。
- Shadow Routing 的成本并不为零，必须有采样率、每租户/每 Run 影子预算上限，且不能把影子流量结果计费给用户（除非产品明确）。
- 严格说，LLM 输出没有“确定性回放”：相同 Prompt + 工具结果、不同模型版本/参数/采样，输出仍不同。能保证的是**工具结果可重放、模型版本/参数可锁定、对比可复现**（评测意义上的可复现），而不是输出 bit-for-bit 相同。应把“Deterministic Replay”改名为 **Tool-Mock Replay / 版本化回放评估**。

### 2.8 其它细节

- “严格区分 TTFT 超时与 chunk 间停顿超时”是对的；但 TTFT 超时前还可能收到 role prelude，应按 RunLedger 的语义提交点处理。断连后立刻取消上游会把已计费生成丢掉；RunLedger 选择“已派发 Step 继续到终态 + capture 回放”更符合幂等取回结果。
- “一次 Redis Lua 预扣三层配额”忽略了 Run 状态、步骤名额、幂等键、重试认领的原子关系；仅靠 Redis 脚本无法覆盖“取消/完成与重试认领”的竞态。
- 4–6 周 P0–P3 的验收门槛（1000 并发 SSE、p99 < 15ms、零 Goroutine 泄漏、账务 100% 守恒、MCP 多个安全演示、Shadow/Replay）听起来很完整，但每一项都需要独立的测试基础设施；一个人按时完成全部的概率很低。

---

## 3. 值得吸收的 6 个点（按优先级）

| 优先级 | 吸收点 | 放入哪里 | 如何做到“深而不散” |
|---|---|---|---|
| 1 | **MCP 工具治理 sidecar**：Schema Pinning（SHA-256 + 审批）、CEL 逐工具策略、渐进式工具发现 | v1.1 / v2；不进入 Core v1 | 只选一个深做：推荐“Schema Pinning + 审批 + 按工具授权”，用独立 MCP proxy 模块或与 agentgateway/Agent Router 集成；不复刻完整 MCP 联邦 |
| 2 | **Runaway Loop Guard**：从流式 `tool_calls` 提取指纹，在 Run 窗口内检测重复工具调用 | **Core v1 做最小版**（warn 默认 / block opt-in）；工具错误风暴、无进展语义、工具结果检查放 v1.1 | 只做精确重复指纹（`name + canonical_args` HMAC），零新中间件；不替代预算/步数/截止时间；block 不扣预算、不派发，`x-should-retry:false` |
| 3 | **自托管前缀亲和**：有界负载一致性哈希 / 与 GIE、llm-d 集成 | v1.1 | 只对自托管同模型副本；与云端的 Run pin 分开建模；验证缓存/负载收益 |
| 4 | **异步遥测管线**：Ring Buffer + 批量写入 + 优先级背压；OTel GenAI；计费事件不丢 | v1.1 | 计费仍走 Postgres 同步账本；遥测异步写 ClickHouse/SQLite；队列满时先丢大字段 trace，绝不丢账务 |
| 5 | **可复现 Bench**：确定性 Mock LLM/MCP、TTFT/吞吐/首字后断流注入、并发预算测试 | Core v1 的基础版；v1.1 完整版 | 用自写 benchmark + 参考 [llm-gateway-bench](https://github.com/cuihuan/llm-gateway-bench) 的方法；不要引用 7-star 仓库当权威 |
| 6 | **Shadow + Tool-Mock Replay** | v1.1+ / R&D | 采样、影子预算上限、版本/参数记录；回放工具结果而非承诺模型输出确定；只作为评测扩展，不进核心链路 |

**明确不吸收进 Core v1 的**：完整 LLM+MCP 双平面、Redis 作为唯一配额账本、Tokenizer 兜底最终结算、**默认/无条件的失控循环硬阻断**（Core v1 只做默认 warn、opt-in block 的精确重复信号）、工具 Schema 排序后发给上游、Redis+PG+ClickHouse 三存储同时上线、Dashboard、Shadow/Replay。

---

## 4. 两个项目形态，怎么选？

### 形态 A：RunLedger（推荐，先做这个）

- **定位**：Run-aware、correctness-first 的 LLM Gateway；MCP 通过 sidecar 集成而非内建。
- **核心证明**：并发硬预算、逐账户账本、流式提交点、幂等/capture、租约/unknown、trust model。
- **周期**：Core v1 约 6–8 周兼职 / 3–4 周全职（已含最小 Runaway Loop Signal）；v1.1 加 MCP 治理、进阶 Loop Guard、前缀亲和、异步遥测。
- **适合**：后端 + Agent 岗位，需要清晰、可验证、能讲深的故事；也更容易在面试中守住边界。

### 形态 B：双平面 MCP 治理网关（只建议在明确瞄准 Agent Infra 且时间充足时选）

- **定位**：不重建 LLM 网关，而是站在现有 LLM 网关 / Agent 前面，专做 **MCP 工具治理**：工具发现、Schema 演进审批、逐工具授权、工具调用审计与缓存。
- **核心证明**：在 MCP 2026-07-28 无状态规范下实现 header/body 一致性校验、工具级 CEL、Schema Pinning 审批、渐进式发现；LLM 调用可委托给 LiteLLM/Agent Router。
- **周期**：约 8–12+ 周；比形态 A 更垂直，但需要对 MCP 规范与安全有极深理解。
- **风险**：agentgateway / Agent Router / ContextForge / Lunar / ToolHive / Pomerium 已经在这个方向竞争；个人项目必须挑一个极窄楔子（如“Schema 演进审批 + 运行时策略”），而不是再做一个完整 MCP 代理。

**不建议**：在 4–6 周内同时做 A 的 LLM 数据面和 B 的完整 MCP 联邦；这是两份方案共同的“范围陷阱”，只是另一份方案陷得更深。

---

## 5. 对 RunLedger 文档的具体更新

本次对照后已做以下调整：

1. 保留 Core v1 的窄范围，不把 MCP/Shadow/Replay 放进核心；
2. 在 [02-first-principles-and-design.md](02-first-principles-and-design.md) 的 v1.1/v2 候选清单中加入：MCP 治理 sidecar、进阶 Loop Guard、自托管前缀亲和、异步遥测、Shadow/Tool-Mock Replay；**最小版 Runaway Loop Signal（精确重复 tool_calls 指纹，默认 warn、可选 block）已提升进 Core v1（FR-18）**；
3. 在 [01-landscape-research.md](01-landscape-research.md) 增加 vLLM Semantic Router、Katanemo Plano、Tuskira 等补充项目，并纠正 TensorZero/Nexus/RouteLLM/SGLang Router/Agent Router 名称与时效；
4. 在 [sources.md](sources.md) 增加上述项目的 GitHub API 快照与 MCP/Envoy 一手来源。

---

## 6. 新增来源（核查日期 2026-12-19）

- [MCP 2026-07-28 changelog](https://modelcontextprotocol.io/specification/2026-07-28/changelog)：移除 session/handshake/GET stream/resumability，改为无状态。
- [Envoy AI Gateway（现 Agent Router）更名公告](https://github.com/theagentrouter/agent-router/blob/main/site/blog/2026/2026-09-09-agent-router-announcement.md)
- [Envoy AI Gateway MCP routing（2025-12-08，旧版有状态设计）](https://github.com/envoyproxy/ai-gateway/blob/4abfe58d2280a94f369ce1ae2616ab8316223d34/site/blog/2025/2025-12-08-mcp-routing.md)
- [TensorZero（archived）](https://github.com/tensorzero/tensorzero)
- [Nexus-Router/nexus](https://github.com/Nexus-Router/nexus)（440 stars，last push 2026-03-16）
- [lm-sys/RouteLLM](https://github.com/lm-sys/RouteLLM)（last push 2024-08-10）
- [vllm-project/semantic-router](https://github.com/vllm-project/semantic-router)（6.8k stars，活跃）
- [katanemo/plano](https://github.com/katanemo/plano)（7.2k stars，活跃）
- [Tuskira/ai-agent-gateway](https://github.com/Tuskira/ai-agent-gateway)（84 stars，2026-10 创建）
- [ENTERPILOT/ai-gateway-reproducible-benchmark](https://github.com/ENTERPILOT/ai-gateway-reproducible-benchmark)（7 stars，早期）
- [Higress MCP memory rebuild PR #3922](https://github.com/higress-group/higress/pull/3922)、[issue #4597](https://github.com/higress-group/higress/issues/4597)
- [cuihuan/llm-gateway-bench](https://github.com/cuihuan/llm-gateway-bench)（独立可复现基准）
