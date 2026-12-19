# AI Gateway 深度调研：成熟仓库、冷门高质量项目与机会缺口

> 调研截止：2026-12-19。GitHub 星数、归档状态、许可证均通过 GitHub REST API 当日读取；协议与产品行为以官方文档为准；源码级行为引用独立研究项目 [awesome-ai-gateway](https://github.com/cuihuan/awesome-ai-gateway) 在固定 commit 上的审计结果（具体 commit SHA/日期见 [sources.md](sources.md) §2），并在文中标明这是二手审计而非我们逐行复读。这些行为可能随版本变化；厂商自报性能数字与独立基准的差异会单独说明。

## 0. 结论先行

1. **赛道已经从“统一多模型 API”演化为三层**：多提供商代理与计费（LiteLLM、Portkey、Bifrost、new-api）、云原生 API 网关的 AI 插件（Kong、APISIX、Higress）、Agent 协议与推理路由网关（agentgateway、Agent Router、llm-d / Gateway API Inference Extension）。2026 年最明显的增量在第三层：Agent 协议（MCP、A2A）和 Agent 流量治理。
2. **基础能力已经商品化**：统一 OpenAI 兼容接口、接入几十到上千家模型、密钥池、普通虚拟 Key、基础 RPM/TPM、日志、MCP 转发，都有成熟开源实现。再做一个“支持 100+ 模型的 LiteLLM 克隆”没有项目深度，也没有差异化。
3. **真正的难点集中在请求生命周期的“缝隙”里**：预算检查与未知成本之间、缓存与预算/护栏之间、重试与重复计费之间、流式响应与失败恢复之间、不同厂商 usage 语义之间、并发与持久化之间。现有项目在这些位置普遍存在可验证的妥协。
4. **Agent 流量改变了治理单元**：从“一次请求”变成“一次 Run”。Run 有步骤上限、截止时间、取消、跨请求预算、重复调用与工具定义变化。LiteLLM 已有 session/agent 预算雏形，但其会话预算是“记录后检查”，并发下可穿越上限（官方 issue 仍开放）；Agent Router 明确在响应完成后才计费，已放行的流可以超出限额；“Run 级硬预算 + 失败语义 + 缓存亲和”仍是清晰缺口。
5. **对求职项目的启示**：不要竞争“模型数量”或“MCP 代理”。选择 **correctness-first 的 Run-aware AI Gateway**，用一个足够窄、但机制足够深的楔子，展示后端分布式系统能力（事务账本、幂等、崩溃恢复、流式代理、并发控制）和 Agent 理解（循环预算、工具调用、缓存前缀、失败边界）。这是 [02 需求与设计](02-first-principles-and-design.md) 的出发点。

---

## 1. 市场地图

| 层级 | 代表项目 | 核心价值 | 2026 年判断 |
|---|---|---|---|
| 托管聚合与云厂商网关 | OpenRouter、Vercel AI Gateway、Cloudflare AI Gateway | 一个入口接多家模型、托管密钥、路由、缓存、观测、限额 | 挤压独立网关的通用能力；强在分发与零/低加价，弱在自托管与深度定制 |
| 开源多提供商网关 | LiteLLM、Portkey Gateway、Bifrost、new-api、one-api、GPT-Load | 统一协议、虚拟 Key、预算、路由、日志、护栏 | 功能面最卷；通用层已商品化，差异化只能来自正确性、垂直场景或体验 |
| 云原生 API 网关的 AI 插件 | Kong、Apache APISIX、Higress | 复用成熟流量、安全、控制面，把 AI 作为插件 | 企业分发强，但高价值 AI 能力大量位于商业版；插件顺序本身会产生语义问题 |
| K8s / Agent 原生网关 | Agent Router（原 Envoy AI Gateway）、agentgateway、llm-d / Gateway API Inference Extension | Envoy/K8s 生态、MCP/A2A、推理实例路由、AAIF 中立治理 | 2026 年最活跃的增量；协议连接与推理路由正在被这些项目占据 |
| MCP / Agent 安全网关 | IBM ContextForge、Lunar MCPX、ToolHive、Pomerium | 工具联邦、逐工具授权、身份、密钥代理、运行隔离与审计 | 工具治理是独立产品面，且与身份/安全体系深度耦合；不适合在 LLM 网关里顺手重做 |
| 观测 / LLMOps 平台 | TensorZero（已归档）、Helicone、Langfuse 等 | 追踪、评估、实验、优化闭环 | 网关成为可观测/评估平台的入口；但平台型公司风险更高，TensorZero 是警示 |

---

## 2. 高星成熟项目深读

### 2.1 LiteLLM：生态最广，也最像“所有功能的集合”

- **体量与形态**：GitHub 65.3k stars，Python SDK + Proxy，许可证被 GitHub 识别为 `Other`（README 声明核心 MIT，仓库包含单独许可的企业目录，采用前需核对）。支持 100+ 提供商，提供虚拟 Key、团队/组织/项目/Agent 预算、护栏、路由器、日志与 Admin UI。([GitHub](https://github.com/BerriAI/litellm))
- **架构与请求路径**：`auth（虚拟 Key，缓存→DB）→ common checks → Budget reservation → guardrails → Router → provider adapter → post-call → spend writeback`。路由层是 `fallbacks` 包 `retries`；同组重试可重新选 deployment，跨组失败切换模型。([LiteLLM 架构文档](https://docs.litellm.ai/docs/proxy/architecture))
- **真正强的地方**：
  - 提供商覆盖与 OpenAI 兼容面的广度；
  - 多层级预算（Key/Team/User/Org/Project/Agent）与虚拟 Key 管理；
  - 已有 Agent 维度：`/v1/agents`、`max_iterations`、`max_budget_per_session`、trace-id 强制与 kill switch。([LiteLLM Agent Iteration Budgets](https://docs.litellm.ai/docs/a2a_iteration_budgets))
- **源码级/公开问题揭示的边界**：
  - 会话预算的 admission 只是检查“已记录 spend”，不为在途调用预留容量；官方 issue [#34732](https://github.com/BerriAI/litellm/issues/34732) 仍 open；报告者在 2026-11-14 复核 main 源码时指出该行为仍存在（此前的复现针对 2026-10-08 的 commit），并发调用可以共同穿过上限。
  - 预扣模型按每个计数器分别原子，而不是整个层级集合原子；如果中途失败，需要补偿释放。
  - 在配置了跨模型 fallback 时，流中途失败的处理是“把已生成部分作为前缀，向另一个模型重新提示续写”（独立源码审计，固定 commit；无 fallback 时不会发生）。这不是真正的流恢复：会再次支付输入 token，并把两个模型的输出拼在一起。([failover-reliability](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md))
  - 供应商 usage 归一化（缓存读/写、推理 token）是该类项目的长期 bug 来源；体量与回归面巨大。
- **对我们的启示**：**广度不是一条一人项目能赢的赛道**。LiteLLM 证明“预算 + 路由器 + 日志”是入场券；它仍开放的会话预算并发缺口，恰好说明“把 Run 级硬约束做正确”是一个具体、可验证、能讲深的问题。

### 2.2 Portkey Gateway：开源数据面 + 商业控制面

- **体量与形态**：13.5k stars，TypeScript，MIT；覆盖 1,600+ 模型、50+ 护栏，是 Portkey 商业 LLMOps 平台的开源数据面。([GitHub](https://github.com/Portkey-AI/gateway))
- **亮点**：数据面轻、配置驱动、路由/回退/护栏/缓存的可组合性较好，是“开源网关作为 SaaS 数据面”的典型形态。
- **边界**：独立源码审计（固定 commit，2026-05/07）显示，OSS 中存在预算校验与熔断扩展点，但控制面状态与实现主要在托管产品；缓存是进程内对象，流式默认不缓存，默认 LLM 重试次数为 0；OSS 本身没有完整的花费账本。因此“Portkey 有某能力”与“Portkey OSS 可自托管该能力”不是同一件事。([请求生命周期审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/gateway-anatomy.md)、[失败与重试审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md))
- **对我们的启示**：开源数据面容易展示能力，真正的难点在控制面、账本和一致性；做项目时应把“控制面对象 + 数据面执行 + 账本”闭环做出来，而不是只写一个转发代理。

### 2.3 Bifrost：新一代高性能网关，插件顺序设计值得学

- **体量与形态**：10.5k stars，Go，Apache-2.0，2025 年才创建，增长很快；统一 LLM/MCP/Agent 网关，插件化治理、语义缓存、虚拟 Key、预算、回退与负载均衡。([GitHub](https://github.com/maximhq/bifrost))
- **工程亮点**：
  - 插件顺序显式声明（telemetry → prompts → logging → governance → otel → semantic cache → protocol conversion → model catalog 等），把“顺序即语义”变成可审计的代码事实。([独立源码审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/gateway-anatomy.md))
  - Provider 适配层与 Go SDK 可嵌入，性能确实是设计目标。厂商自报在 5k RPS 下增加 11µs；独立基准在本地回环、顺序请求、无真实供应商负载下测得约 0.57ms/请求。两者方法不同，不能直接比较，也不能据此断言“所有负载下数据面都不是瓶颈”；能支持的结论是：在各自测量条件下，网关开销远小于典型 LLM 调用延迟（百毫秒到秒级），所以不应把微秒级差异当作项目首要卖点。([Bifrost README](https://github.com/maximhq/bifrost)、[独立基准说明](https://github.com/cuihuan/awesome-ai-gateway/blob/main/README.md))
- **边界**：源码审计指出，OSS 治理存储是进程内 `LocalGovernanceStore`，预算更新是“先读、完成后扣”，并发请求可能同时通过；熔断器在商业版；默认 LLM 重试为 0，默认 fallback 会返回首个 provider 的错误而不是最后一个。([virtual-keys-metering](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/virtual-keys-metering.md)、[failover-reliability](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md))
- **对我们的启示**：
  - 显式插件顺序/单一适配核心是优秀架构实践；
  - 性能不构成护城河（LLM 调用本身是百毫秒到秒级）；
  - 有状态治理的正确性（跨副本、并发、崩溃）是 Bifrost 这类“快网关”尚未占满的空间。

### 2.4 Kong、Apache APISIX：传统 API 网关的 AI 插件化

- **Kong**：44.5k stars，Lua/OpenResty，Apache-2.0 核心。AI 能力以插件集合呈现（`ai-proxy`、`ai-proxy-advanced`、语义缓存、MCP 代理/ACL 等），其中大量高价值插件属于 `ai_gateway_enterprise`；固定 commit 的 OSS 树中只有 6 个 `ai-*` 插件，没有预算账本、没有 AI 级 failover/熔断；流式响应中途失败无法重试，计量依赖 log 阶段的估算或上报。([独立审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/gateway-anatomy.md))
- **APISIX**：17.5k stars，Lua/NGINX，Apache-2.0，云原生 API 网关 + `ai-proxy` 等插件，生态与可扩展性强；AI 语义深度和 Agent 治理不如专用网关。([GitHub](https://github.com/apache/apisix))
- **共同启示**：传统网关的优势是流量治理与存量控制面，AI 能力被分层变现；**OSS 版本的“AI Gateway”常常只是 AI 代理插件，不等于完整 AI 治理**。另外，插件优先级的排列顺序决定缓存、配额、护栏、计量的先后，顺序错误会直接变成合规/计费缺陷。

### 2.5 Higress：AI 原生插件很全，但“顺序/原子性”暴露问题

- **体量与形态**：Higress 9,995 stars，Apache-2.0，基于 Envoy/Istio 的 Go/Wasm 插件体系，提供 `ai-proxy`、`ai-cache`、`ai-quota`、`ai-token-ratelimit`、RAG、`ai-security-guard` 等。([GitHub](https://github.com/higress-group/higress))
- **亮点**：把 AI 能力做成 Wasm 插件，云原生分发好；RAG、护栏、缓存、配额一站配齐，对国内团队友好。
- **源码审计揭示的典型问题**：
  - `ai-cache` 在 Istio 的 AUTHN 阶段执行，命中可绕过 Default 阶段的 `ai-quota`、`ai-token-ratelimit`、`ai-security-guard`；缓存键也缺少模型/租户维度（固定 commit 审计）。([gateway-anatomy](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/gateway-anatomy.md)、[caching-economics](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md))
  - `ai-quota` 是 Redis `GET` 检查，流结束后再 `DecrBy`；并发请求可以同时读到同一个余额；流中止可能直接免费释放。`ai-token-ratelimit` 虽然用 Lua 原子累加，但仍是事后扣减。
  - 护栏在 RAG/提示词模板等“装饰之后”执行，检查的是被改写后的 prompt，不一定是用户原文。
- **对我们的启示**：**功能越多，生命周期顺序越重要**。把“预算/护栏/缓存/计量”的先后关系当作一等设计对象；不要让缓存命中绕过预算，也不要只做“读后扣”。

### 2.6 TensorZero：有洞察力的平台，也是一堂风险课

- **体量与形态**：11.7k stars，Rust，Apache-2.0，2026-06-11 归档（GitHub API 确认 `archived=true`）。它试图把 LLM 网关、观测、评估、优化、实验统一成一个 LLMOps 平台，核心洞察是“网关是数据飞轮的入口”。([GitHub](https://github.com/tensorzero/tensorzero))
- **启示**：
  1. 星数、融资和功能愿景不能保证项目持续；个人项目要选一个能独立成立、边界清晰的楔子；
  2. “网关 + 观测/评估”的闭环很有价值，但平台化会拖垮一人项目；
  3. 我们的设计应把可观测/审计作为内建能力，而不是做完整 eval 平台。

### 2.7 new-api / one-api：计费分发是刚需，也是正确性重灾区

- **体量**：new-api 53.7k stars，Go，AGPL-3.0；one-api 37.6k stars，MIT，2026-01 后无提交（GitHub API：最近 push 2026-01-09）。两者都是“统一 API + Key 分发 + 额度/渠道管理”的自托管网关，在中国生态有巨大用户基础。([new-api](https://github.com/QuantumNous/new-api)、[one-api](https://github.com/songquanpeng/one-api))
- **亮点**：运营向功能完整（渠道池、分组、令牌、额度、兑换/订阅、后台 UI），把“多模型额度分发”做成了开箱即用产品。
- **问题**：独立源码审计指出了多个计费语义问题，如高余额账号的“信任绕过”预扣、Gemini 推理 token 未计费、缓存 token 包含关系处理错误、整数额度截断等；部分 issue 长期开放。([virtual-keys-metering](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/virtual-keys-metering.md))
- **启示**：计费/账本不是 CRUD；**token 语义归一化、预扣/结算、并发、崩溃恢复**足够支撑一个高深度项目。同时也提醒我们：许可证（AGPL）与开源边界要提前想清楚。

### 2.8 托管阵营：OpenRouter、Cloudflare AI Gateway、Vercel AI Gateway

- **Cloudflare AI Gateway** 官方定位是观测与控制：分析、日志、缓存、限流、路由/回退、护栏、预算/策略等，托管在 Cloudflare 边缘网络上。([Cloudflare 文档](https://developers.cloudflare.com/ai-gateway/))
- **OpenRouter** 以聚合与统一计费为核心，提供 provider routing、BYOK、预算与模型市场；**Vercel AI Gateway** 提供模型目录、路由、观测等托管能力。([OpenRouter 路由文档](https://openrouter.ai/docs/guides/routing/provider-selection)、[Vercel AI Gateway](https://vercel.com/docs/ai-gateway))
- **启示**：通用“多模型入口”已经高度竞争；自托管项目的价值必须落在托管方不愿/不能做的事上：数据面可控、账本可验证、私有部署、特殊合规、深度协议语义与可扩展性。

---

## 3. 冷门但高质量：值得研究的项目

这一节刻意避开只看星数，选择在协议、安全、推理路由或工程取舍上有独特价值的项目。

### 3.1 Agent Router（原 Envoy AI Gateway）：最值得研究的“Envoy 派”

- **身份变化**：Envoy AI Gateway 于 2026-09-10 更名为 **Agent Router**，从 Envoy 子项目转为 Agentic AI Foundation（AAIF）独立项目；仓库迁移到 `theagentrouter/agent-router`，CRD/API 组/CLI/镜像名保持不变，Apache-2.0。([官方公告](https://github.com/theagentrouter/agent-router/blob/main/site/blog/2026/2026-09-09-agent-router-announcement.md))
- **体量**：2.5k stars，Go 控制面 + Envoy/Envoy Gateway 数据面，项目前身始于 Bloomberg 与 Tetrate 的协作。([GitHub](https://github.com/theagentrouter/agent-router)、[AAIF 介绍](https://aaif.io/blog/agent-router-powerful-traffic-handling-for-agent-builders))
- **架构**：
  - 控制面通过 `AIGatewayRoute`、`AIServiceBackend`、`BackendSecurityPolicy`、`MCPRoute`、`QuotaPolicy` 等 CRD 配置；数据面由 Envoy 执行认证、路由、限流、重试/回退、MCP 多路复用。
  - 路由级 ExtProc 解析 body 中的模型、写入 header、清路由缓存；上游级 ExtProc 在**每次 attempt 内**做协议转换和上游鉴权，因此跨协议 failover 可行。([独立源码审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/gateway-anatomy.md))
  - MCPRoute 把多个 MCP Server 合成一个工具目录，按 JWT claims/CEL 做逐工具授权，默认拒绝（`Deny`）。([MCP 网关审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/mcp-agent-gateways.md))
- **强项**：Envoy 的流量治理与稳定性、K8s Gateway API 原生、稳定 v1beta1 API、跨提供商转换每次 attempt 重做、MCP 与模型统一入口、AAIF 中立治理。
- **边界（官方文档明确）**：
  - Token 用量在响应完成后才计入限额；已放行的流即使超出 token 限额也不会被中断，后续请求才会 429。([Usage-based Rate Limiting 文档](https://theagentrouter.ai/docs/capabilities/traffic/usage-based-ratelimiting/))
  - 回退/重试策略由 `BackendTrafficPolicy` 控制，不是 AI 网关自带默认；没有 Run 级租约、取消、步骤幂等或并发硬预留。
  - K8s 心智与配置量较大，更适合平台团队而不是单个 Agent 开发者。
- **启示**：**Envoy 把“流量”做到了极致，但“Agent Run 的经济学与失败语义”不是 Envoy 的强项**。个人项目直接基于 Envoy 会把大量精力花在配置/构建上；用轻量 Go 数据面把 Run 语义做深，或未来以 ExtProc 方式接入 Envoy，都是合理路线。

### 3.2 agentgateway：Agent 协议面的代表性项目

- **体量**：6.9k stars，Rust，Apache-2.0，Linux Foundation/AAIF 托管。([GitHub](https://github.com/agentgateway/agentgateway)、[文档](https://agentgateway.dev/docs/standalone/latest/documentation/about/introduction/))
- **能力**：一个数据面同时处理 HTTP/gRPC、LLM、MCP、A2A；MCP 工具联邦、stdio/HTTP/SSE/Streamable HTTP、OAuth；A2A 发现与协作；CEL RBAC；基于 Kubernetes Inference Extension 的 GPU/KV cache/LoRA/队列深度路由；OpenTelemetry。对 20+ 提供商列出原生/转换/本地估算三种支持状态。([官方文档](https://agentgateway.dev/docs/standalone/main/))
- **强项**：真正的 Agent 协议广度、Rust 性能/内存安全、K8s 与 Gateway API 兼容、开源治理中立、独立 UI。
- **边界**：
  - 它主要是**协议与流量平面**；“Run 级预算/失败语义/账本一致性”不是核心叙事，预算与花费控制更偏代理层配置。
  - 安全/治理的默认值需要仔细检查（如 MCP 授权规则为空时默认放行，这是独立审计发现；不同项目默认方向可能相反）。([MCP 网关审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/mcp-agent-gateways.md))
  - MCP 规范在 2026-07-28 已移除协议级 session 与 `initialize` 握手，转向无状态；任何以“长连接 session 状态”为卖点的设计都需要核对最新规范。([MCP 官方 changelog](https://modelcontextprotocol.io/specification/2026-07-28/changelog))
- **启示**：**MCP/A2A 连接与协议代理正在被 agentgateway、Agent Router 这类项目快速占据**。个人项目不要再做“又一个 MCP 代理”；更合理的是与它们互补，或在数据面之外寻找语义层。

### 3.3 IBM ContextForge：MCP 联邦与注册中心

- **体量**：5.0k stars，Python/FastAPI，Apache-2.0，更新活跃。定位是 AI Gateway + registry + proxy，站在 MCP、A2A、REST/gRPC API 前面，做统一发现、联邦、护栏、插件。([GitHub](https://github.com/IBM/mcp-context-forge))
- **强项**：传输覆盖广（HTTP、JSON-RPC、WebSocket、SSE、stdio、Streamable HTTP 等）；企业级注册/发现与联邦工具目录；插件扩展；IBM 背书。
- **边界**：不是 LLM 经济学/预算/路由器；Python 数据面的性能与资源占用需按场景评估；功能面很大，部署与治理成本较高。
- **启示**：MCP 控制面（发现、联邦、凭证）本身就是一个大产品。它与 LLM 网关是互补关系，不是同一个问题。

### 3.4 Lunar MCPX：Agent 原生 MCP 治理

- **体量**：511 stars，TypeScript，MIT 文件；定位是 Agent-native MCP Gateway for governance and security，提供按 consumer/client 的工具组 ACL、限流、审计日志等。([GitHub](https://github.com/TheLunarCompany/lunar))
- **亮点**：围绕“哪个 Agent/消费者可以调用哪些工具、调用多少次、留下什么审计”设计，安全模型比单纯代理更贴近企业需求。
- **注意**：独立审计指出其 README 提到生产环境高级能力需要商业平台，许可证文件与实际 gated 能力之间的边界不够清晰，采用前需核对。([MCP 网关审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/mcp-agent-gateways.md))
- **启示**：工具级授权、审计、消费者隔离是真实需求；也说明这类项目常见“开源核心 + 商业治理”的张力。

### 3.5 ToolHive：把 MCP Server 当作需要隔离运行的工作负载

- **体量**：2.4k stars，Go，Apache-2.0，Stacklok 出品；定位是运行和管理 MCP Server 的企业平台，不只是代理。([GitHub](https://github.com/stacklok/toolhive))
- **能力**：容器化运行 MCP Server；Virtual MCP 支持 Cedar 策略 + OIDC、按工具/用户限流（需要 OIDC）；与 K8s operator 集成。([MCP 网关审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/mcp-agent-gateways.md))
- **启示**：Agent 安全不仅是“模型调用预算”，还包括工具进程隔离、凭证和最小权限。一个 LLM 网关不应该试图包办这一层，但可以把 Run ID / 身份 / 策略上下文传给工具网关。

### 3.6 Pomerium：零信任身份代理的“顺手一击”

- **体量**：5.1k stars，Go，Apache-2.0，身份与上下文感知访问代理。([GitHub](https://github.com/pomerium/pomerium))
- **MCP 相关**：通过 `mcp_tool` 策略条件，按工具名精确/前缀/后缀/列表匹配，做允许/拒绝；复用其身份与访问控制体系。([MCP 网关审计](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/mcp-agent-gateways.md))
- **启示**：身份是 Agent 治理的天然基础。MCP 工具访问控制可能最终成为零信任代理/身份平台的一个能力，而不是独立网关的专属市场。

### 3.7 llm-d 与 Gateway API Inference Extension：路由的不是模型，是推理实例

- **体量**：llm-d 5.5k stars，Apache-2.0，CNCF 项目；Gateway API Inference Extension（GIE）818 stars，Apache-2.0，Kubernetes SIG Network。([llm-d](https://github.com/llm-d/llm-d)、[GIE](https://github.com/kubernetes-sigs/gateway-api-inference-extension))
- **机制**：Endpoint Picker 依据 GPU、队列深度、KV cache、LoRA 等为自托管推理副本打分；GIE 提案 0602 用分块前缀哈希近似匹配，把请求路由到前缀缓存命中更长的副本。**响应始终重新生成**，这不是响应缓存，只是降低 TTFT。([caching-economics](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md))
- **注意**：多副本 EPP 时前缀索引是内存态，命中率会下降；不同 adapter 不共享 KV cache。([同上](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md))
- **启示**：
  - 自托管推理路由与云端多模型网关是两个不同平面；
  - “前缀缓存亲和”对 Agent 长上下文非常关键，值得在 API 网关层作为 **Run 级路由不变量**（不要中途换供应商/模型族）来对待，而不是每请求贪心选最便宜。

### 3.8 aimux：极新的“统一接入层”样本

- **体量**：301 stars，Rust，MIT，2026-07 创建；提供 325 家 AI 服务商统一 API 与 8 种语言绑定，定位是访问层，不做 Agent 循环、RAG 或编排。([GitHub](https://github.com/arcships/aimux))
- **判断**：非常新、采用量低，不能当作生产依赖；但说明“提供商归一化”仍在被持续商品化，且新项目在用 Rust + 多语言绑定提高分发效率。
- **启示**：不要把“接入 300 家 provider”当作项目护城河；它更像基础设施商品。

### 3.9 其他值得知道的项目

- **RouteLLM**（5.8k stars，Apache-2.0，LMSYS）：训练/评估成本-质量路由器的研究框架，最后一次 push 为 2024-08-10。证明路由有研究价值，但生产落地需要评测、数据和持续校准，且不属于网关核心。([GitHub](https://github.com/lm-sys/RouteLLM))
- **Semantic Router**（4.1k stars，MIT，Aurelio Labs）：基于语义相似度的快速决策路由，活跃；可用于分类/工具选择，不是完整网关。([GitHub](https://github.com/aurelio-labs/semantic-router))
- **GPT-Load**（7.3k stars，Go，MIT）：多渠道/多凭据（含订阅账号）调度、故障转移、日志和用量；工程干净、issue 少，代表“key/账号池”这一细分需求，但商业模式和合规边界与纯 API 网关不同。([GitHub](https://github.com/tbphp/gpt-load))
- **CLIProxyAPI / OmniRoute 等 coding-agent 订阅路由**：需求真实且增长快，但把 coding CLI 的订阅/OAuth 额度包装成 API 往往触碰厂商 ToS，并伴随密钥泄漏、未授权访问等安全问题；不适合作为严肃求职项目的底座。([awesome-ai-gateway 的自托管清单](https://github.com/cuihuan/awesome-ai-gateway))

### 3.10 补充项目与时效纠偏（对照另一份方案后增补）

- **vLLM Semantic Router**（6.8k stars，Go，Apache-2.0，活跃）：定位 models/compute 的“决策层”，覆盖意图/难度/安全等信号驱动路由；它和 Gateway API Inference Extension（EPP、前缀/KV-cache 调度）是相邻但不同的项目，不能把两者的能力混写成同一个组件。([GitHub](https://github.com/vllm-project/semantic-router))
- **Katanemo Plano**（7.2k stars，Rust，Apache-2.0，活跃）：AI-native proxy/data plane，偏 LLM 路由、intent/prompt/guardrail、观测与 Agent 编排，不是 MCP 联邦网关；适合研究“把脏活下沉到代理层”的边界。([GitHub](https://github.com/katanemo/plano))
- **Tuskira ai-agent-gateway**（84 stars，Go，Apache-2.0，2026-10 创建）：同时治理 LLM 流量与 MCP 工具调用的早期开源网关；方向值得关注，但采用量低、很新，不宜当成熟依赖。([GitHub](https://github.com/Tuskira/ai-agent-gateway))
- **时效纠偏**：
  - **TensorZero**（11.7k）已于 2026-06-11 归档，不能作为活跃方案推荐；
  - **Grafbase Nexus**（`Nexus-Router/nexus`，Rust/MPL-2.0，440 stars）最后 push 为 2026-03-16，已约 9 个月无更新；其“上下文感知工具检索”可借鉴，不宜当活跃基础；([GitHub](https://github.com/Nexus-Router/nexus))
  - **RouteLLM** 最后 push 为 2024-08-10，属研究参考；
  - **SGLang Router** 不是独立仓库（`sgl-project/sglang-router` 不存在，路由/调度在 `sglang` 仓库内），应把它归入自托管推理栈而不是独立 AI 网关；
  - **Envoy AI Gateway** 已更名 **Agent Router** 并转入 AAIF；其 2025-12 的 Encrypted Session ID MCP 路由设计是**有状态 MCP 时代**的方案，在 [MCP 2026-07-28 无状态化](https://modelcontextprotocol.io/specification/2026-07-28/changelog) 之后只适用于 legacy/双时代兼容，不应作为 2026 之后 Agent 网关的中心假设；([更名公告](https://github.com/theagentrouter/agent-router/blob/main/site/blog/2026/2026-09-09-agent-router-announcement.md)、[旧版 MCP 路由设计](https://github.com/envoyproxy/ai-gateway/blob/4abfe58d2280a94f369ce1ae2616ab8316223d34/site/blog/2025/2025-12-08-mcp-routing.md))
  - **ENTERPILOT/ai-gateway-reproducible-benchmark** 真实存在但仅 7 stars、创建于 2026-08，只适合作为“自己写基准”的思路参考；独立基准应优先看 [cuihuan/llm-gateway-bench](https://github.com/cuihuan/llm-gateway-bench)。([GitHub](https://github.com/ENTERPILOT/ai-gateway-reproducible-benchmark))
- **可吸收的 Agent 治理点**：工具膨胀（Progressive Tool Search）、工具投毒（Schema Pinning）、Confused Deputy（逐工具 CEL 授权）、失控循环信号、影子流量与工具结果回放。这些更适合放在 **v1.1/v2 的 MCP/Agent 扩展**，不进入 Core v1；详细对照与取舍见 [03-alternative-proposal-review.md](03-alternative-proposal-review.md)。

---

## 4. 横向对比

> “预算机制”一列只描述开源/自托管可验证的部分；“Agent 特性”指 Run/会话/协议支持，不等价于生产完备度。标注“审计”的结论来自 awesome-ai-gateway 在固定 commit 上的源码阅读（版本锚点见 [sources.md](sources.md) §2），可能随版本变化；表中“默认重试 2 / 0”等精确数字同样以该审计版本为准，不是永久承诺。

| 项目 | 定位 | 数据面/控制面 | 预算/计费机制 | 流式失败/回退 | Agent / 协议特性 | 主要边界 |
|---|---|---|---|---|---|---|
| LiteLLM | 综合型 LLM 网关 | Python proxy + SDK / Admin UI + Postgres | 多层预算 + 预扣/对账；会话预算为事后检查，并发有缺口（issue #34732） | 审计版本默认重试 2；配置跨模型 fallback 时，流中失败用“前缀续写”（非真正恢复） | Agent 注册、session 迭代/预算、MCP 支持 | 体量/回归面大；计费边角多；许可证需核对 |
| Portkey Gateway | 高性能多模型数据面 | TypeScript / 商业控制面 | OSS 无完整花费账本；治理多在 SaaS | 默认重试 0；OSS 缓存进程内 | 护栏、MCP 客户端 | 开源边界 = 数据面为主 |
| Bifrost | 高性能 Go 网关 | Go / 内置治理 + UI | OSS 预算进程内、读后扣；熔断商业版 | 默认重试 0；首 chunk 前可重试，之后截断 | MCP / Agent 网关、语义缓存 | 治理状态跨副本/并发正确性弱 |
| Kong | 传统 API 网关 + AI 插件 | Lua/OpenResty / Kong 控制面 | OSS 无账本；高级限流/预算企业版 | 无 AI 级重试；流中不可恢复 | MCP 代理/ACL 企业版 | OSS AI 能力有限；企业分层 |
| APISIX | 云原生 API 网关 | Lua/NGINX / etcd | 以插件实现，AI 计费语义浅 | 依赖插件/上游 | `ai-proxy` 等 | 非 Agent 专用 |
| Higress | AI 原生云原生网关 | Envoy/Istio + Go Wasm / K8s | ai-quota 读后扣；token ratelimit 事后扣 | 依赖 Envoy/插件 | RAG、护栏、缓存、配额 | 插件顺序/缓存键/计量有真实缺陷 |
| TensorZero | 网关 + 观测/评估/优化平台 | Rust / 平台 | 统一观测与实验，非以预算为核心 | — | 观测/优化闭环 | **已归档**；平台型风险 |
| new-api / one-api | 分发与计费枢纽 | Go / Web 控制台 | 预扣/结算、渠道管理；有已知计费正确性问题 | 渠道重试/自动禁用 | 订阅/分组/多渠道 | 许可证（AGPL）/计费正确性/维护状态 |
| Agent Router | Envoy 派 Agent 网关 | Go 控制面 + Envoy / K8s CRD | Token 限流/QuotaPolicy；**响应完成后计费** | 回退/重试交给 Envoy BackendTrafficPolicy；每 attempt 重新转换 | MCP 联邦、A2A、Agent 工具治理 | 无 Run 级硬预留/取消/幂等；K8s 重 |
| agentgateway | Agent 协议数据面 | Rust / K8s + standalone | 代理层预算/花费控制，非账本核心 | 代理级重试/负载均衡 | LLM + MCP + A2A + 推理路由 | 广而偏协议层；Run 经济学非核心 |
| ContextForge | MCP/A2A/REST 联邦 | Python/FastAPI / 自带控制面 | 非 LLM 计费核心 | — | MCP 工具联邦、registry、插件 | 非 LLM 网关；体量大 |
| Lunar MCPX | MCP 治理网关 | TS | 工具级限流/审计 | — | 工具 ACL、消费者隔离 | 开源/商业边界；规模较小 |
| ToolHive | MCP Server 运行与治理 | Go / K8s operator | 按工具/用户限流 | — | 容器隔离、Cedar、OIDC | 不是 LLM 网关 |
| Pomerium | 零信任访问代理 | Go | — | — | 身份 + `mcp_tool` 授权 | 非 LLM 路由/计费 |
| llm-d / GIE | 推理实例调度 | K8s/Go | — | — | 前缀缓存/KV/队列/GPU 路由 | 非多供应商 API 网关 |
| RouteLLM | 路由研究框架 | Python 库 | — | — | 成本-质量路由 | 维护停滞；需评测数据 |

---

## 5. 源码级横切发现：六个系统性缺口

这一节是后面设计的直接依据。

### 5.1 预算：检查与扣减不是一个原子操作，流式请求天然“先上车后补票”

- **读后扣 / 事后扣**：Bifrost、Higress、Agent Router 等是在响应完成后才扣减/计费；并发请求会同时通过检查。Agent Router 官方文档甚至明确写出：已放行的流可以把 1,000 token 限额跑到 1,200，系统不会中断它。([Agent Router 文档](https://theagentrouter.ai/docs/capabilities/traffic/usage-based-ratelimiting/))
- **预扣也不等于安全**：LiteLLM 虽然预扣，但会话预算的实现是“检查已记录 spend → 成功后累加”，issue #34732 仍开放。([LiteLLM #34732](https://github.com/BerriAI/litellm/issues/34732))
- **多层级非整体原子**：即使每一层单独原子，跨 Key/Team/Project/Run 的集合如果不是同一事务，仍可能在失败路径留下部分预留。
- **我们的判断**：把“运行上限”作为硬约束，就需要 **保守预留 + 单事务多账户条件更新 + 幂等结算 + 未知结果保守挂账**。这是后端分布式事务/账本问题，而不是简单加一个 Redis 计数器。

### 5.2 缓存：位置决定是否绕过治理，缓存键决定是否安全

- 独立审计发现，在 Portkey OSS、Higress 等实现中，缓存命中可能绕过预算/护栏；LiteLLM 的历史 semantic cache 曾出现跨租户命中与修复后无法命中之间的摆动；多个网关的缓存键不含租户，或只按最后一条消息做向量。([gateway-anatomy](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/gateway-anatomy.md)、[caching-economics](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md))
- Prompt cache（供应商 KV/前缀缓存）与响应缓存完全不同：前者只省钱、最坏是更贵；后者会返回“自信的错误答案”。对 Agent，前缀通常很长，prompt cache 的省钱幅度很大，但**换模型/换供应商/改工具定义会击穿缓存**。([caching-economics](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md))
- **我们的判断**：这个项目**不做响应缓存/语义缓存**（正确性风险与租户隔离风险高，且不解决核心问题）；把 **Run 级路由固定 + 工具 schema 变化可观测 + 缓存 token 正确计费** 做好，比加一个 semantic cache 更有 Agent 针对性。

### 5.3 流式失败：要么静默截断，要么偷换模型续写

- 独立审计对 6 个网关的流式中断行为做了源码级检查（固定 commit）：多数在首段语义输出后失败时只能返回截断流；Portkey OSS 会吞掉错误、像正常结束一样关闭；LiteLLM 在配置 fallback 时用 fallback 模型“续写”已生成文本（重新提示、重复输入计费、拼接两个模型输出）；Kong/Envoy 由 nginx/Envoy 的传输语义限制，中途无法重试。([failover-reliability](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md))
- 截至调研，未发现 OpenAI/Anthropic 推理 API 文档提供适用于网关重试的幂等键；两家的 Python SDK 也不会把 idempotency key 发出去。因此设计不能假设“重试安全/免费”；一次重试可能是一次新的计费生成。若未来 provider 支持，网关仍要处理不支持该能力的 provider。([failover-reliability](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md))
- **我们的判断**：需要一个明确的 **“语义提交点”**：提交前可以透明 failover（不向客户端发 200/内容）；提交后不再切换，只用协议可见的错误终态结束，并把部分用量记账。这个边界应该是架构的一等公民。

### 5.4 计量：usage 语义比字段映射复杂

- OpenAI Chat Completions 流式必须由客户端在 `stream_options.include_usage` 中显式开启，否则没有最终 usage（网关若想计费必须自己注入并处理对客户端不可见的合成 chunk）；中断时可能拿不到 usage。Anthropic 流式是 `message_start` 种子 + `message_delta` **累计值**覆盖，且部分字段可选；缓存的“包含/不包含”语义在 OpenAI、Anthropic、Gemini、DeepSeek 之间各不相同；推理 token 在 OpenAI/Anthropic 是 output 的子集，在 Gemini 却可能是独立加项。([virtual-keys-metering](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/virtual-keys-metering.md))
- **我们的判断**：先定义**可计费的规范 usage 模型**，再由每个适配器做“输入归一化”；不能用 1:1 字段映射，否则缓存/推理计费必然出错。v1 只支持 OpenAI-compatible 与 Anthropic，避免一次吞下所有厂商语义。

### 5.5 幂等与重试：没有“免费的重试”

- 推理请求缺少可供网关依赖的 provider 幂等保证；网关超时后的重试可能产生第二次生成与第二次账单。同时，Agent 自己也会重试同一步骤（客户端超时、连接断开、进程重启），可能造成重复的模型调用/工具副作用。([failover-reliability](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md))
- **我们的判断**：
  - 客户端层面的 Step Idempotency：同一 Run 内同一个 key 不产生重复生成——已进入在途/可能已生成/终态后不再派发，只有确认未生成、未计费的瞬态失败才允许原子重试；
  - 尝试层面的记账：每次 provider dispatch 都是独立 attempt；模糊失败不能假装没发生，必须保留预留直到确认/超时；
  - 要诚实：网关无法让 provider 不重复计费，只能让账本与预算**看见并覆盖**最坏情况。

### 5.6 Agent 语义：有了“会话预算”，但还不是 Run 级运行契约

- LiteLLM 的 `max_budget_per_session`/`max_iterations` 是重要进步，但它把 session 挂在 agent 注册表和 trace id 上，默认 TTL 1 小时；预算是事后累加；没有 Run 的截止时间/取消传播/步骤幂等/路由固定。
- Agent Router 提供 token 限流与 MCP/A2A，但 token 计费在响应后；不管理一个 Agent Run 的生命周期。
- MCP 2026-07-28 已移除协议级 session/handshake，变得无状态；**“Agent 网关 = 有状态 MCP session 代理”的叙事已经过时**；真正的状态在 Agent 的循环与运行契约里，而不是 MCP 连接里。([MCP changelog](https://modelcontextprotocol.io/specification/2026-07-28/changelog))
- **我们的判断**：Run 是自然的状态边界：预算、步骤、截止时间、取消、路由固定、审计都在这个边界内；MCP 工具治理是另一个平面，v1 不做。

---

## 6. 商品化 vs 稀缺：项目应该站在哪

| 能力 | 现状 | 还值得做吗？ |
|---|---|---|
| 100+ 提供商统一 API / 协议转换 | 商品化；LiteLLM、Bifrost、Agent Router 等已做得很深 | 不作为差异化；Core v1 只做 1 个显式 usage/终态 profile，Anthropic 跨协议作为 v1.1 扩展 |
| 虚拟 Key、模型别名、基础限流 | 标配 | 作为配套能力，不展开 |
| MCP 代理/联邦/逐工具授权 | 快速商品化；AAIF 项目与安全厂商都在做 | v1 不做；未来可集成/扩展 |
| 响应缓存/语义缓存 | 争议大，正确性风险高，回报依赖负载 | 不做（至少不当卖点） |
| 智能成本路由/学习型路由 | 有价值但需要评测体系，效果高度依赖场景 | 不作 v1 核心；可作未来扩展 |
| 并发安全的 Run 级硬预算（跨流式/跨副本/崩溃） | 主流开源仍有明显缺口 | **核心楔子** |
| 流式语义提交点与安全 failover | 多数是截断或续写；缺少显式终态语义 | **核心楔子** |
| Step 幂等 + 尝试级账本 | 分散/不完整 | **核心楔子** |
| Run 路由固定与 prompt-cache 亲和 | 被每请求路由忽视 | **Agent 特色能力** |
| 使用量/失败/路由的 Run 级可审计性 | 观测平台有 trace，但账本关联弱 | **核心楔子** |
| 同 key 并发/重试的重复生成 | 推理缺少可靠 provider 幂等；多数网关没有 Step 级幂等/回放语义 | **核心楔子** |
| 自托管推理前缀缓存路由 | llm-d/GIE 在做，属另一平面 | 未来集成 |

---

## 7. 对求职项目的定位结论

**不要做**：又一个多模型代理、又一个 MCP 市场、又一个 semantic cache、又一个 Agent 框架。

**应该做**：一个 **Run-aware、correctness-first 的 AI Gateway**，用 OpenAI 兼容入口接入 Agent，核心承诺是：

> 给每个 Agent Run 一个**不会被并发、流式、重试和崩溃穿透的硬预算**；给每次流式生成一个**明确的失败边界**；给每个 Run 一条**可审计、可对账的账本**；同时保持对 Agent 长上下文友好的**路由固定与缓存亲和**。

两个必须在定位里讲清楚的边界：

- **Run 上限是委派预算，不是防绕过边界**：不信任的 Agent 只拿 run-scoped key（不能创建 Run），Project/Tenant 上限 + Run 创建策略才是外层约束；
- **失败终态依赖客户端校验终态**：网关保证“不发成功终态 ⇒ 未完成结算”，但 HTTP 200 之后无法改状态码，网关自身崩溃会留下无终态 EOF；这必须写进 README 与兼容性测试，而不是宣称所有 OpenAI SDK 自动识别。

这样，项目同时覆盖：

- **后端**：Go 并发与 HTTP/SSE、Postgres 事务与行锁、逐账户账本、幂等、租约/状态机、崩溃恢复、可观测性与凭证安全；
- **Agent**：循环预算、步骤/截止时间/取消、强 Step 幂等与回放、工具调用流式保真、prompt cache 亲和、Run 级审计与信任边界。

具体需求、第一性原理推导与架构设计见 [02-first-principles-and-design.md](02-first-principles-and-design.md)。
