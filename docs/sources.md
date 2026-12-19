# 来源与证据说明

> 访问/读取日期：2026-12-19（GitHub API 数据为当日快照）。本文件区分：**一手**（官方文档/规范/仓库 API/官方 issue）、**二手独立审计**（awesome-ai-gateway 的源码阅读与基准，非厂商、可复现但仍是他人结论）、**背景资料**（博客/媒体，只用于背景，不作为核心事实依据）。

## 1. 一手来源

| 主题 | 链接 | 类型 | 用途/备注 |
|---|---|---|---|
| LiteLLM 仓库 | https://github.com/BerriAI/litellm | GitHub API + 仓库 | 65.3k stars；许可证被识别为 Other（核心 MIT + 企业目录需核对） |
| LiteLLM 架构（Life of a Request） | https://docs.litellm.ai/docs/proxy/architecture | 官方文档 | 请求路径、Router fallback/retry、虚拟 Key、post-request 日志 |
| LiteLLM Agent Iteration Budgets | https://docs.litellm.ai/docs/a2a_iteration_budgets | 官方文档 | `max_iterations`、`max_budget_per_session`、trace-id；文档说明“成功后累加、下次调用前检查” |
| LiteLLM issue #34732 | https://github.com/BerriAI/litellm/issues/34732 | 官方 issue（open） | 会话预算并发穿越；2026-11-14 仍可复现；创建于 2026-07-26 |
| Portkey Gateway 仓库 | https://github.com/Portkey-AI/gateway | GitHub API + 仓库 | 13.5k stars，MIT，TypeScript |
| Bifrost 仓库 | https://github.com/maximhq/bifrost | GitHub API + 仓库 | 10.5k stars，Apache-2.0，Go；README 的厂商性能数字 |
| Kong 仓库 | https://github.com/Kong/kong | GitHub API + 仓库 | 44.5k stars，Apache-2.0（核心） |
| Apache APISIX 仓库 | https://github.com/apache/apisix | GitHub API + 仓库 | 17.5k stars，Apache-2.0 |
| Higress 仓库 | https://github.com/higress-group/higress | GitHub API + 仓库 | 9,995 stars，Apache-2.0 |
| TensorZero 仓库 | https://github.com/tensorzero/tensorzero | GitHub API + 仓库 | 11.7k stars；`archived=true`；最后 push 2026-06-11 |
| new-api 仓库 | https://github.com/QuantumNous/new-api | GitHub API + 仓库 | 53.7k stars，AGPL-3.0 |
| one-api 仓库 | https://github.com/songquanpeng/one-api | GitHub API + 仓库 | 37.6k stars，MIT；最后 push 2026-01-09 |
| Agent Router 仓库 | https://github.com/theagentrouter/agent-router | GitHub API + 仓库 | 2.5k stars，Apache-2.0，Go/Envoy；原 envoyproxy/ai-gateway |
| Agent Router 更名公告 | https://github.com/theagentrouter/agent-router/blob/main/site/blog/2026/2026-09-09-agent-router-announcement.md | 官方公告 | 2026-09-10 加入 AAIF；CRD/API/CLI/镜像名不变 |
| Agent Router 文档（AAIF 介绍） | https://aaif.io/blog/agent-router-powerful-traffic-handling-for-agent-builders | 官方文档 | 定位、Anthropic/OpenAI 模型与 MCP 统一入口、Envoy 底层 |
| Agent Router 用量限流 | https://theagentrouter.ai/docs/capabilities/traffic/usage-based-ratelimiting/ | 官方文档 | Token 计费在响应完成后；已放行流可超出限额；按请求/Token/CEL 成本 |
| Agent Router Provider Fallback | https://theagentrouter.ai/docs/capabilities/traffic/provider-fallback/ | 官方文档 | 回退由 `BackendTrafficPolicy` 控制；按优先级只尝试一次 |
| agentgateway 仓库 | https://github.com/agentgateway/agentgateway | GitHub API + 仓库 | 6.9k stars，Apache-2.0，Rust；LLM/MCP/A2A/推理路由 |
| agentgateway 文档 | https://agentgateway.dev/docs/standalone/main/ | 官方文档 | 提供商能力矩阵、MCP/A2A、CEL RBAC、GIE 推理路由 |
| IBM ContextForge 仓库 | https://github.com/IBM/mcp-context-forge | GitHub API + 仓库 | 5.0k stars，Apache-2.0，Python；MCP/A2A/REST/gRPC 网关/注册中心 |
| Lunar 仓库 | https://github.com/TheLunarCompany/lunar | GitHub API + 仓库 | 511 stars，MIT 文件；MCP 治理/安全 |
| ToolHive 仓库 | https://github.com/stacklok/toolhive | GitHub API + 仓库 | 2.4k stars，Apache-2.0；MCP Server 运行与管理 |
| Pomerium 仓库 | https://github.com/pomerium/pomerium | GitHub API + 仓库 | 5.1k stars，Apache-2.0；身份感知代理、MCP 工具策略 |
| llm-d 仓库 | https://github.com/llm-d/llm-d | GitHub API + 仓库 | 5.5k stars，Apache-2.0，CNCF |
| Gateway API Inference Extension | https://github.com/kubernetes-sigs/gateway-api-inference-extension | GitHub API + 仓库 | 818 stars，Apache-2.0，K8s SIG Network |
| aimux 仓库 | https://github.com/arcships/aimux | GitHub API + 仓库 | 301 stars，MIT，Rust，新项目；325 家提供商 |
| RouteLLM 仓库 | https://github.com/lm-sys/RouteLLM | GitHub API + 仓库 | 5.8k stars，Apache-2.0；最后 push 2024-08-10 |
| Semantic Router 仓库 | https://github.com/aurelio-labs/semantic-router | GitHub API + 仓库 | 4.1k stars，MIT |
| GPT-Load 仓库 | https://github.com/tbphp/gpt-load | GitHub API + 仓库 | 7.3k stars，MIT，Go |
| MCP 规范 2026-07-28 changelog | https://modelcontextprotocol.io/specification/2026-07-28/changelog | 官方规范 | 移除协议级 session/initialize/GET stream/resumability；stateless 化；MRTR；任务移入扩展 |
| MCP 传输概览 | https://modelcontextprotocol.io/specification/2026-07-28/basic/transports | 官方规范 | 消息方向、`_meta`、传输绑定、取消 |
| OpenAI Chat Completions streaming events | https://developers.openai.com/api/reference/resources/chat/subresources/completions/streaming-events.md | 官方参考（链接来自审计附录） | 流式事件与 usage 字段背景；实现前以当前官方文档 + fixtures 为准 |
| Anthropic streaming | https://platform.claude.com/docs/en/build-with-claude/streaming | 官方文档（链接来自审计附录） | `message_start`/`message_delta`/`message_stop` 与 usage 背景；P1 适配器实现前需复核 |
| Cloudflare AI Gateway | https://developers.cloudflare.com/ai-gateway/ | 官方文档 | 分析、日志、缓存、限流、路由/回退、护栏、策略等托管能力 |
| OpenRouter Provider Routing | https://openrouter.ai/docs/guides/routing/provider-selection | 官方文档 | 托管聚合器的 provider routing |
| Vercel AI Gateway | https://vercel.com/docs/ai-gateway | 官方文档 | 托管 AI Gateway 入口 |

## 2. 二手独立审计与基准（核心证据来自源码阅读）

`cuihuan/awesome-ai-gateway` 是一个独立、无厂商赞助的开源调研项目；以下章节在固定 commit 上阅读源码，并引用可复核的 issue/PR。它仍然是**他人审计**，我们未逐行复读每个 commit；因此正文中将其表述为“独立源码审计指出”，并优先用一手 issue/文档交叉验证关键结论。

| 文档 | 链接 | 用到的关键结论 |
|---|---|---|
| Gateway Anatomy | https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/gateway-anatomy.md | 11 阶段生命周期；缓存/预算/护栏顺序；LiteLLM 预扣为每计数器原子；Kong OSS 仅 6 个 AI 插件；Portkey/Higress 缓存可绕过预算；流式/计量失败案例 |
| Failover & Reliability | https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md | 六个网关默认重试/回退；首段语义输出后失败行为；LiteLLM 前缀续写式 fallback；推理请求缺少可靠幂等保证（审计证据/SDK 行为，非对所有 API 的永久断言）；健康检查偏差；429 契约差异 |
| Virtual Keys, Budgets & Metering | https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/virtual-keys-metering.md | 预留/读后扣/预扣三类机制；LiteLLM 会话语义与 open issue；Bifrost/Higress 读后扣；new-api/one-api 计费 bug；usage 语义/推理/缓存/崩溃窗口 |
| Caching Economics | https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md | 供应商 prompt cache 成本公式/写读倍数/最小前缀；缓存键与租户隔离；语义缓存风险；KV-cache 路由不是响应缓存；llm-d/GIE 前缀路由 |
| MCP & Agent Gateways | https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/mcp-agent-gateways.md | MCP 2026-07-28 无状态化；工具授权/同意/密钥代理/审计；各 MCP 网关对比；agentgateway 默认放行 vs Agent Router 默认拒绝；Lunar 开源边界 |
| README（主列表/基准） | https://github.com/cuihuan/awesome-ai-gateway | 项目清单与分类；LiteLLM/Bifrost/Portkey 性能测量（本地回环、非负载测试）；Bifrost 0.57ms、Portkey 1.27ms、LiteLLM 6.62ms（2026-11-30 run） |

> 性能数字说明：独立 harness 是“本地回环、顺序请求、非负载测试”的中位数开销，和厂商在 5k RPS 下的吞吐延迟不是同一方法。正文不把这两类数字直接比较，也不据此断言“所有负载下数据面都不是瓶颈”。

## 2.1 版本锚点（源码审计的 commit SHA）

awesome-ai-gateway 的文档链接会随 main 更新；下文断言中的源码级数字/行为以其文档附录列出的 pinned commit 为准（均取自各审计文档附录；未另行复读源码树，仅用于把“固定 commit”落到可核对 SHA）。版本升级后这些行为可能变化。

| 项目 | 审计文档中的 commit SHA | 日期（文档/提交） | 被本报告引用的行为 |
|---|---|---|---|
| LiteLLM | `c274cf321c5c35c629220a89bb497d15b56f870f` | 2026-07-29 | 请求生命周期、预扣/结算、会话预算、默认重试/fallback 续写 |
| Portkey Gateway | `669825cbe89ee51569918b8f78a9db486fd69dd4` | 2026-05-25 | OSS 数据面、缓存/重试/预算扩展点 |
| Bifrost | `e6952b6a7172658b2594208a59e064cd2b60b9cc`；治理相关 `39ba57350ce943160feef437eaf5cba52b0aedd5` | 2026-07-28 / 2026-07-29 | 插件顺序、流式/回退、进程内治理与预算读后扣 |
| Kong | `391ee48d3a68e8d0bbd0405ec1d02d75f768aa92` | 2026-07-22 | OSS 6 个 `ai-*` 插件、无预算账本、流中不可恢复 |
| Envoy AI Gateway（现 Agent Router） | `6722cca8d33896c4464c12f2de5aaf1238a569b6` | 2026-07-23 | ExtProc 路由/翻译/回退、MCPRoute 授权默认值 |
| new-api | `c27d1ef651c608dd8b9e60848a7e0f13a8619d9b` | 2026-07-29 | 预扣/结算、信任绕过、流式计费行为 |
| one-api | `8df4a2670b98266bd287c698243fff327d9748cf` | 2025-02-21 | 预扣泄漏、旧版估算/计费行为 |
| Higress | `c8b82797c51a97faca46e2ae12990453f5026802` | 2026-07-23 | ai-cache 阶段/缓存键、ai-quota 读后扣、护栏顺序 |
| agentgateway | `7cd564709f4834962d411e7a6219b30febdbd02f` | 2026-07-28 | MCP 授权规则为空时放行、MCP 审计细节 |

> 对应审计文档附录还包含每个文件的具体路径；如需逐行复核，请按上表 SHA 检出对应仓库。Agent Router 的“响应后计费”行为另有官方文档（一手）直接支持，不依赖二手审计。

## 2.2 对照另一份方案后的补充核查（均读取于 2026-12-19）

| 项目/资料 | 链接 | 快照/要点 | 用途 |
|---|---|---|---|
| vLLM Semantic Router | https://github.com/vllm-project/semantic-router | 6,770 stars，Go，Apache-2.0，最后 push 2026-12-19 | 增补为活跃的决策/路由层；与 GIE/llm-d 区分 |
| Katanemo Plano | https://github.com/katanemo/plano | 7,150 stars，Rust，Apache-2.0，最后 push 2026-12-13 | 增补为 prompt/intent/guardrail 代理；不是 MCP 联邦网关 |
| Tuskira ai-agent-gateway | https://github.com/Tuskira/ai-agent-gateway | 84 stars，Go，Apache-2.0，创建于 2026-10-01 | 早期 LLM + MCP 治理网关样本，采用量低 |
| Grafbase Nexus | https://github.com/Nexus-Router/nexus | 440 stars，Rust，MPL-2.0，最后 push 2026-03-16 | 说明“前沿”项目需核查维护状态 |
| RouteLLM | https://github.com/lm-sys/RouteLLM | 5,790 stars，Apache-2.0，最后 push 2024-08-10 | 研究参考，非活跃生产依赖 |
| ENTERPILOT benchmark | https://github.com/ENTERPILOT/ai-gateway-reproducible-benchmark | 7 stars，Python，MIT，创建 2026-08-20，最后 push 2026-12-15 | 基准思路参考；成熟独立基准见 cuihuan/llm-gateway-bench |
| cuihuan/llm-gateway-bench | https://github.com/cuihuan/llm-gateway-bench | 独立可复现的网关开销/保真度基准 | 性能数字的方法学参考 |
| Agent Router 更名公告 | https://github.com/theagentrouter/agent-router/blob/main/site/blog/2026/2026-09-09-agent-router-announcement.md | 2026-09-10 更名并加入 AAIF | 纠正“Envoy AI Gateway”旧称 |
| Envoy AI Gateway 旧版 MCP 路由设计 | https://github.com/envoyproxy/ai-gateway/blob/4abfe58d2280a94f369ce1ae2616ab8316223d34/site/blog/2025/2025-12-08-mcp-routing.md | 2025-12-08；有状态 MCP 时代的 Encrypted Session ID | 仅作为 legacy/双时代设计参考，MCP 2026-07-28 已无状态化 |
| Higress MCP filter 相关 PR/issue | https://github.com/higress-group/higress/pull/3922 · https://github.com/higress-group/higress/issues/4597 | MCP filter 内存重建、streamable HTTP sidecall 绕过 filter 链的讨论 | 说明 MCP 长连接插件仍在演进；具体架构断言需更多一手材料 |
| MCP 2026-07-28 规范 | https://modelcontextprotocol.io/specification/2026-07-28/changelog | 移除 session/handshake/GET stream/resumability；无状态化 | 协议时效性判断的一手依据 |
| OpenAI Python SDK `_base_client.py` | https://raw.githubusercontent.com/openai/openai-python/main/src/openai/_base_client.py | 2026-12-19 读取：`_http_stop_reason` 把 408/409/429/>=500 视为可重试；`x-should-retry:false` 可阻止重试 | 证明必须给终态 409 加 `x-should-retry:false`；支持 C10b 测试设计 |
| OpenAI Node SDK `client.ts` | https://raw.githubusercontent.com/openai/openai-node/master/src/client.ts | 2026-12-19 读取：重试分类与 `x-should-retry` 处理（同 Stainless 生成逻辑） | 交叉验证 Python SDK 行为；不把 DSL 头当作 HTTP 标准 |

> 标注说明：GitHub 数字为 2026-12-19 API 快照；“最后 push”是仓库级最近活动，不代表项目质量或生产采用度。SGLang Router 并非独立仓库（`sgl-project/sglang-router` 为 404），相关组件位于 `sgl-project/sglang`。

## 2.3 Java 技术栈核查（2026-12-19）

| 资料 | 链接 | 要点 | 用途 |
|---|---|---|---|
| OpenJDK JEP 491 | https://openjdk.org/jeps/491 | JDK 24 交付：`synchronized` 中阻塞的虚拟线程不再 pin 载体线程 | 解释为何选 JDK 25 LTS 而非只在 JDK 21 上规避 synchronized；ADR-0011 |
| JDK 25 LTS | https://openjdk.org/projects/jdk/25/ | 2025-09-16 发布，当前 LTS；包含 JEP 491/505/506 等 | 运行时基线 |
| JEP 474 / JEP 490 | https://openjdk.org/jeps/474 · https://openjdk.org/jeps/490 | JDK 24 起 ZGC 默认分代并移除 `ZGenerational` 选项；`-XX:+UseZGC` 即分代 ZGC | 纠正“`-XX:+UseZGC -XX:+ZGenerational`”在 JDK 25 上会得到 obsolete option 警告/无效的旧参数 |
| Spring Boot 4.2.0 | https://github.com/spring-projects/spring-boot/releases/tag/v4.2.0 | 2026-11-19 发布；当前 4.2.x 稳定线（M1 锁定 patch） | Web 框架基线；不采用过时的 3.4 作为新项目基线 |
| OpenAI Java SDK README | https://github.com/openai/openai-java#retries | 默认最多重试 2 次，包含连接错误/408/409/429/5xx；API 可通过响应头指示是否重试；5.x | C10b 主测 SDK；Java SDK 同样受 409 自动重试影响 |

## 3. 使用限制与未决问题

- GitHub stars 是当日快照，会变化；它不衡量许可证、维护质量、安全性或场景匹配度。
- 许可证：LiteLLM 的 GitHub 许可证字段为 `Other`（核心 MIT + 企业目录）；new-api 为 AGPL-3.0；Kong/Agent Router/agentgateway/Bifrost 等为 Apache-2.0；Lunar 的 MIT 文件与其 README 中的商业能力声明存在张力。采用/参考代码前应核对具体版本与目录。
- 协议行为的时效性：OpenAI/Anthropic 的流式事件、usage 字段、缓存与推理 token 语义可能变化；设计中的字段以当前官方文档/测试 fixture 为准，不把某一天的字段形状写死为永久契约。
- Provider 幂等：本报告的依据是“截至调研，审计未发现可用于推理网关重试的 provider 幂等键，且 OpenAI/Anthropic Python SDK 不发送幂等键”；这不等同于对所有 provider/所有端点作出永久性断言。设计不依赖 provider 幂等；若未来官方支持，可降低 `unknown_hold` 频率但不改变账本模型。
- 独立审计中涉及的网关行为可能已在新版本修复；例如 LiteLLM 的 spend buffer 关闭丢失 issue #34805 已于 2026-12-17 关闭，而 #34732 仍开放。正文只把仍与论点相关、且已核对状态的事实作为依据。
- 性能目标（p95/p99、并发流数量）是设计目标，不是已测结果；必须在实现后用可复现基准验证。
- 二手来源中关于厂商收购、融资、营收、市场份额等未经一手验证的背景信息未用于本报告的核心论证。
