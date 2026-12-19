# RunLedger：面向 Agent Run 的 AI Gateway —— 第一性原理、需求与设计

> 版本：v1.0 设计稿 · 2026-12-19  
> 项目代号：**RunLedger**（暂定名，强调“以 Run 为单位的账本与运行时契约”）  
> 前置阅读：[01-landscape-research.md](01-landscape-research.md)

---

## 0. 一页纸

**问题**：Agent 是一个会反复调用模型和工具的循环。它的花费、步数、运行时间会在循环内生地增长；一次 Run 往往由几十次流式模型调用、重试、工具调用和可能并行的子步骤组成。现有 AI Gateway 大多以“单次请求”或“单个会话计数器”为治理单元：

- 预算通常是“先读后扣”或“响应结束后记账”，并发/流式请求可以穿透上限；
- 流式响应在首段语义输出后失败时，要么静默截断，要么用另一个模型重放/续写，缺少可证明的失败语义；
- 推理请求缺少可供网关依赖的 provider 幂等保证（截至调研未发现 OpenAI/Anthropic 推理 API 提供，SDK 也不发送），客户端或网关重试可能造成重复生成与重复计费；
- Agent 的长上下文反复重发前缀，而每请求的“选最便宜模型”路由会击穿 prompt cache、改变行为，且很难审计。

**方案**：做一个 **OpenAI 兼容入口、以 Agent Run 为治理单元** 的 LLM Gateway。它给每个 Run 一个**并发安全的硬预算**、可取消的生命周期、可审计的账本；把“首段语义输出”定义为不可回退的提交点，提交前可透明故障转移，提交后明确报错并保守结算（有终态 usage 按实际，不完整 usage 按预留上限暂估）；在同一 Run 内固定路由以保持 prompt cache 亲和；拒绝静默替换模型、语义缓存和不可证明的“零成本重试”。

**差异化楔子**（不是“又一个 LiteLLM”）：

1. **硬预算不变量**：Postgres 单事务对**有上限**的 Tenant/Project/Run 账户做 `reserve-if-fits` + 逐账户 append-only 账本（无上限层级跳过热路径锁）；保守预留 + 真实结算 + 不完整 usage/未知结果保守入账；租约与 `resolve_unknown` 防止崩溃丢账；并发、流中断、进程崩溃都不会让新的调用越过上限。
2. **流式语义提交点**：延迟发送 200 响应头，首段语义输出前可重试/回退；之后不换模型，发流内错误对象且不伪造成功终态，绝不把截断伪装成成功（无终态 EOF 的客户端校验边界见 §6.4.3）。
3. **Step 幂等 + Attempt 账本 + 回放**：受治理调用强制 `Idempotency-Key`；同一 Run 内同一 key 不会造成重复生成——在途、可能已生成或已终态的 Step 不再派发；只有确认未生成、未计费的瞬态失败才允许同一 Step 原子重试。capture 开启时，已完成结果可回放；每次 provider dispatch 独立记账，模糊失败不假装没发生。
4. **Run 级路由固定**：首次派发前在准入事务中固定 provider/model/cache domain，稳态下整个 Run 的 Step 一致；回退是显式事件并标记缓存失效；工具 schema 变化可观测。
5. **Agent 行为信号（Runaway Loop Signal）**：网关在流式旁路已解析 `tool_calls`；在不引入 MCP/新中间件的前提下，对 Run 内重复的 `(tool_name, canonical_args)` 指纹发 `warn` 信号或按显式策略 `block`，在烧完预算前让 Agent 收敛。**它是启发式行为信号，不是硬保证；硬保证仍是预算/步数/截止时间。**
6. **可验证的工程性**：Java 25 + Spring Boot 4.2 + PostgreSQL 单一服务（可执行 jar/容器）；不引入 Redis/Kafka；用不变量测试、并发测试、崩溃注入、SSE fuzz、差分协议测试和故障注入来证明，而不是只列功能。

**v1 明确不做**：MCP 工具代理、工具执行、响应/语义缓存、学习型模型路由、Agent 框架、账单支付、多模态、模型托管、完整企业 IAM。原因见 §2.3 与 §9。

**成功的定义**：

- 在 100+ 并发 step 与多副本下，**任何新的 admission** 都满足 `spent + reserved + unknown_held + r ≤ limit`；若单步真实用量超过保守预留（`actual > reserved`），超出部分记录为 overshoot 并立即阻断后续 admission；
- 同幂等键并发重试只会产生一个在途派发；只有在确认未生成、未计费的瞬态失败后，才允许同一 Step 再次派发，且任一时刻至多一个 Attempt 在途；
- 崩溃注入后没有“账本里消失的花费”；未知结果按预留上限保守入账；
- 提交后中断的流，网关不发送成功终态标记；有终态 usage 合同时按实际结算，没有时按预留上限保守暂估（不释放余额）；
- v1 的 OpenAI Chat profile 协议差分测试通过：文本、流式、工具调用、usage 在声明范围内与基准一致；Anthropic 跨协议转换属于 v1.1（C13）；
- 受治理 Run 默认开启 capture（密文存储 + 短 TTL + 大小上限，可显式关闭）：同幂等键重试已完成的 Step 可回放原响应且不重新派发上游；关闭 capture 时该路径返回 409；
- 信任边界成立：run-scoped key 不能通过新建 Run 绕过 Project/Tenant 上限（见 §2.4）。

---

## 1. 第一性原理：从 Agent 的运行方式反推网关

### 1.1 六条不可回避的事实

| 编号 | 事实 | 为什么成立 | 直接后果 |
|---|---|---|---|
| F1 | **Agent 是闭环，资源消耗是内生的** | 下一步调用由模型根据上一步观察决定，循环次数事先未知 | 不能靠调用方自觉控制成本；必须有外部硬约束（步数、截止时间、预算），且约束必须由可信的授权方设置、不能被被约束方自行放宽 |
| F2 | **推理是计费、流式、成本后知的远程调用，且缺少可供依赖的 provider 幂等保证** | token 价格按输入/输出/缓存/推理等维度计费；usage 往往到响应末尾才完整；截至调研未发现 OpenAI/Anthropic 推理 API 提供可用于此场景的幂等键，SDK 也不发送 | 事前只能预留；事后必须对账；重试可能产生第二次真实生成与账单；不能假设“重试免费/安全” |
| F3 | **已经交给客户端的输出不可召回** | 客户端/Agent 可能已经基于部分文本或工具调用开始行动 | 失败恢复存在一个不可逆边界；边界前的重试是透明容错，边界后的“续写/换模型”是伪造一致性 |
| F4 | **预算/配额是并发下共享的可变状态** | 多个 step、多个副本、多个并发流同时竞争同一 Run/项目/租户额度 | “先查再扣”必然有 race；准入与扣减必须是同一个原子决策 |
| F5 | **上下文就是状态，长前缀会被反复重发** | Agent 每轮把系统提示、工具定义、历史消息再次发送；供应商 prompt cache 依赖稳定前缀与同一缓存域 | 每请求路由会击穿缓存；Run 内固定路由/缓存域是成本与行为一致性问题，不只是优化 |
| F6 | **网关是串行依赖，且能看到所有明文** | 所有 prompt、工具定义、密钥经过网关；多一个组件就多一个可用性/安全风险 | 必须低开销、依赖少、默认可审计但不默认存内容、账务失败时 fail-closed |

### 1.2 推导出的八条设计原则

1. **P1 · 治理 Run，而不只是请求。** Run 是一等资源：有预算上限、步骤上限、截止时间、租约、取消和审计；Step 是 Run 内的一次逻辑模型调用；Attempt 是 Step 的一次真实上游派发。
2. **P2 · 保守准入，真实结算，绝不静默丢钱。** 准入时按“输入上界 + 最大输出”预留；结算时按规范 usage 计费并释放差额；结果未知时按预留上限挂账，而不是释放。
3. **P3 · 首段语义输出是提交点。** 提交前客户端看不到 200/内容，可透明 failover；提交后不切换模型，只发协议可见的错误终态。
4. **P4 · 重试是新的计费生成；幂等必须显式。** 客户端用 Step 幂等键获得“不重复生成”的语义：在途/可能已生成/终态不再派发，只有确认未生成、未计费的瞬态失败才可原子重试；网关内部把每一次真实派发记成 Attempt；模糊失败的预留不能被当成“没发生”。
5. **P5 · 固定路由以保护缓存与行为，让切换显式化。** 首次派发前在准入事务中固定 route/cache domain，使并行 fan-out 也共享同一个 pin；回退只能在策略允许、提交前发生，并记录 `cache_affinity_broken`/`fallback_route_switch`；已在旧 route 上在途的 Step 显式记录。
6. **P6 · 账务 fail-closed，协议失败清晰。** 数据库不可用时不放行新请求；无法确认上游结果时保留/入账预留；协议不支持的能力直接 4xx 拒绝，不静默丢字段。
7. **P7 · 最小化一致性边界和活动部件。** 钱和生命周期只放在 Postgres 事务里；不要 Redis+DB 双写；流式路径不持有事务；单一可部署服务（Spring Boot 可执行 jar/容器）；可观测性不记录明文。
8. **P8 · Run 是受权委派单元，Project/Tenant 才是防绕过边界。** Run 级上限对该次运行是硬的，但一个有权创建新 Run 的 key 总可以开新 Run；因此把“创建 Run/设置上限”的权限与“在 Run 内调用”的权限分开：编排器创建 Run，Agent 拿 run-scoped key 只调用；不信任的 Agent 没有 `runs:create`。Project/Tenant 上限与 Run 创建策略共同兜底。

### 1.3 从原则到需求

| 原则 | 需求 | 核心机制 | 验证 |
|---|---|---|---|
| P1 | FR-01 Run 生命周期；FR-02 Run 硬预算；FR-10 取消/截止时间 | Run 表 + 租约/状态机 + 事务准入 + LISTEN/NOTIFY | C1、C6、C7 |
| P2 | FR-02 预算；FR-04 账本；FR-07 usage/价格 | 整数 micros、价格版本、reserve/settle、unknown hold、sweeper | C1、C2、C8 |
| P3 | FR-08 流式语义提交点 | 延迟响应头、prelude 缓冲、协议终态、post-commit 不 failover | C4、C5、C10 |
| P4 | FR-03 幂等与 Attempt 账本 | `(run_id, idempotency_key)` 唯一、请求 HMAC、Attempt 状态机 | C3、C2 |
| P5 | FR-09 路由固定/回退 | 逻辑别名→策略→route pin/cache domain、tools hash | C4、C11 |
| P6 | FR-04/FR-08/FR-13 | fail-closed、错误分类、显式 unsupported | C2、C5、C9 |
| P7 | NFR 全部 | Java 25 + Spring Boot + Postgres 单一服务、无事务跨流、无内容日志 | 基准测试、安全测试 |
| P8 | FR-12 授权与 run-scoped key；FR-02 外层上限 | API Key scope + Run 创建策略 + Project/Tenant 硬上限 | C12 |

---

## 2. 定位、用户与边界

### 2.1 一句话定位

> **RunLedger 是一个面向 Agent 的 LLM Gateway：把一次 Agent Run 变成有硬预算、有截止时间、可取消、可对账、失败语义明确的执行单元。**

### 2.2 用户与任务（JTBD）

| 角色 | 要完成的任务 | 当前痛点 |
|---|---|---|
| Agent 开发者 | 用 OpenAI SDK / 兼容客户端接入多家模型，并给一次 Run 设置预算/步数上限 | 不想在每个 Agent 里手写计费、重试、降级；不希望预算被并发或重试击穿 |
| 平台/后端工程师 | 给多个团队/项目提供模型访问、配额与审计 | 需要可验证的账本、租户隔离、低延迟代理和清晰故障语义 |
| 成本/财务负责人 | 知道一次 Run/项目/租户花了多少、花在哪个模型/缓存/推理上 | 账单与实际 usage 语义不一致；缓存/推理 token 计费错误难以发现 |
| On-call/安全 | 能取消失控 Run、定位失败、审计谁在何时调用了什么 | 流式失败被静默吞掉；取消无法跨副本传播；日志要么没有要么泄露 prompt |

### 2.3 非目标（v1 明确不做）

| 非目标 | 原因 |
|---|---|
| MCP / A2A 工具代理与工具执行 | agentgateway、Agent Router、ContextForge 等已经很强；MCP 2026-07-28 转向无状态；工具副作用需要独立的安全/幂等设计 |
| 响应缓存 / 语义缓存 | 返回错误答案的风险高；缓存键与租户隔离容易出错；Agent 上下文变化快，收益不稳定；不解决核心矛盾 |
| 学习型/自动模型路由、自动降级 | 需要评测数据与质量-成本校准；静默换模型会破坏缓存、行为一致性与可审计性 |
| Agent 框架/编排 | 项目是基础设施，不是 LangGraph 替代品；只提供 Run 契约和 OpenAI 兼容调用 |
| 计费支付、发票、订阅 | 只做“成本账本”；真实货币支付/税务是另一个合规产品 |
| 多模态（图片/音频/视频）、Batch、Embeddings、Responses API、Realtime | v1 聚焦 Chat Completions 的文本 + 函数工具 + SSE；不支持的能力显式 400 |
| 完整企业 IAM/SSO | v1 用 API Key scope + Admin Token；OIDC/RBAC 可作为后续 |
| 多地域 active-active、跨区域账本 | 单区域主库 + 多副本数据面；跨区域一致性是另一个问题 |

### 2.4 信任模型与授权边界（防止“新开一个 Run”绕过）

这是对“Run 级硬预算”最重要的限定，必须在设计里说清楚，否则治理是假硬的：

- **两类调用方，两类 Key**：
  - **编排器 Key（orchestrator）**：有 `runs:create`，可为一次任务创建 Run，并设置 `limit_micros` / `max_steps` / `deadline`；上限受 Key/Project 策略的 `max_run_limit_micros`、`max_run_steps`、`max_run_deadline_seconds` 约束，不能任意设定。
  - **Agent Key（run-scoped）**：绑定某个 `run_id`，只有 `chat:invoke`（以及可选的 `runs:read`/`runs:cancel`）；**不能创建新 Run**，不能修改 Run 的上限/路由；调用其他 Run 或已结束 Run 返回 403/409。Agent 进程即使被 prompt injection 控制，也无法通过“再开一个 Run”放大预算。
  - 兼容模式：若单个 Key 同时有 `runs:create` 与 `chat:invoke`，它创建的每个 Run 仍受 Key 的创建限制；此时 Run 上限对**被委托的这次执行**是硬的，但整体强制边界是 Project/Tenant 上限 + 创建策略。文档不把这种情况宣传成“不可绕过的安全边界”。
- **Run 创建策略**：Key/Project 可配置 `max_run_limit_micros`、`max_steps`、`max_deadline`、最大活跃 Run 数、单位时间创建次数；创建时校验 `limit_micros ≤ max_run_limit_micros`、Project/Tenant 是否有足够 headroom（可选严格模式：创建时检查 `limit_micros` 不超过其当前剩余额度，但不冻结全额）。租户/项目上限始终在每次 admission 时硬性生效，跨 Run 共享。
- **Run 上限的定位**：它是编排器对 Agent 一次执行的**委派预算**（也便于 SDK/Agent 提前规划与 402 处理）；**防绕过边界**是 Project/Tenant 上限 + `runs:create` 权限与创建策略。二者不是互相替代。
- **v1 实现范围**：Key scope、run-scoped key、创建限制策略、`runs:create` 与 `chat:invoke` 分离（FR-12）；测试 C12 覆盖“run-scoped key 不能创建 Run”“多个 Run 的总花费不能超过 Project/Tenant 上限”。

---

## 3. 使用场景与调用示例

### 3.1 核心场景

1. **研究 Agent 的预算刹车**：创建 $5、25 步、15 分钟截止的 Run；Agent 循环调用模型+搜索工具；第 9 步时剩余预算不足以覆盖“最坏输出”，网关返回 `402 run_budget_exceeded`，Agent 停止循环并总结。
2. **并发子步骤不超支**：Agent 在一个 Run 内并行发起 3 个 step；预算只够 2 个最坏情况预留，第 3 个立即被拒绝，而不是等响应回来才发现超支。
3. **网络抖动下不重复生成**：Agent 在 30s 超时后重试同一 step（相同 `Idempotency-Key`）；若原 step 仍在执行，网关返回 `409 step_in_progress` 而不再派发；若已完成且 Run 开启响应 capture，网关回放已完成响应；未开启 capture 则返回 `409 step_already_succeeded`。只有确认未生成、未计费的瞬态失败才允许同 key 原子重试。
4. **供应商提交前故障**：主供应商 429/连接拒绝；客户端还没看到 200 或内容；网关自动切换到备用供应商，客户端只看到一条正常流。
5. **提交后中断**：已输出 200 token 后供应商断流；网关不切换模型，发 OpenAI 风格的错误 chunk 并关闭（不发送 `[DONE]`）；没有终态 usage 合同时，账本按预留上限做保守暂估（不释放余额）；Agent 能识别失败并决定重试新 step，P1 再按供应商用量对账调整。
6. **Run 取消**：操作员取消 Run；两个副本上正在流式返回的 step 在 ≤2s 内被取消；已拿到终态 usage 的按实际结算，已派发但被中止且 usage 不完整的按预留上限保守入账；后续 step 立即被拒绝。
7. **缓存亲和**：同一 Run 固定使用 `openai/gpt-5.6-sol` 与其 cache domain；第 5 步工具定义新增一个工具，Run 摘要记录 `tool_schema_changed` 与缓存命中变化，而不是静默把 Run 切到更便宜的模型。

### 3.2 Agent 集成示例（Python，伪代码）

```python
run = client.runs.create(
    agent="research-agent@0.3.1",
    budget={"limit_micros": 5_000_000},      # $5.00
    limits={"max_steps": 25, "deadline_seconds": 900, "idle_ttl_seconds": 300},
    routing={"alias": "research-agent", "mode": "pin"},
    capture={"response": True},              # 默认开启；可显式关闭，关闭后已完成重试只能 409
)

step_index = 0                                # 只有成功完成一个 step 才递增
while step_index < 25:
    key = f"{run.id}-step-{step_index}"       # 重试同一 step 时 key 不变
    try:
        stream = openai_client.chat.completions.create(
            model="research-agent",           # 逻辑别名；首次提交后固定 route
            messages=messages,
            tools=tools,
            stream=True,
            max_tokens=1200,                  # 输出上界；网关据此预留
            extra_headers={"X-Run-Id": run.id, "Idempotency-Key": key},
        )
        assistant_message, tool_calls, finish_reason = consume_stream(stream)
    except BudgetExceeded:                    # HTTP 402, code=run_budget_exceeded
        messages.append({"role": "user", "content": "预算耗尽，请仅基于已有发现总结。"})
        break
    except StepInProgress:                    # HTTP 409, code=step_in_progress
        time.sleep(0.5)                       # 同一个 step_index/key；不会新派发
        continue
    except StepAlreadySucceeded:              # capture 关闭/过期时的 409；开启时不会走到这里
        raise RuntimeError("result unavailable: enable capture or inspect step status")

    if finish_reason == "tool_calls":
        messages.append(assistant_message)
        for call in tool_calls:
            result = execute_tool_idempotently(call)  # Agent/工具层负责副作用幂等
            messages.append({"role": "tool", "tool_call_id": call.id, "content": result})
        step_index += 1
        continue
    messages.append(assistant_message)
    step_index += 1
    break

client.runs.complete(run.id)                  # 或 cancel；进程崩溃时 idle TTL/截止时间兜底
```

> 官方 SDK 的自动重试会保留 `extra_headers`，因此也会复用同一个 `Idempotency-Key` 并落在幂等保护内；但若 SDK 重试时原请求仍在执行，会收到 `409 step_in_progress`，Agent 代码需要像上面一样用**同一个 key**退避重试，而不是递增 `step_index` 生成新 key。

> 关键边界：**网关保证模型调用的预算与派发语义，不保证工具副作用恰好一次**。工具执行需要 Agent 或未来的工具网关用 `tool_call_id`/业务幂等键自己保证；这是有意为之，避免用一个网关假装解决外部世界的事务。

---

## 4. 需求规格

### 4.1 功能需求

优先级：**P0 = Core v1 必须**；**P1 = v1.1 或后续**。范围切分与 stop line 见 §4.4。

| ID | 需求 | 优先级 | 验收标准（摘要） |
|---|---|---|---|
| FR-01 | **Run 生命周期**：`POST /v1/runs`、查询、heartbeat、complete、cancel；状态 `active / completed / cancelled / expired`；支持 `max_steps`、`deadline_at`、`idle_ttl_seconds`。 | P0 | cancel 幂等；cancel/expire 后新 step 立即拒绝；跨副本在途请求被取消（C7） |
| FR-02 | **层级硬预算与输出上限策略**：Run 必须有 `limit_micros`；Project/Tenant 可选上限（**仅 `limit_micros IS NOT NULL` 的账户参与热路径加锁/预留**）；整数 micros；策略含 `default_max_output_tokens`（建议 2048）、`max_output_tokens_cap`（建议 8192）、`min_output_tokens`（建议 256）、`allow_output_clamp`（opt-in，默认 false）；单事务按固定顺序 Tenant→Project→Run 做 `reserve-if-fits`。 | P0 | 并发下 `spent + reserved + unknown_held + r ≤ limit`；`actual > reserved` 记录 overshoot 并阻断后续准入；opt-in clamp 不超支且显式加头（C1、C1b、C2） |
| FR-03 | **Step 幂等与 Attempt 账本**：受治理调用必须携带 `Idempotency-Key`（缺失 400）；作用域为 Run；同 key 不同请求体冲突；Agent/SDK 重试不重复生成（在途/成功/可能已生成终态不再派发；仅确认未生成、未计费的瞬态失败允许同 Step 原子重试）；每个上游 attempt 独立记录/结算。 | P0 | 50 并发同 key 仅 1 次上游请求（C3）；每次 attempt 每个账户仅一条成功结算（C2） |
| FR-04 | **逐账户 append-only 账本与恢复**：每个账户每次状态转换一条不可变 ledger 条目（reserve/release/charge/unknown_hold/unknown_charge/adjust）；Attempt 租约；Sweeper 处理 `reserved` 释放、活跃→`unknown_hold`、到期 `resolve_unknown`、过期 Run；逐账户余额可由账本重建。 | P0 | 崩溃注入后无消失的花费；逐账户余额与账本对账一致（C2、C8） |
| FR-05 | **OpenAI 兼容入口**：`POST /v1/chat/completions`；支持文本、system/user/assistant/tool 消息、函数工具、stream 与非 stream；`Idempotency-Key` 必填；输出上限（`max_tokens`/`max_completion_tokens`）必须有效（客户端指定或策略默认）；错误响应提供 `x-should-retry` 契约。 | P0 | OpenAI Java SDK（主）与 Python/TS（交叉）直连；终态 409 不被自动重试、step_in_progress 可退避重试（C10/C10b）；工具调用流式差分通过 |
| FR-06 | **上游协议 profile（v1）**：每个 route 显式声明 `usage_profile` 与 `terminal_mode`；v1 只实现 OpenAI Chat Completions profile（文本 + 函数工具、stream/non-stream、cached/cache_write/reasoning usage 字段）；未声明的 profile（如 DeepSeek 的缓存字段）拒绝而不是静默按未缓存处理。 | P0 | OpenAI Chat profile 差分/表驱动测试（C8/C10）；未知 profile 返回 400/422 拒绝 |
| FR-07 | **Usage 归一化与价格快照**：规范 usage 区分未缓存输入、缓存读、缓存写、输出、推理（信息性）；每个 Attempt 固定 price book 版本；整数 micros 计费。 | P0 | 供应商原始 usage fixture 的表驱动测试逐项精确（C8） |
| FR-08 | **流式语义提交点**：不提前向客户端发 200/内容；首段语义输出前可重试/回退并丢弃缓冲；提交后故障发错误终态、不发成功终态、不换模型；不静默截断。 | P0 | 提交前故障对客户端透明（C4）；提交后故障有错误终态且被记账（C5） |
| FR-09 | **Run 级路由固定与显式回退**：逻辑别名映射到策略/候选；首次派发前的准入事务用 Run 行锁 + `COALESCE` 固定 route/cache domain（并发首步共享同一 pin）；提交前回退改变 cache domain 时必须条件更新 pin 并记录事件，旧 route 上的在途 Step 显式记录；工具定义 hash 变化记录；被动熔断。 | P0 | 稳态下所有 Step 使用同一 pin；并发 fan-out 首步不分裂（C11）；允许回退时事件与账本正确（C4） |
| FR-10 | **取消、截止时间、断连语义**：Run 取消/到期取消在途；**已派发的 Step 与客户端连接解耦**（受 per-replica `detached_stream_limit` 约束）——客户端断开后在有名额时继续到终态并结算/捕获，无名额时取消并按不完整 usage 保守暂估；仅未派发阶段或显式取消才中止；取消/截止上下文传播到上游 HTTP 请求。 | P0 | 客户端断开且有名额 → 上游继续/结算/可回放；名额耗尽 → 上游被取消且账务保守入账；显式 Run cancel 在所有副本取消上游（C6、C7） |
| FR-11 | **可观测与 Run 摘要**：OTel span（run/step/attempt）、Prometheus 指标、`GET /v1/runs/{id}`（预算/步骤/route/usage/cost/timeline）、`GET /v1/runs/{id}/attempts` 审计；默认不记录消息/工具参数明文。 | P0 | Trace 能关联到 run/step/attempt；摘要与账本一致（C8） |
| FR-12 | **最小控制面与授权**：Tenant、Project、API Key（scope：`runs:create` / `chat:invoke` / `runs:read` / `runs:cancel`；支持绑定单一 `run_id` 的 run-scoped key 与创建限制）、Provider、Route（含 profile）、Alias/Policy、Price Book；Admin 端口与数据面端口分离；密钥只显示一次/加密存储。 | P0 | Key 泄漏面检查；run-scoped key 不能创建 Run；Admin 未授权访问失败；配置变更可审计（C12） |
| FR-13 | **安全与隐私**：API Key 哈希存储；Provider 密钥 AES-256-GCM 加密；SSRF 防护；请求体/流缓冲上限；日志/Trace 脱敏且默认不记录 prompt/响应正文；capture 是独立、加密、短 TTL、可显式关闭的幂等回放存储。 | P0 | 安全测试通过；日志/Trace 中不出现 prompt/密钥；capture 密文/TTL/关闭行为（C12） |
| FR-14 | **已完成 Step 的幂等回放（capture）**：受治理 Run 默认开启 capture（可显式关闭）；同 key 重试已成功 Step 不再派发上游，按原协议回放存储的响应；**默认单步上限 1 MiB、硬上限 4 MiB；per-replica 捕获内存预算；独立 DB 连接池/短事务，绝不进入结算事务；TTL 清理**。 | P0（Core v1） | 回放不再派发上游且无新账本条目；capture 显式关闭/过期/超限返回 `409 step_already_succeeded`；capture 写入独立于账本事务；内存/孤儿流有界（C3/C6/C12） |
| FR-15 | **子 Run / 预算委派**：`parent_run_id` + 从父 Run 原子划转预算、级联取消、子 Run 独立上限。 | P1 | 父子余额守恒、取消级联 |
| FR-16 | **工具/MCP 策略接入**：将 `run_id`/身份/预算上下文传给外部 MCP 网关；只做集成与策略上下文，不做工具代理本体。 | P1 | 与 agentgateway/Agent Router/ContextForge 的集成示例 |
| FR-17 | **Anthropic Messages 上游适配器**：请求/流式/工具/usage 转换；`message_start` 种子 + `message_delta` 累计值合并；cache 5m/1h 字段；把 Anthropic 语义映射到 OpenAI 兼容客户端。 | P1（v1.1） | C13 跨协议差分测试；不完整 usage 保守规则复用 |
| FR-18 | **Runaway Loop Signal（Core v1 的 Agent 行为信号）**：从成功的流式 assistant 输出提取已完成 tool_calls 的 `(name, canonical_args)` HMAC 指纹；在 Step t 的结算事务（持 Run 行锁）内写入指纹并评估最近 `window`（默认 8）条中同一指纹是否出现 ≥ `threshold`（默认 3）次，置 `loop_suspected_at`；`block` 模式同时置 `loop_blocked_at`，在 Step t+1 准入/重试前返回 `409 run_loop_detected`（`x-should-retry:false`），不扣预算不派发；Step t 本身照常完成结算。策略 `off | warn（默认）| block` 在 Run 创建时快照。**只是启发式信号：不替代预算/步数/截止时间，不做语义循环或工具错误风暴判断（P1）。** | P0（Core v1） | 重复/不同参数/不同工具/窗口淘汰；warn 不阻断且可观测；block 跨步阻断、无预算消耗、SDK 不重试；已完成 Step 回放不受阻断（C11b） |

### 4.2 关键需求的精确语义

**预算“硬”的含义**：

- 对**新的 admission** 严格：只要某账户 `spent + reserved + unknown_held + 本次预留 > limit`，事务回滚，不发上游。
- 对**已发生的单步用量**，由于输入 token 估算上界可能低于供应商实际计数，或供应商未遵守输出上限，可能出现 `actual > reserved`；此时**不能拒绝结算**，而是记账、设置 `overshoot_micros`、使后续 admission 失败，直到余额恢复。
- **usage 不完整时不乐观释放**：只有拿到 profile 定义的终态 usage 合同才按实际结算；中断/取消/未收到终态 usage 时按预留上限保守暂估（`incomplete_usage`），P1 再对账；`message_start`、中途累计值、已转发文本都不构成终态合同。
- Run 上限是**上限/封顶**，不是预付款托管：创建 Run 不冻结全部金额；每个 Step 才真正做预留。换言之，Run 可以成功创建但第一步就被拒绝，如果租户/项目余额不足。
- **Run 上限是对一次被委派执行的硬约束，但不是防绕过边界**：能创建新 Run 的 Key 可以开新 Run；因此不信任的 Agent 应只拿 run-scoped key，Project/Tenant 上限与 Run 创建策略才是外层强制边界（见 §2.4）。

**幂等语义**：

- 受治理调用**必须**携带 `Idempotency-Key`（缺失 `400 idempotency_key_required`），使官方 SDK 的自动重试默认受保护；键作用域 `(run_id, idempotency_key)`；请求体（含 tools、model 别名、stream 等）做规范化后计算 HMAC-SHA256，与 Step 关联。
- 同 key + 不同 HMAC → `409 idempotency_key_reuse`。
- 同 key + 同 HMAC：
  - 原 Step `in_progress` → `409 step_in_progress`（`x-should-retry: true`、短 `Retry-After`）；所有终态 409 一律附带 `x-should-retry: false`（OpenAI Java/Python/TS SDK 默认会重试 409，见 §6.9）；
  - `succeeded` → 若 Run 开启 capture 且回放数据可用，回放已存储响应（不派发、不记账）；否则 `409 step_already_succeeded`；
  - `retryable_failed`（所有尝试均确认未生成/未计费，属于可重试的瞬态失败，且不存在可能已计费的歧义尝试）→ 允许用同一 Step 重新尝试（一次新的预留/attempt，不占新步骤名额）；
  - `failed / interrupted / aborted`（曾派发或结果不明/已中止）→ `409 step_terminal_no_retry`；Agent 需用**新的 key** 发起新 Step。
- **重试路径的并发控制**：同 key 命中 `retryable_failed` 时，必须先在一个事务里用 `UPDATE steps ... WHERE state='retryable_failed'` 原子认领（置为 `in_progress`），再重新预留/插入新 Attempt；只有一个并发请求能认领成功，其余返回 `409 step_in_progress`。这一步防止“两个并发重试都看见 retryable_failed，各自派发一次”。
- 不提供“无幂等键”的受治理调用降级路径（v1 强制要求）；这样不存在“SDK 自动重试绕过幂等”的默认漏洞。若未来需要匿名/无状态模式，必须显式使用另一个不计入 Run 的端点，并清楚标注不受幂等保护。
- **客户端断连不等于取消 Run**：若 Step 已派发，网关让上游 Attempt 在 `deadline_at`/Run 截止时间内继续到终态并结算（受治理 Run 默认开启 capture，保存加密响应供同 key 重放；显式关闭 capture 则无回放）；客户端重连后用同一 key 查询：在途返回 409，成功后回放（无 capture 则 409），绝不自动重复生成。只有显式 `cancel`、Run deadline/idle 到期或未派发阶段的失败才会中止 Attempt。需要“客户端断开即取消”的成本优先模式作为 P1 策略（`on_client_disconnect=cancel`，默认 `continue`）。

**Run 状态**：

| 当前 | 事件 | 新状态 | 行为 |
|---|---|---|---|
| — | `POST /v1/runs` | `active` | 创建 Run 与预算账户；记录策略/别名；具体价格在每次 Attempt 准入时固定 |
| active | `complete` 且无活跃 Attempt、无未决 `unknown_hold` | `completed` | 关闭；不再准入；未使用余额保留为可查询记录，不再可用 |
| active | `complete` 且仍有活跃 Attempt 或未决 `unknown_hold` | 保持 active，409 | 返回在途/待决列表；等待或先 cancel（cancel 后仍由 `resolve_unknown` 完成挂账） |
| active | `cancel` | `cancelled` | 原子更新 + NOTIFY；取消在途；不再准入；cancel 幂等 |
| active | 硬 deadline 到 | `expired` | 同取消语义（取消在途）；sweeper 或定时器触发 |
| active | idle TTL 到，且无活跃 Attempt / 未决 `unknown_hold` | `expired` | 同取消语义；若仍有活跃 Attempt 或未决挂账，则等它们结束（硬 deadline 仍会强制取消） |
| cancelled/completed/expired | 任意 | 不变 | 后续 step 409/402 视原因；状态不可逆（v1） |

### 4.3 非功能需求

| ID | 类别 | 要求 / 初始预算（需用基准验证） |
|---|---|---|
| NFR-01 | 正确性 | 预算不变量、Attempt 单次结算、Step 不因重试重复生成（在途/终态不再派发；瞬态未计费失败可原子重试）；任何内部错误不得导致无记录地放行上游调用 |
| NFR-02 | 兼容性 | OpenAI Chat Completions 受支持子集；SSE 事件在任意 TCP 分片下解析正确；工具调用逐字节/语义保真（C10） |
| NFR-03 | 延迟 | 目标：非流式在 200 RPS、本机/同机房 Postgres 下网关引入 p95 ≤ 20ms、p99 ≤ 50ms；流式提交后每个事件网关引入 p99 ≤ 5ms；提交前只缓冲元数据（上限 256 KiB） |
| NFR-04 | 并发 | 目标：单副本 ≥ 500 个并发 SSE 流；在 CI 规格机器上内存有界；不因一个慢客户端阻塞其他流 |
| NFR-05 | 可用性/降级 | Postgres 不可用时新 admission fail-closed（503），不派发；数据面崩溃后，活跃 Attempt 租约过期由 sweeper 转 `unknown_hold`/释放（`reserved` 态）并恢复；优雅停机 |
| NFR-06 | 隐私/安全 | 默认日志/Trace 不含 prompt/工具参数/响应正文；capture 为独立加密短期幂等回放存储（默认开启、可显式关闭、TTL/大小上限）；密钥加密；管理面隔离；请求体与 prelude 缓冲有上限 |
| NFR-07 | 可运维 | 单个 Spring Boot 可执行 jar/容器（Flyway 迁移随启动执行；admin 端点/独立 profile）；`/healthz`、`/readyz`、`/metrics`；结构化日志 |
| NFR-08 | 可扩展 | 新 provider 只需实现 canonical adapter；不修改 ledger/streaming 内核 |

### 4.4 范围切分：Core v1（可展示）vs v1.1

> 经验估计：**Core v1 约 6–8 周兼职 / 3–4 周全职**；v1.1 再加 2–3 周。一个人做项目，最大的风险是范围失控；以下清单是权威范围，§8 里程碑、README 必须与它一致。

**Core v1（必须完成并展示；P0 的核心）**：

- Run API；Run + Project + Tenant 三层硬预算；逐账户 reserve/settle；Step 强制 `Idempotency-Key`、幂等快速路径、原子重试认领；capture 回放（密文 + TTL）。
- OpenAI 兼容入口 + **OpenAI Chat profile** 上游（另加 scriptable mock provider）；route 声明 `usage_profile`/`terminal_mode`；usage 归一化与价格快照；输出上限策略默认值 + opt-in `allow_output_clamp`；`x-should-retry` SDK 错误契约。
- 流式延迟提交、提交前 failover、提交后显式错误终态、不完整 usage 按预留上限保守暂估。
- 租约、`unknown_hold`、`resolve_unknown`、Sweeper；Run 取消/截止时间；客户端断连 continue 语义 + 有界孤儿流；Run pin / 工具 schema hash / 被动熔断。
- **Runaway Loop Signal（FR-18，warn 默认 / block 可选）**：从流式 `tool_calls` 记录指纹，在下一 Step 准入前检测重复工具调用；零新中间件，不替代硬上限。
- 基础 OTel/Prometheus、Run 摘要与审计、最小 Admin/seed 配置、trust model（run-scoped key 与 scope）。
- 测试 **C1–C12（含 C1b/C6b/C10b/C11b；C13 除外）** + 一个循环 Agent 演示 + 一份可复现的基础基准/故障注入报告。

**v1.1（P1；时间允许再做，不影响 Core 成立）**：

- Anthropic Messages 适配器（FR-17 / C13）与 provider-specific usage profiles（DeepSeek 等，逐 profile fixtures）；
- 进行中请求的 live attach、子 Run 预算委派、`max_inflight`、共享熔断；
- 自动缓存断点规划、MCP/工具策略集成、`on_client_disconnect=cancel` 成本优先模式；
- 完整 Admin CRUD/UI、更细的 OTel、完整负载与 soak 基准。

**对照另一份方案后保留为 v1.1/v2 的候选（不进入 Core v1）**：

- **MCP 工具治理 sidecar**：Schema Pinning + 审批工作流、逐工具 CEL 策略、渐进式工具发现（`search_tools` 元工具）。三选一做深，优先“Schema Pinning + 审批 + 逐工具授权”，与 agentgateway/Agent Router 等现有 MCP 数据面集成；**不在 Core v1 内重做 MCP 联邦**。注意 `readOnlyHint` 只是下游提示、不是可信证明；CEL 正则不能当 SQL 安全边界；渐进式发现需要客户端显式开启。
- **进阶版 Runaway Loop Guard（Core v1 精确重复信号的扩展）**：利用下一轮请求中的 `role=tool` 结果或外部工具平面识别“工具连续报错仍重试”、无进展循环、按工具配置豁免规则、上下文暴涨斜率；基础版（精确重复 tool_calls 指纹，warn 默认 / block opt-in）已进入 Core v1（FR-18），见 §6.10。它仍不能替代预算/步数/截止时间。
- **自托管前缀亲和**：对同模型自托管副本使用有界负载一致性哈希（前缀 hash + in-flight 上限），可与 GIE/llm-d 集成；云端供应商仍使用 Run 级 route pin（缓存域是 provider/account/workspace，而非物理节点）。注意保留工具定义原始顺序，不用“排序后的 Schema”发上游。
- **异步遥测管线**：Ring Buffer + Worker Pool + OTel GenAI；队列满时优先丢大字段 trace，**计费/错误事件不丢**（账本仍在 Postgres 同步事务）。ClickHouse 只在有真实吞吐需求时引入，Core 用 Postgres 聚合即可。
- **Shadow Routing + Tool-Mock Replay（R&D）**：采样与每租户影子预算上限；回放时读取记录的“真实工具结果”注入，固定模型版本/参数，只重放 LLM 决策。称其为 **Tool-Mock Replay / 版本化回放评估**，不承诺 LLM 输出 bit-for-bit 确定；不进入核心请求链路。

**Stop line**：C1–C5、C8、C12 未通过前，不开始 Anthropic、完整 Admin、UI 或“多接几家 provider”；先把账本/幂等/流式语义跑通。

---

## 5. 架构设计

### 5.1 系统上下文

```mermaid
flowchart LR
  subgraph Clients[调用方]
    AG[Agent / OpenAI SDK]
    AD[Operator / Admin CLI]
  end

  subgraph RL[RunLedger 单服务 / 多副本（Spring Boot）]
    DP[Data Plane<br/>Auth · Run/Step 编排 · SSE Proxy]
    CP[Control Plane API<br/>Admin]
    RT[Router<br/>别名 · 策略 · 固定/回退]
    LG[Ledger<br/>reserve / settle / unknown]
    PA[Protocol Adapters<br/>OpenAI Chat profile (v1)<br/>Anthropic (v1.1)]
    WK[Recovery Worker<br/>advisory lock leader]
    OB[OTel / Prometheus]
  end

  PG[(PostgreSQL<br/>runs · steps · attempts<br/>budget_accounts · ledger)]
  P1[OpenAI Chat profile API]
  P2[Anthropic Messages API (P1)]

  AG -->|OpenAI Chat Completions + X-Run-Id| DP
  AD -->|admin :9090| CP
  DP --> RT --> LG
  LG <--> PG
  DP --> PA --> P1
  PA -.-> P2
  DP <-->|LISTEN/NOTIFY 取消| PG
  WK --> PG
  CP --> PG
  DP --> OB
```

### 5.2 组件职责

| 组件 | 职责 | 明确不负责 |
|---|---|---|
| Data Plane | 认证、解析请求、Run/Step admission、调用 Router/Ledger、维护上游 HTTP/SSE、传播取消、输出协议错误终态 | 不做业务 Agent 编排、不执行工具、不做响应缓存 |
| Protocol Adapters | v1：OpenAI Chat profile 的请求/流式/usage 解析与校验；v1.1：Anthropic Messages 互转；拒绝未声明 profile/能力 | 不访问账本、不决定路由 |
| Router | 逻辑别名→策略→候选 route；Run pin；提交前 failover 决策；被动健康/熔断 | 不做学习型路由；不修改 prompt |
| Loop Guard | 从成功 Step 的流式 tool_calls 提取 HMAC 指纹、窗口计数，warn/block；零新中间件 | 不执行工具、不看工具结果（P1）、不做语义循环理解；不替代硬上限 |
| Ledger | 价格计算、事务性预留/结算、unknown hold、账本写入、余额与账本重建校验 | 不持有长事务、不负责 HTTP 流 |
| Control Plane | 管理 Tenant/Project/Key/Provider/Route/Alias/Policy/PriceBook；审计 | 不参与数据面请求转发 |
| Recovery Worker | 选主（advisory lock）、租约扫描（`reserved` 释放 / 活跃→`unknown_hold`）、`resolve_unknown` 入账、过期 Run、逐账户账本重建校验 | 不做主动供应商健康探测（passive health only） |
| Observability | OTel GenAI span、Prometheus 指标、结构化日志；敏感字段过滤 | 不存储 prompt/响应正文（默认） |

### 5.3 技术选型与理由

**Java 25 LTS + Spring Boot 4.2.x（Spring MVC + 虚拟线程）+ PostgreSQL 16+ + pgjdbc + HikariCP + JdbcClient（或 jOOQ，二选一）+ Flyway + OkHttp；Micrometer/Prometheus + OTel Java；仅此而已。完整约束见 [ADR-0011](adr/0011-java-runtime-and-web-stack.md)。**

| 选择 | 理由 | 放弃的替代方案 |
|---|---|---|
| **Java 25 LTS + 虚拟线程**（备用 JDK 21 LTS） | JDK 24 的 JEP 491 基本消除 `synchronized` pinning；JDK 25 为当前 LTS，虚拟线程让阻塞式 JDBC/上游读代码保持可读；Java 后端岗位基数大，结合本项目可深挖 JVM/GC/MVCC | Go（部署更轻，但语言与求职主栈不符，深挖 Go 底层反而分散）；Rust（开发成本高，本项目瓶颈是正确性）；Python（并发/代理部署不占优） |
| **Spring Boot 4.2.x + Spring MVC + 原生 `HttpServletResponse` 流式写** | 虚拟线程开启后，Servlet 阻塞模型足够承载长连接 SSE；延迟提交点必须由我们自己控制，不能用会提前 commit 的 `SseEmitter`/`StreamingResponseBody`；C4 在真实容器验证 | WebFlux + R2DBC（流式响应式与 JDBC 行锁/事务/LISTEN-NOTIFY 组合复杂）；纯 Jetty/Undertow 手写 handler（仅当 MVC 提交语义无法满足时的回退） |
| **OkHttp 作为上游客户端** | 原生支持 per-read timeout（idle-chunk 超时）与 `Call.cancel`，SSE body 可按块读取；`followRedirects(false)` 显式关闭自动重定向 | `java.net.http.HttpClient`（可行，但需自建 idle/首语义超时与取消竞态）；Spring `RestClient`（不适合精细流式取消） |
| **Postgres 作为账本与协调源** | 单事务多账户原子预留；行锁 + 条件 UPDATE；唯一约束做幂等；LISTEN/NOTIFY 做取消；无 Redis+DB 双写；LLM 调用延迟（百 ms–秒）远大于本地 DB 短事务 | Redis Lua 预扣（快但需额外持久化/恢复/双写一致性）；Kafka（v1 无跨服务事件需求） |
| **pgjdbc + HikariCP + Flyway + JdbcClient/jOOQ；账本池与 capture 池分离** | 手写 SQL 才能精确表达固定锁序、`FOR UPDATE SKIP LOCKED`、条件 UPDATE 与 `RETURNING`；Flyway 管理 SQL 迁移；独立 capture 池避免大 `BYTEA` 拖慢账本池；流式期间不占连接 | JPA/Hibernate（隐藏锁与 SQL 语义）；R2DBC（高级锁/通知/advisory lock 支持弱）；单池混用（capture 慢连接拖死准入） |
| **无 Redis / 无 Kafka（v1）** | 减少活动部件和故障域；预算正确性只依赖一个存储 | 高 RPS 下的 token 速率限制/共享熔断留到 P1，由基准决定是否引入 Redis |
| **单一 Spring Boot 可执行 jar + 模块化单体** | 控制面/数据面/Sweeper 共享模型与 Flyway 迁移；构建/部署/CI 简单；避免分布式事务；不做 GraalVM Native Image（v1） | 微服务（过早拆分，增加一致性成本） |
| 不做 UI（v1） | 核心是可验证的网关语义；CLI/curl + Run 摘要足够展示 | 全功能管理后台（时间黑洞） |

> Java 版取舍：JVM 启动与内存基线高于 Go，这不是本项目的优化目标；M4 基准报告给出 RSS、GC pause、CPU 与尾延迟的真实数字即可。若流式提交点在 Spring/Tomcat 下无法满足“首个语义事件前零提交”，立即按 ADR-0011 退到原生 Servlet/Jetty handler，而不使用 `SseEmitter` 绕过测试。

**数量级检查（为什么 Postgres 足够，需基准验证）**：假设 200 RPS、平均每次 Step 1.2 个 Attempt；每个 Attempt 约 2 个短事务（准入、结算），即 ~480 TPS；每个事务更新 1–3 个**有上限**账户行（无上限的 Project/Tenant 跳过热路径）并写 1–3 条 ledger。**总 TPS 对单主 Postgres 是轻量负载，真正的风险是“带限额的大租户”把所有事务打到同一账户行造成的单行排队**，以及连接池排队，而不是总 TPS。Run 行本身按 Run 串行化也是语义要求（并发 step 不能各自通过检查）。到 2000 RPS 或大租户热点时，再评估按租户分片/账户租约；不在 v1 提前引入双写。**基准必须包含“单租户设置限额 + 多 Run 并发”的热点场景**（见 §7.3）。

**为什么不用 Envoy ExtProc？** Envoy 的流量治理非常成熟，但本项目的核心是 Run 生命周期、账本事务、流式提交点和幂等状态机；这些需要直接控制 HTTP/SSE 生命周期与数据库事务。Envoy 方案会把项目变成“Envoy 配置 + 外部处理器”，展示重点偏移。未来可以作为一个部署形态（Envoy 前置 + RunLedger 处理 Run 语义），v1 不做。

**扩展路径（不是 v1 的实现承诺）**：如果基准显示租户账户行成为瓶颈，可按 tenant 分片余额账户/租约批量预分配；或者把短期速率限制/共享熔断移到 Redis（不替代账本，只是优化），账本仍以 Postgres 为准。

### 5.4 请求主路径（12 步）

```mermaid
sequenceDiagram
  autonumber
  participant A as Agent
  participant G as Gateway Data Plane
  participant R as Router
  participant DB as PostgreSQL
  participant U as Upstream Provider

  A->>G: POST /v1/chat/completions (X-Run-Id, Idempotency-Key)
  G->>DB: 认证 Key → Run/Policy (带短 TTL 缓存)
  G->>R: 解析别名/能力；首步选 route，后续用 Run pin
  R-->>G: route + price_book + max_tokens 上界
  G->>G: 计算 in_bound 与保守预留 r
  G->>DB: BEGIN；Step/Attempt 插入；多账户 reserve-if-fits；ledger reserve；COMMIT
  G->>U: dispatch（流式请求，注入 include_usage 等）
  U-->>G: 200 + 元数据事件
  G->>G: prelude 缓冲；首段语义事件前不向客户端发 200
  alt 提交前失败且允许回退
    G->>DB: 释放或 unknown hold；COMMIT
    G->>U: 下一候选 dispatch
  else 首段语义事件到达
    G->>A: 200 + prelude + 首段语义事件（提交点）
    U-->>G: 后续事件 → 归一化转发（背压）
    G->>DB: usage 到达后结算（release + charge；幂等）
    G->>A: 终态 [DONE]（或提交后故障：错误 chunk，无 [DONE]）
  end
```

每一步的注意点：

1. **认证**：`Authorization: Bearer lg_<prefix>_<secret>`；按 prefix 查 Key，常量时间比较 hash；Key 撤销/过期走短缓存 + 失效通知。Admin API 在独立端口。
2. **Run 检查**：从 DB 读 Run（或短缓存，但状态/预算准入永远以 DB 事务为准）；检查 `active`、deadline、idle TTL、`steps_admitted < max_steps`。
3. **Step 幂等**：按 `(run_id, idempotency_key)` 做快速读取，**先于预算/步数检查**处理已有 Step（在途 409、成功回放/409、可重试失败走原子认领）；不存在时，新 Step 准入事务先锁 `runs FOR UPDATE`（避免外键锁升级死锁），随后在预算/步数/Loop 检查之前唯一插入 Step 作为幂等声明，冲突则回滚后读赢家。
4. **路由**：按策略选第一个满足能力/上下文/健康条件的候选；首步在准入事务内用 Run 行锁 + `COALESCE` 固定 pin（并发首步共享同一 pin；若返回已有 pin 则重算价格/预留）；后续取 `runs.pinned_route_id`；若 pin 不健康且策略允许，进入显式回退流程（提交点前更新 pin 并记录事件）。
5. **价格与上界**：`max_tokens = min(client 值或策略默认, 策略上限)`；token 上界 + 安全边际；缺价/缺 tokenizer 配置则拒绝。
6. **准入事务**：见 §6.2；同时更新 `runs.steps_admitted` 和 Run 活跃时间。完成即视为 Step 已占用预算名额；响应失败后再结算/释放。
7. **派发**：OkHttp `followRedirects(false)`/`followSslRedirects(false)`；不缓冲完整 body；记录 attempt `dispatching` 后再写出请求（窗口尽量小）；每个 Attempt 有独立取消句柄，虚拟线程阻塞读取上游 SSE，TTFT/尝试超时/Run deadline 由调度器触发 `Call.cancel()` 并关闭响应体。
8. **提交前缓冲**：只缓冲首段前的元数据事件；在虚拟线程上处理，但不向 `HttpServletResponse` 写任何字节/不提交 200；超时/错误可重试/回退。
9. **提交点**：收到首段语义事件后，`Call.cancel()` + 关闭“可能已写一半”的旧上游响应体，选新上游成功后通过原生 `HttpServletResponse` 写 200 + prelude + 当前事件并 `flush()`（不使用 `SseEmitter`/`StreamingResponseBody`）；据此固定 attempt 为 committed。
10. **流式转发**：逐事件解析/转换/写回 + flush；默认不保存完整响应，capture（FR-14，默认开启、可关闭）按有界缓冲 tee 供幂等回放；限制 prelude/请求体大小。
11. **结算**：成功后/失败后按 attempt 逐账户结算；结算完成再写成功终态 `[DONE]`（见 §6.4）；失败时有终态 usage 合同按实际，否则按预留上限保守暂估，绝不乐观释放。
12. **收尾**：更新 Step/Attempt 状态、Run 摘要、OTel span、指标；异步即可的观测不阻塞响应（但记账必须先于成功终态）。

### 5.5 一致性边界与故障域

- **唯一强一致边界是单个 Postgres 事务**：步骤名额、多账户预留、Step/Attempt 记录、ledger reserve 在一个事务；结算是另一个幂等事务。流式转发期间**不持有**数据库事务或连接。
- **配置读**：Provider/route/policy/price book 可缓存（版本号 + 短 TTL + 失效通知）；预算/生命周期状态不可只依赖缓存。
- **故障域**：
  - Postgres 不可用：新请求 503，不派发；在途请求如无法结算，保持预留直至可写或 sweeper 处理。宁可暂时不可用，不产生无账本花费。
  - Provider 不可用：按策略提交前回退/熔断；无候选则返回 503（若未提交）或错误终态（若已提交）。
  - Gateway 崩溃：预留已持久化；活跃 Attempt 有租约，租约过期 + 宽限后由 Sweeper 转 `unknown_hold`，到 `resolve_after` 再 `resolve_unknown` 入账；Run/Step 查询可见（`reserved` 态崩溃则由 Sweeper 释放）。
  - Worker 崩溃：advisory lock 自动释放，其他副本接管。
- **不做**：跨服务 2PC、Redis 与 DB 双写、长事务、在流式回调中同步写库。

### 5.6 代码结构（建议）

```text
pom.xml / mvnw                          # Maven + wrapper; Java 25; Spring Boot 4.2.x
src/main/java/com/runledger/
  RunLedgerApplication.java
  api/                                  # data-plane controllers（原生 HttpServletResponse 流式端点）、SSE 转发、错误映射
  control/                              # admin API
  run/                                  # Run/Step/Attempt 领域、状态机、幂等/重试认领
  ledger/                               # 账户 epoch、价格、reserve/settle、unknown_hold/租约/Sweeper
  routing/                              # alias/policy/route pin/breaker
  loopguard/                            # tool_call canonicalization + HMAC 指纹 + window/warn/block
  protocol/                             # canonical 类型、openai_chat_v1、SSE 增量解析器、usage 归一化
  store/                                # JdbcClient/jOOQ 仓储、事务辅助、PG LISTEN/NOTIFY 监听（平台线程）
  obs/                                  # Micrometer/Prometheus、OTel、脱敏
  config/
src/main/resources/
  application.yml
  db/migration/V1__init.sql             # 即 M0 migrations/0001_init.sql（Flyway 命名）
src/test/java/com/runledger/            # 单元、Testcontainers 集成、并发、崩溃/failpoint、jqwik fuzz、C10b SDK 契约
examples/agent-loop/                    # 可复现 Agent demo
```

---

## 6. 核心机制设计

### 6.1 概念模型与数据模型

**三个核心对象**：

- **Run**：一次 Agent 运行契约（预算、步数、截止时间、路由 pin、状态）。
- **Step**：Run 内一次逻辑模型调用（客户端幂等键、请求指纹、状态）。
- **Attempt**：Step 的一次真实上游派发（route、预留、usage、价格版本、状态）。

```mermaid
erDiagram
  TENANTS ||--o{ PROJECTS : has
  TENANTS ||--o{ API_KEYS : owns
  PROJECTS ||--o{ RUNS : contains
  RUNS ||--o{ STEPS : has
  STEPS ||--o{ ATTEMPTS : dispatches
  ATTEMPTS ||--o{ LEDGER_ENTRIES : posts
  BUDGET_ACCOUNTS ||--o{ LEDGER_ENTRIES : holds
  PROVIDERS ||--o{ ROUTES : exposes
  PRICE_BOOKS ||--o{ ROUTES : prices
  ROUTES ||--o{ ATTEMPTS : serves
```

核心表（精简字段）：

| 表 | 关键字段 | 关键约束/说明 |
|---|---|---|
| `budget_accounts` | `id, scope_type(tenant/project/run), scope_id, currency, limit_micros NULL, reserved_micros, spent_micros, unknown_held_micros, version, created_at, closed_at` | `CHECK` 非负；`limit_micros IS NULL`（untracked）**不参与热路径同步预留/账本**；**同一 scope/currency 只有一个 open 账户**（partial unique `WHERE closed_at IS NULL`）；**tracked 模式（NULL vs 非 NULL）不可原地切换**：要启用/停用限额须关闭旧账户并新建 epoch，只有新 Run 绑定新账户（ADR-002）；准入用条件 UPDATE 检查上限，**不把上限写成 CHECK** |
| `runs` | `id, tenant_id, project_id, api_key_id, state, policy_id, model_alias, pinned_route_id, cache_domain, **run_account_id, project_account_id NULL, tenant_account_id NULL**, max_steps, steps_admitted, capture_response, **loop_guard_mode, loop_guard_window, loop_guard_threshold, loop_suspected_at NULL, loop_blocked_at NULL**, deadline_at, **idle_ttl_seconds NULL (V3)**, idle_expires_at, last_active_at, created_at, closed_at` | `steps_admitted` 在准入事务中原子 +1；状态迁移带 `WHERE state='active'`；`capture_response` 默认 true；**Run 创建时绑定账户 epoch（run 必有；project/tenant 仅在 tracked 时绑定）**，之后不随管理员改限额而切换；Loop Guard 参数在 Run 内快照且不可变；**V3（M3）**：独立 `idle_ttl_seconds` 列，新 Step/重试/Failover 按 `min(now+idle_ttl_seconds, deadline_at)` 续期（V3 前创建的旧 Run 保持原 `idle_expires_at` 不续期） |
| `steps` | `id, run_id, idempotency_key, request_hmac, state, created_at, updated_at, completed_at` | `UNIQUE(run_id, idempotency_key)`；同 key 不同 HMAC 冲突；展示顺序用 `created_at`/`id`，不另设并发下难分配的 `seq`；**V2（M1）**：`in_progress`/`retryable_failed` 必须 `completed_at IS NULL`，终态（succeeded/failed/interrupted/aborted）必须非空 |
| `attempts` | `id, step_id, attempt_no, route_id, cache_domain, price_book_id, state, reserved_micros, overshoot_micros, in_tokens_bound, max_output_tokens, requested_max_output_tokens, effective_max_output_tokens, usage JSONB, cost_micros, estimated BOOL, settlement_reason, error_class, upstream_status, deadline_at, resolve_after, lease_owner, lease_expires_at, first_semantic_at, started_at, finished_at` | `UNIQUE(step_id, attempt_no)`；活跃态唯一索引 `UNIQUE(step_id) WHERE state IN ('reserved','dispatching','prelude','streaming')`；`lease_*` 用于防误回收，`resolve_after` 用于 unknown hold 入账；`requested/effective_max_output_tokens` 记录 clamp 前后值 |
| `ledger_entries` | `id BIGSERIAL, account_id, run_id, step_id, attempt_id, entry_type(reserve/release/charge/unknown_hold/unknown_charge/adjust), amount_micros, idempotency_key, metadata JSONB, created_at` | append-only；`UNIQUE(account_id, idempotency_key)`；每个账户每次状态转换一条（如 `reserve:<attempt_id>`、`release:<attempt_id>`、`charge:<attempt_id>`、`unknown_charge:<attempt_id>`） |
| `step_responses` | `step_id PK, content_type, ciphertext BYTEA, plaintext_len, expires_at, created_at` | 仅 capture 开启且成功时写入；密文；TTL 清理；**独立连接池/短事务写入，默认 ≤1 MiB、硬上限 4 MiB**；回放不产生 Attempt/ledger；不参与预算事务 |
| `run_tool_fingerprints` | `id BIGSERIAL, run_id, step_id, call_index, fingerprint BYTEA, created_at` | 成功的 Step 中每个已完成 tool_call 一条 HMAC 指纹（不存原始参数）；索引 `(run_id, id DESC)`；随 Step 终态结算写入（结算事务持 Run 行锁），在同一事务内评估窗口并置位 `runs.loop_suspected_at` / `loop_blocked_at`（block 模式）；下一 Step 准入只读标志位 |
| `run_events` | `id, run_id, step_id, attempt_id, type, payload JSONB, created_at` | 审计/时间线（`route_pinned`、`fallback`、`cache_affinity_broken`、`tool_schema_changed`、`cancelled` 等）；不含 prompt 正文 |
| `providers/routes/policies/price_books/prices` | provider 连接、route（provider + upstream model + 能力 + price book）、策略候选、价格 | 配置变更审计；密钥密文；价格版本不可变 |
| `api_keys` | `id, tenant_id, project_id, prefix, key_hash, scopes, run_id NULL, max_run_limit_micros, max_active_runs, expires_at, revoked_at` | 只存 hash；prefix 仅用于查找；明文只显示一次；`run_id` 非空即 run-scoped key（无 `runs:create`，只能调用该 Run）；创建限制字段约束编排器 key；**V4（M4）**：扩展 `scopes` 允许 `admin:read`/`admin:write`，同时在 DB 层约束 run-scoped key 永不可持 admin scope |

**金额与 token**：

- 金额一律 `BIGINT micros`（USD：1 USD = 1,000,000 micros）；不使用浮点。
- 价格存 `price_micros_per_mtok`（每 1M token 的 micros）；每行费用 `ceil(tokens * price_per_mtok / 1_000_000)`。
- 规范 usage 字段见 §6.6；原始 usage JSON 存入 attempts 以便审计/重算。

### 6.2 预算账本：预留、结算、未知结果

#### 6.2.1 计算保守预留

对一次 Step：

```text
in_bound   = tokenizer_upper_bound(messages, tools, system) + safety_margin
             （无可靠 tokenizer 的 route 必须配置 max_input_tokens；估算超过该值 ⇒ 422 max_input_tokens_exceeded，不派发）
out_req    = client max_tokens/max_completion_tokens（若缺省用 policy.default_max_output_tokens，建议 2048）
             若 out_req > policy.max_output_tokens_cap（建议 8192）⇒ 400 max_output_tokens_exceeds_policy
p_in_max   = max(price.input, 可能适用的 cache_write 单价)  # 保守，不假设会命中缓存
p_out      = price.output                                      # v1 OpenAI Chat profile：输出单价覆盖含推理在内的全部输出
input_res  = ceil(in_bound * p_in_max / 1e6) + fixed_margin_micros
reserve    = input_res + ceil(out_eff * p_out / 1e6)           # out_eff 通常 = out_req
```

- **预留利用率 ADR（为什么保守预留可能远高于实际）**：假设 80K 输入、90% 命中 Prompt Cache，非缓存/写输入 $3.75/M、缓存读 $0.30/M、输出 $15/M、`max_tokens=8192`、实际输出 300：
  - 保守预留：`80,000×$3.75/M + 8,192×$15/M = $0.300 + $0.12288 = $0.42288`；
  - 实际花费（若 72K 缓存读、8K 未缓存）：`72,000×$0.30/M + 8,000×$3.75/M + 300×$15/M = $0.0216 + $0.030 + $0.0045 = $0.0561`；
  - 预留约为实际的 **7.5 倍**（不是 14 倍；若实际输出更短/缓存占比更高会更大）。默认输出上限降到 2048 后预留约 `$0.3307`，**主要虚高来自“不假设缓存命中”的输入预留**。
  - 这是硬上限的固有代价：要证明“无论缓存是否命中、输出多长都不超支”，就必须按最坏情况预留。**本项目的选择是保住不变量，同时给显式缓解手段，而不是悄悄放宽硬上限**。
- **缓解手段（Core v1）**：
  1. `policy.default_max_output_tokens` 默认 2048、`max_output_tokens_cap` 默认 8192，拒绝“客户端不传就回退到模型最大输出”的做法；客户端显式要求更大输出上限必须由策略放行。
  2. **opt-in `allow_output_clamp`**（默认 false）：若按请求的 `out_eff` 预留失败，但剩余额度至少能覆盖 `min_output_tokens`（建议 256），在同一事务里把 `out_eff` 降至可负担的最大输出并注入上游，响应头 `X-RunLedger-Output-Clamped: true` 与 `X-RunLedger-Effective-Max-Output: N`；若仍不足最小输出 ⇒ `402 run_budget_exceeded`。**默认不静默降低质量**。
  3. Run 摘要/响应头暴露 `reserved_micros`、`reserve_breakdown`（输入上界/输出上界）；长上下文 Agent 的编排器应据此设置合理 Run 上限。
  4. 不完整 usage 按预留上限暂估在 clamp 开启时会显著变小；默认 capture + 断连 continue 让正常完成路径拿到终态 usage，减少触发概率。P1 再引入供应商对账/可选软上限模式（不在 Core 承诺）。
- `out_eff` 的 clamp 计算依赖**已锁定的账户余额**与内存中已缓存的价格（不查 DB、不重新 tokenize）；实现上 clamp 路径使用“同事务按固定顺序锁定账户 → 计算可负担输出 → 精确更新”，非 clamp 路径可继续使用条件 UPDATE `reserve-if-fits`。两条路径的锁序/不变量一致，C1b 验证。
- 若价格/上界/`out_eff` 任一缺失 → 准入拒绝（`422 model_not_priced` / `422 max_tokens_required`），**不派发**。
- v1 不支持 provider 侧 server tools（例如内置 web search 的额外计费单位）；如请求触发，适配器直接 400，避免出现“无法预留的账单”。
- 预留是保守的：缓存读命中、实际输出较短都会在结算时释放差额；**可用预算低于“实际最终花费”不是 bug，而是硬约束下的保守策略**。可用 `preview` 或 Run 摘要中的 `reserved_micros` 让 Agent 理解。

#### 6.2.2 准入事务：幂等优先，预算在后

**受治理调用必须携带 `Idempotency-Key`（缺失 → 400 `idempotency_key_required`）**。这样官方 SDK 的自动重试（保留自定义 header）也天然落在幂等保护内，而不是默认成为新 Step。处理顺序是**先解析幂等键，再做任何名额/预算检查**：

1. 认证并加载 Run 后，按 `(run_id, idempotency_key)` 快速读取已有 Step。
2. 若已有 Step：
   - `request_hmac` 不一致 → `409 idempotency_key_reuse`；
   - `in_progress` → `409 step_in_progress`（不检查预算，不再派发）；
   - `succeeded` → capture 可用则回放，否则 `409 step_already_succeeded`；
   - `retryable_failed` → 进入“重试认领事务”（见下）；
   - 其他终态 → `409 step_terminal_no_retry`。
3. 若无已有 Step → 执行“新 Step 准入事务”；若在其中发现唯一键冲突（并发首请求），回滚后回到步骤 1 读取赢家创建的 Step，**不返回 402/步数错误**。

**统一加锁顺序（严格全序，无例外）**：`runs → steps → attempts → budget_accounts（tenant → project → run）`。**会新增 Attempt 的事务**（新 Step 准入、`retryable_failed` 重试认领）必须先锁 Run 行（`SELECT ... FROM runs FOR UPDATE`）再插入/认领 Step 并校验 active / deadline / `loop_blocked_at`（**M2 实测验证**：若先 `INSERT INTO steps` 再锁 `runs`，外键 `steps.run_id REFERENCES runs(id)` 会先持 `FOR KEY SHARE` 再升级 `FOR UPDATE`，在并发 fan-out 下触发真实死锁；改为先锁 Run 行后紧接着唯一插入 Step，既彻底消除死锁，又保留“唯一键冲突优先于步数/预算检查”的语义）。结算与 `resolve_unknown` 也先锁 Run 行以保持锁序，但即使 Run 已 cancelled/expired 仍要继续完成（否则挂账无法结清）。cancel/complete 同样通过锁定/条件更新 Run 行改变状态，因此“取消后是否可能再放入一个 Attempt”有唯一的串行化顺序。仍对 `40P01`/`40001` 做有限次整事务幂等重试。

**新 Step 准入事务（伪 SQL）**：

```sql
BEGIN;
-- 1) 先锁 Run 行（严格全序，杜绝外键 FOR KEY SHARE -> FOR UPDATE 锁升级死锁）
SELECT * FROM runs WHERE id = $run_id FOR UPDATE;

-- 2) 幂等声明优先于步数/预算/Loop 检查：插入 Step；若 (run_id, idempotency_key) 冲突 ⇒ 立即 ROLLBACK
--    ⇒ 回到幂等快速路径读取赢家（不会先碰到预算/步数错误，也不重复派发）
INSERT INTO steps (...) VALUES (...);

-- 3) 校验 active / deadline / loop_blocked_at / steps_admitted < max_steps，并原子确定 Run pin
UPDATE runs
SET steps_admitted = steps_admitted + 1,
    last_active_at = now(),
    pinned_route_id = COALESCE(pinned_route_id, $selected_route_id),
    cache_domain = COALESCE(cache_domain, $selected_cache_domain)
WHERE id = $run_id
RETURNING pinned_route_id, cache_domain, *;
-- 0 rows ⇒ 回滚并读取原因，返回 409/410（不派发；Step 插入也回滚）
-- 若原因是 loop_blocked_at 非空 ⇒ 409 run_loop_detected（x-should-retry:false）；不扣预算、不派发
-- 若返回的 pin 与 $selected_route_id 不同（并发首步输家），本事务改用返回的 pin 重算价格与预留。
-- 重算只允许使用已缓存的价格快照/route profile 与事务前算好的 token 上界：O(1) 内存计算，
-- 不查 DB、不重新 tokenize、不访问网络（避免持有 Run 行锁时放大延迟）；缓存失效则回滚，锁外重试。

-- 3) 仅对 Run 创建时绑定的有上限账户（runs.tenant_account_id → project_account_id → run_account_id，
--    NULL 表示该层级未启用限额）按固定顺序 reserve-if-fits。未绑定的 Project/Tenant 跳过：
--    不锁行、不写预留/ledger；其统计走 Run 级账本/遥测聚合，不放在主路径。Run 账户必有上限，始终绑定。
UPDATE budget_accounts
SET reserved_micros = reserved_micros + $reserve,
    version = version + 1
WHERE id = $bound_account_id
  AND limit_micros IS NOT NULL
  AND spent_micros + reserved_micros + unknown_held_micros + $reserve <= limit_micros
RETURNING id;
-- 任一层 0 rows ⇒ ROLLBACK（Step 与名额一起回滚）⇒ 402 run/project/tenant_budget_exceeded

-- 4) 插入第一个 Attempt（state=reserved，写入 lease_owner/lease_expires_at）
INSERT INTO attempts (...) VALUES (...);

-- 5) 为每个被预留的（有上限）账户各写一条 ledger reserve（复合唯一键 (account_id, idempotency_key)）
--    idempotency_key = 'reserve:' || attempt_id
INSERT INTO ledger_entries (account_id, ..., entry_type='reserve', amount_micros=$reserve,
                            idempotency_key='reserve:'||$attempt_id) VALUES (...);
COMMIT;
```

**为什么无限额层级要跳过热路径、以及 Run 为何要绑定账户 epoch**：如果 `tenant` 未启用限额，每笔 admission/settlement 还去锁它的账户行，就制造无意义的全局串行点；所以 Run 只在创建时绑定当时处于 tracked 状态的 tenant/project 账户（否则为 NULL），只有绑定的账户参与同步账本。**管理员不能把同一账户从 NULL 原地改成有限额**（那样会缺少历史 ledger，破坏逐账户重建）：必须关闭旧账户、创建新 epoch；已有 Run 继续绑定旧账户（或 NULL），只有新 Run 绑定新 epoch。这样既不改写历史，又让“从某次 Run 起启用 Tenant 限额”生效（ADR-002）。**只要 Tenant 启用了限额，它就会成为跨 Run 的热点行**——基准必须单独覆盖，不能拿“总 TPS 不高”掩盖单行排队（见 §5.3、§7.3）。

> 这样即使两个同 key 请求在预算边缘并发：一个成功声明 Step 并预留，另一个在唯一索引处等待/冲突后回滚，回到快速路径得到 `step_in_progress` 或回放结果，而不是 402。预算不足导致整个事务回滚时，Step 也被回滚，客户端之后仍可用同一 key 合法重试。

**`retryable_failed` 重试认领事务（同一事务完成认领 + 预留 + 新 Attempt）**：

```sql
BEGIN;
-- 1) 先锁 Run 行并确认仍 active、未过 deadline、未被 Loop Guard block（与 cancel/complete 串行化）
SELECT * FROM runs WHERE id = $run_id FOR UPDATE;
-- 若 state != 'active' 或 deadline_at <= now() ⇒ ROLLBACK ⇒ 409
-- 若 loop_blocked_at IS NOT NULL ⇒ ROLLBACK ⇒ 409 run_loop_detected（x-should-retry:false），Step 保持 retryable_failed

-- 2) 原子认领 Step；只有第一个并发重试能成功，失败者 409
UPDATE steps
SET state = 'in_progress', updated_at = now()
WHERE id = $step_id AND state = 'retryable_failed'
RETURNING *;
-- 0 rows ⇒ ROLLBACK ⇒ 409 step_in_progress 或终态错误
-- 不增加 steps_admitted（同一 Step，不占新名额）
-- 检查 attempt_no < max_attempts_per_step；超过则回滚并把 Step 置 failed

-- 3) 对 Run 绑定的账户按固定顺序 reserve-if-fits（tenant → project → run，使用 Run pin 的 route/price）；
--    失败则整个事务回滚 ⇒ Step 保持 retryable_failed，不会被卡在 in_progress

-- 4) INSERT 新 Attempt（attempt_no + 1，state=reserved）+ 每账户一条 ledger reserve（新 attempt_id）
COMMIT;
```

**为什么正确**：

- 幂等快速路径在预算/步数检查之前，重复请求不会因为余额不足或步数用尽而拿到误导性的 402/409 预算错误；
- Postgres 在 `READ COMMITTED` 下，条件 `UPDATE` 会在等待行锁后基于最新已提交行重新检查 `WHERE`（EvalPlanQual），因此并发事务不会都基于旧余额通过；
- 所有“有上限”账户同一事务 + 固定顺序：要么全部预留成功，要么全部回滚；每个参与账户各有一条 ledger 记录，保证可逐账户重建；无上限账户不参与热路径锁；
- 步骤名额、预算、Attempt、ledger 在同一事务；重试认领与预留也在同一事务；崩溃不会留下“名额占了但无账本”或“认领了但没有 Attempt”的状态。
- **每个 Step 至多一个活跃 Attempt**：除事务逻辑外，再加部分唯一索引 `UNIQUE(step_id) WHERE state IN ('reserved','dispatching','prelude','streaming')` 作为数据库级防线；`unknown_hold` 不算活跃，允许同一 Step 在失败回退时同时拥有“旧 Attempt 的挂账”和“新活跃 Attempt”。

#### 6.2.3 结算事务（幂等，逐账户记账）

适用状态：Attempt 处于活跃状态（`dispatching/prelude/streaming`）并即将终结。若 Attempt 已经是 `unknown_hold`，走 §6.2.4 的 `resolve_unknown`，**不能**再走本事务从 `reserved` 扣减。

```sql
BEGIN;
-- 统一锁序：runs → steps → attempts → accounts（tenant → project → run）
SELECT * FROM runs WHERE id = $run_id FOR UPDATE;
SELECT id FROM steps WHERE id = $step_id FOR UPDATE;
SELECT * FROM attempts WHERE id = $attempt_id FOR UPDATE;
-- 若 Attempt 已是终态：COMMIT，返回既有结果（幂等）；迟到的真实 usage 只能走 P1 adjust

-- 仅对本次实际预留过的（有上限）账户按固定顺序：
--   reserved -= r; spent += actual; version += 1（无上限账户未预留，跳过）
--   各写两条 ledger（复合唯一键 (account_id, idempotency_key)）：
--     entry_type='release', amount=$reserved, key='release:'||$attempt_id
--     entry_type='charge',  amount=$actual,   key='charge:'||$attempt_id
UPDATE budget_accounts
SET reserved_micros = reserved_micros - $reserved,
    spent_micros = spent_micros + $actual,
    version = version + 1
WHERE id = $account_id;

INSERT INTO ledger_entries (account_id, ..., entry_type='release', amount_micros=$reserved,
  idempotency_key='release:'||$attempt_id);
INSERT INTO ledger_entries (account_id, ..., entry_type='charge', amount_micros=$actual,
  idempotency_key='charge:'||$attempt_id);

UPDATE attempts SET state=$final_state, usage=$usage, cost_micros=$actual,
  estimated=$estimated, lease_expires_at=NULL, finished_at=now()
WHERE id=$attempt_id;

-- 仅当本次结算决定 Step 的最终结果时才更新 Step 状态（先锁 Step 的原因）
UPDATE steps SET state=$step_final_state, updated_at=now() WHERE id=$step_id;
COMMIT;
```

- **逐账户条目**：记账循环只对本次实际参与预留的（有上限）账户按 `tenant → project → run` 顺序执行，每个账户各写自己的 `release`/`charge` 条目；`UNIQUE(account_id, idempotency_key)` 是幂等闸门。**每个账户只能用自己的 `account_id` 的 ledger 条目重建 `reserved/spent/unknown_held`**。父账户（Tenant/Project）与子账户（Run）记录的是同一笔钱在不同授权范围上的占用，**不是可相加的独立余额**：一致性校验应是“同一 Attempt 在各启用账户上的 reserve/release/charge/unknown 金额逐一相等”，而不是把三层余额相加。无上限账户不在同步账本中；报表若需按租户汇总，应从 Run 级账户或按唯一 `attempt_id` 去重汇总。`attempts.overshoot_micros` 记录 `max(0, actual - reserved)`（未超出为 0）。
- 若 `actual > reserved`：允许结算（供应商已经提供服务），`charge` 条目金额大于 `release`，净效果是 `spent` 增加 `actual - reserved`；后续任何 admission 因余额不足失败，直到限额被提高/重置。`attempts.overshoot_micros` / `run_events` 记录超出部分。**不要用数据库 CHECK 阻止这次结算**。
- 若 `actual < reserved`：释放差额，Run 可用预算恢复。
- **不完整 usage 的保守结算**：只有拿到“终态 usage 合同”才按实际值结算；否则 `actual = reserved`（provisional，`estimated=true`，`settlement_reason='incomplete_usage'`），不释放任何余额，P1 再对账调整（详见 §6.4.3/§6.6.2）。
- **Step 终态与 Attempt 终态一致性**：当本次结算决定 Step 最终结果时，Step 状态、Attempt 状态、逐账户 ledger 条目和关键 `run_events` 同一事务提交；不会出现“Attempt 已终态但 Step 永远 in_progress”。若提交前失败后还要尝试下一候选，本事务只终结旧 Attempt（Step 仍 `in_progress`），新 Attempt 由新事务预留。
- **Loop Guard 指纹的写入点**：若本次成功的 Step 产出了已完成的 `tool_calls`，在同一结算事务中插入少量 `run_tool_fingerprints` 行（只存 HMAC 指纹/序号，不存参数，不是 capture 大字段），保证在成功终态发出、下一 Step 到来之前已可见。未成功/提交前失败的 Step 不记录工具指纹；不要把这部分放进 capture 的独立事务。

#### 6.2.4 结果未知、租约与保守入账

这是比“释放预留”更保守、也更诚实的选择。关键设计是：**活跃 Attempt 有租约；未知结果先转 `unknown_hold`，再在 `resolve_after` 由幂等的 `resolve_unknown` 事务按预留上限入账；任何迟到的 usage 不得再次结算同一 Attempt。**

| 情形 | 处理 |
|---|---|
| 连接拒绝/DNS 失败（请求未写出）；或 provider 明确返回未计费且未生成的 **429** | 释放全部预留（逐账户 `release`），Attempt=`failed_pre_commit`；若该 Step 此前无歧义尝试，则 Step=`retryable_failed`，否则 `failed` |
| provider 明确返回未生成的其他 4xx（400/401/403/404/422） | 释放全部预留，Attempt=`failed_pre_commit`，Step=`failed`（修正请求/配置后用新 key） |
| 请求已完整发出后超时/连接重置/5xx（提交前，结果可能已生成并计费） | 不释放：Attempt 从活跃态转 `unknown_hold`，逐账户 `reserved −= r, unknown_held += r`；设 `resolve_after = COALESCE(deadline_at, now()+max_attempt_timeout) + grace`；若策略允许且剩余额度覆盖下一候选的新预留，Step 可继续 next attempt |
| Gateway 在 `reserved` 状态（尚未标记 `dispatching`，即未写出请求）时崩溃 | 数据面停止续租；租约过期 + grace 后，Sweeper 用 CAS 把 Attempt 转 `failed_pre_commit`（`error_class='crash_before_dispatch'`，可安全释放；`dispatching` 必须在写请求前先落库），若无其他歧义尝试则把 Step 置 `retryable_failed` |
| Gateway 在 `dispatching/prelude/streaming` 时崩溃 | 数据面停止续租；租约过期 + grace 后，Sweeper 用 CAS 转 `unknown_hold`（同上），到 `resolve_after` 再 `resolve_unknown` 入账；不会因为 `deadline_at` 尚未来临而误伤活着的流 |
| 已提交后上游中断/被显式取消，且**没有收到终态 usage 合同** | 不释放：按预留上限做**保守的暂估结算**（`actual=reserved`，`estimated=true`，`settlement_reason='incomplete_usage'`）；逐账户 `release` + `charge`；Step=`interrupted` 或 `aborted`；不产生新未知挂账，也不释放余额 |
| 已提交后上游正常结束，或中断前已收到终态 usage 合同 | 按规范 usage 实际结算：`actual = cost(usage)`；多退少补 |
| 确认未派发（`reserved` 状态下本地失败/取消） | 释放预留并逐账户 `release`；Step 按是否可重试进入 `retryable_failed`/`failed` |

**终态 usage 合同**（只有满足才按实际结算）：

- OpenAI Chat profile：收到最终 usage chunk（`choices: []` 且 usage 完整），且流按声明的上游终态模式正常结束（`[DONE]`，或该 profile 声明 `finish_reason` 足够）；
- Anthropic Messages（P1）：收到带 `stop_reason` 的 `message_delta` 且 output usage 完整（seed 自 `message_start`，overrides 为累计值），流未被中断；
- 仅有 `message_start`、中途的累计 delta、role chunk、已转发文本/部分 tool_calls 参数都不算终态合同；不能因为它们“看起来像 usage”就提前释放预留。OpenAI 的推理 token 与未完成的 tool_calls 参数在中断时可能不可见，任何基于可见文本的乐观估算都会低估。

**`resolve_unknown`（幂等；独立于普通结算）**：

```sql
BEGIN;
-- 统一锁序：runs → steps → attempts → accounts（tenant → project → run）
SELECT * FROM runs WHERE id = $run_id FOR UPDATE;
SELECT id FROM steps WHERE id = $step_id FOR UPDATE;
UPDATE attempts
SET state = 'unknown_charged', finished_at = now(), lease_expires_at = NULL
WHERE id = $attempt_id AND state = 'unknown_hold'
RETURNING *;
-- 0 rows ⇒ 已被其他 worker 结算（或是迟到请求）⇒ ROLLBACK/返回既有结果，不得再次记账

-- 仅对本次持有 unknown_held 的（有上限）账户按 tenant → project → run 顺序处理：
UPDATE budget_accounts
SET unknown_held_micros = unknown_held_micros - $reserved,
    spent_micros = spent_micros + $reserved,
    version = version + 1
WHERE id = $account_id;
INSERT INTO ledger_entries (account_id, ..., entry_type='unknown_charge',
  amount_micros=$reserved, idempotency_key='unknown_charge:'||$attempt_id);

-- 若该 Step 仍在 in_progress 且已无任何活跃 Attempt：置 Step='failed'
COMMIT;
```

- **迟到与重复**：`attempts.state` 的条件更新是唯一闸门。若 Attempt 已 `unknown_charged`、`succeeded` 等终态，普通结算或第二次 `resolve_unknown` 都只能 no-op；真实 usage 迟到只在 P1 通过 `adjust` 对账，不重开 Attempt。
- **`unknown_hold` 与 `incomplete_usage` 的区别**：前者是“结果未知，等 `resolve_after` 按上限入账”（预算中先占 `unknown_held`）；后者是“结果已知已发生但 usage 不完整，直接按预留上限暂估计入 `spent`”。两者都不释放预算，前者可在 P1 对账后调整，后者也可在 P1 对账后调整。
- **租约（lease）**：`attempts` 存 `lease_owner`、`lease_expires_at`。活跃流每 `lease_ttl/3`（如 5s）续租一次（覆盖长时间无事件的模型思考期）；Sweeper 只处理 `lease_expires_at < now() - grace` 的活跃 Attempt。一个 Attempt 进入 `unknown_hold` 时，若其 Step 已没有任何活跃 Attempt，则同一事务把 Step 置为 `failed`（不再接受同 key 重试）；若还有其他活跃 Attempt/回退正在进行，Step 保持 `in_progress`，只把该 Attempt 转为 `unknown_hold`。显式取消/截止时间走正常取消路径，不依赖租约判断。这样多副本下不会把另一副本正活着的流当未知结果处理。
- **Sweeper 选主与扫描**：每个副本尝试 `pg_try_advisory_lock(hash)`，仅 leader 执行；每 5s 用 `FOR UPDATE SKIP LOCKED` 分批（a）将租约过期的活跃 Attempt 转 `unknown_hold`；（b）将到 `resolve_after` 的 `unknown_hold` 交 `resolve_unknown`；（c）过期 Run；（d）清理过期 `step_responses`。可水平扩展为按分片锁。
- **账本条目的符号约定（每个账户各一条）**：

| entry_type | reserved | spent | unknown_held | 触发 |
|---|---:|---:|---:|---|
| `reserve` | +r | | | 准入/重试认领事务（每账户） |
| `release` | −r | | | 确定未计费或结算释放（每账户） |
| `charge` | | +a | | 有终态 usage 或保守暂估的结算（每账户）；`a` 可大于 `r`（overshoot） |
| `unknown_hold` | −r | | +r | 活跃 Attempt → `unknown_hold`（每账户，一条完成） |
| `unknown_charge` | | +h | −h | `resolve_unknown`（每账户） |
| `adjust` | | ±x | ±x | P1 对账补偿（每账户） |

> 正常结算 = 同一事务内每账户的 `release`（−r）+ `charge`（+a）+ Attempt/Step 终态；unique `(account_id, idempotency_key)` 与 `attempts.state` 条件更新双重保证幂等。任意重放不得改变余额；每个账户的 `budget_accounts` 都可由自己的 ledger 条目重算校验。

#### 6.2.5 不变量与证明概要

- **I1（准入不超支）**：限额非空时，任何成功的 admission/retry 认领事务都保证 `spent + reserved + unknown_held + r ≤ limit`；条件 UPDATE 是串行化点。
- **I2（结算守恒，逐账户）**：正常结算把 `reserved` 减少 `r`、`spent` 增加 `a`；若 `a ≤ r`，I1 保持；若 `a > r`，超出部分成为 overshoot，之后无新 admission 可通过，直至 headroom 恢复。只有终态 usage 才产生 `a`；不完整 usage 用 `a = r`，不释放余额。
- **I3（至多一次账务）**：`attempts.state` 条件迁移 + 每账户 ledger `UNIQUE(account_id, idempotency_key)` 保证同一 Attempt 的 `reserve/release/charge/unknown_hold/unknown_charge` 条目对每个账户最多各一条；普通结算与 `resolve_unknown` 互斥，重复/迟到均 no-op。
- **I4（不丢账）**：预留先于任何上游写入持久化；活跃 Attempt 有租约，崩溃后转 `unknown_hold`，不自动释放；最坏情况按预留上限入账。
- **I5（恢复可重建，逐账户）**：`ledger_entries` 为 append-only；对每个 `budget_accounts` 行，仅用该账户自己的 ledger 条目重算 `reserved/spent/unknown_held`；三层余额不相加，额外校验“同一 Attempt 在三层账户上的金额一致”。定期任务逐账户校验并告警。C2/C8 必须覆盖 Run + Project + Tenant 三层均设置限额的场景，并另测无上限层级跳过同步账本。
- **不要把限额写成数据库 `CHECK (spent+reserved+unknown_held <= limit)`**：结算必须总能写入真实的 `actual`，包括 `actual > reserved` 的 overshoot，以及不完整 usage 的保守入账；上限由 admission 的条件 UPDATE 强制，而不是阻止结算。过度约束会让“供应商已经收费”的事实无法入账，反而破坏账本完整性。

### 6.3 状态机与幂等

**Step 状态**（用于幂等与 Agent 重试语义）：

| 状态 | 含义 | 同 key 重试 |
|---|---|---|
| `in_progress` | 正在预留/派发/流式/等待 next attempt | 409 `step_in_progress` |
| `succeeded` | 已得到完整成功终态并完成结算（capture 可用时已保存响应；客户端可能已断开） | capture 可用则回放原响应（不派发、不记账）；否则 409 `step_already_succeeded` |
| `retryable_failed` | 所有尝试均确认未生成/未计费且属于瞬态失败（如请求未写出、provider 明确 429 拒绝），且不存在 unknown hold / 在途/歧义尝试 | 允许同一 Step 原子认领后新建 Attempt（重新预留，不占新步骤名额） |
| `failed` | 存在可能已计费的歧义尝试（unknown hold），或 provider 非瞬态 4xx 拒绝，或不可重试的提交前失败；未向客户端交付语义内容 | 409 `step_terminal_no_retry`，需新 key |
| `interrupted` | 已提交（客户端看到内容）后被上游中断/取消 | 409 `step_terminal_no_retry`，需新 key |
| `aborted` | 显式 Run cancel/deadline 已派发后中止（客户端断连默认不进入此态，而是继续到终态） | 409 `step_terminal_no_retry`，需新 key |

**Attempt 状态**（数据库枚举使用小写；下图大写仅为可读）：

```text
RESERVED ──dispatching──▶ DISPATCHING ──2xx──▶ PRELUDE ──commit──▶ STREAMING
   │                          │                   │                    │
   │ lease expired/           │ definite 4xx/429  │ ambiguous          ├─▶ SUCCEEDED
   │ pre-send failure         │ or pre-commit err │ failure            ├─▶ INTERRUPTED (no terminal usage → incomplete_usage)
   ▼                          ▼                   ▼                    └─▶ ABORTED (Run cancel/deadline)
FAILED_PRE_COMMIT        FAILED_PRE_COMMIT   UNKNOWN_HOLD
(no bill; ledger release on each account)  │ resolve_after + CAS
                                                 ▼
                                             UNKNOWN_CHARGED
```

- 终态集合：`succeeded`、`interrupted`、`aborted`、`failed_pre_commit`、`unknown_charged`；`unknown_hold` 是“非活跃、待入账”的中间态（不参与活跃 Attempt 唯一索引）。
- `reserved → failed_pre_commit`：确认未写出请求（本地失败或租约 Sweeper 释放，`error_class` 区分）；`dispatching/prelude` 明确无生成（429/4xx 或提交前可判定错误）也落到 `failed_pre_commit`，逐账户 `release`。
- `dispatching/prelude/streaming` 的歧义失败/崩溃 → `unknown_hold`；到 `resolve_after` 由 `resolve_unknown` 转 `unknown_charged`。`unknown_hold` 不是活跃 Attempt：同一 Step 可继续下一候选（预算允许时）。
- `PRELUDE` 阶段明确无生成 → `failed_pre_commit` 并尝试下一候选；可能已生成 → `unknown_hold` 后再尝试下一候选（预算允许时）。
- `STREAMING` 阶段不再 failover；所有终态都必须结算（有终态 usage 按实际，否则 `incomplete_usage` 保守暂估）。

**幂等键的字节语义**：对规范化 JSON（键排序、去除空白差异）与影响输出的 header（逻辑 model 别名、stream、tools 等）做 `HMAC-SHA256(server_hmac_key, ...)` 得到 `request_hmac`。不要用可被客户端任意重放的原始 `Idempotency-Key` 作为账本幂等键本身；应使用 `run_id + idempotency_key` 关联到内部 Step ID，再以 Step/Attempt ID 作为账本键。

**已完成响应 capture 与回放（FR-14）**：

- 受治理 Run 默认 `capture.response=true`（DB 列 `runs.capture_response`；可显式设为 `false`）；capture 只影响幂等回放，不影响预算/结算。默认开启的理由：没有回放的幂等在超时场景只能“防重复派发”却取不回已生成结果；本设计用密文、短 TTL、大小上限与显式 opt-out 控制隐私/存储成本。
- 开启后，把**客户端可见的完整成功响应字节** tee 到有界缓冲（非流式 JSON；流式 SSE 含最终 `[DONE]`）。**默认单步上限 1 MiB、硬上限 4 MiB**（99% 的 8K 输出远小于此）；超过上限即停止缓冲并标记不可回放，绝不继续累计内存。全副本另有 **capture 内存预算/加权信号量（如 256 MiB）**；拿不到额度时该 Step 跳过 capture（`capture_skipped_total`），流式转发与结算不受影响。
- **capture 与账本事务解耦**：`step_responses` 使用独立的 DB 连接池/短事务写入，**绝不放进结算事务**（避免大 `BYTEA` 的 TOAST/WAL/持锁拖慢 `budget_accounts` 与 ledger）。推荐顺序：流结束 → 提交结算事务（释放预算锁）→ 用独立连接写入 capture（短超时，如 500ms，失败即放弃）→ 发送成功终态 `[DONE]`。capture 密文用 AES-256-GCM，AAD 绑定 `run_id + step_id`，TTL 默认 15 分钟并由 Sweeper 清理。
- capture 写入是 **best-effort**：超限/加密/写入失败/超时只标记该 Step 不可回放，不把一次真实成功的模型生成改判为失败；之后同 key 重试只能得到 `409 step_already_succeeded`。显式关闭 capture 的 Run 不产生 `step_responses`。
- 回放条件：同 Run/key、同 `request_hmac`、Step=`succeeded`、记录未过期。回放返回相同 `Content-Type`/body，加 `Idempotency-Replayed: true`；**不创建 Attempt、不写 ledger、不调用上游**。
- 进行中请求的 live attach 不做（P1）。**孤儿流/断连限流**：客户端断连后的 continue 不是无限的——见 §6.4.4 的 per-replica `detached_stream_limit`；额度耗尽时取消上游并按不完整 usage 保守暂估，避免“断连风暴”同时保留大量后台生成与 capture 缓冲。

### 6.4 流式代理：延迟提交与显式终态

#### 6.4.1 延迟响应头 + prelude 缓冲

- 收到上游 2xx 后，**不立即**向客户端发送 200 或任何字节；Adapters 解析并缓冲“语义前事件”（OpenAI Chat profile 的 role-only chunk；Anthropic（P1）的 `message_start`、空文本/thinking 块 start 等），上限 256 KiB / 64 事件。**prelude 超限不是提交点**：按提交前协议错误处理（释放/挂账、可选回退下一候选、向客户端返回 502），绝不在没有语义内容时提前写 200。
- 若在首段语义事件前上游失败/超时，且策略允许回退：丢弃缓冲，结算/挂账旧 Attempt，预留并派发下一候选；客户端从未感知 200，因此对客户端是透明的。
- 一旦首段语义事件到达：写 200 + 已缓冲 prelude + 当前事件，设置 `first_semantic_at`；这个点就是**语义提交点**。

**提交点定义（协议相关，需用差分测试锁定）**：

| 上游协议 | 语义前（可缓冲、可回退） | 提交事件（一旦转发不可回退） |
|---|---|---|
| OpenAI Chat profile（v1） | role-only chunk、空 choices、usage-only chunk（应在末尾） | 首个非空 `delta.content`、`delta.reasoning_content`、`delta.refusal`、`delta.tool_calls`；若流以空内容成功结束，则在终态提交 |
| Anthropic Messages（P1） | `message_start`（含种子 usage）、`ping`、没有可见内容的空文本/thinking `content_block_start` | 首个**非空**文本/thinking delta，或 tool_use 的 `content_block_start`/`input_json_delta`（工具 id/name 已暴露） |

> 原则是“提交点 = 首个会改变客户端可见语义的输出”。仅暴露角色或空内容块结构的元数据仍留在 prelude；一旦转发了文本/推理内容或工具调用身份/参数，就不能再换模型。每个 profile 的提交规则必须用差分测试锁定，不能靠印象。

#### 6.4.2 提交前失败与 failover

- 错误分类（Adapter/Provider 配置共同决定）：
  - `definite_not_billed_retryable`：连接拒绝/DNS 失败（请求未写出）、HTTP 429；→ 释放预留；若策略允许则换下一候选。
  - `definite_not_billed_terminal`：provider 返回 400/401/403/404/422；→ 释放预留，**不做通用 failover**；请求错误按 4xx 返回，provider 凭证/权限错误映射为 502 `provider_auth_failed` 并告警；Step=`failed`（未生成、未计费，但需修正请求或配置后用新 key）。
  - `ambiguous`：请求已发出后的超时、连接重置、5xx（非明确未生成）；→ `unknown_hold` 预留；若当前剩余额度还能覆盖下一候选的新预留且策略允许，则继续；否则失败。这样即使供应商已偷偷生成，账本也用预留覆盖了最坏情况。
  - `post_commit`：已过提交点；→ 不 failover，走错误终态。
- 自动回退只在提交前、且只对可重试/歧义错误发生；策略限制最大 attempts、每 attempt 超时、首语义超时、冷却时间；4xx 请求错误不在候选间重试。

#### 6.4.3 提交后失败与终态

- **成功终态（对客户端）**：网关自己只在结算成功后发送成功终态；OpenAI 兼容流以 `[DONE]` 结束（之后不再发数据），非流式返回 200 完整 JSON。
- **上游成功判定按 profile 的 `terminal_mode`**：`require_done` 要求上游收到 `[DONE]`；`finish_reason_sufficient` 允许“收到有效 finish_reason + 终态 usage chunk 且 usage 完整（input/output/total 齐全）+ 上游正常 EOF”。不能仅因为某个兼容服务不发 `[DONE]` 就一律判中断；也不能在 `require_done` 下对缺少 `[DONE]` 的 EOF 判成功。每个 route 的选择写入 profile 并有测试。
- **提交后上游中断**：网关写一个 OpenAI 风格的错误 chunk（HTTP 状态已经是 200，客户端只能从流内识别），然后**关闭连接且不发送 `[DONE]`**：

```text
data: {"error":{"message":"upstream stream interrupted after commit","type":"runledger_stream_error","code":"upstream_interrupted","run_id":"run_...","step_id":"step_...","attempt":1}}

```

- **兼容性边界（必须诚实写进 README）**：这不是 OpenAI Chat Completions 标准错误终态；要求客户端把“流结束但未见到 `[DONE]`”视为失败/不完整。网关在提交后**自身崩溃**时连错误 chunk 都发不出，流会以“无终态的 EOF”结束——这只能由要求终态的客户端识别。官方 SDK 对错误 chunk / 无 `[DONE]` EOF 的行为需要通过 C10 差分测试固化（不同版本可能抛错、产出异常对象或把 EOF 当结束），并提供可执行的客户端校验器/示例。对于非流式失败，直接返回 502/503 JSON，不写部分结果。
- **结算优先**：若结算写入失败，重试 PostgreSQL 至多 N 次；仍失败则不写 `[DONE]`（流内发错误终态），保持预留由 sweeper 处理。保证“网关发送成功终态 ⇒ 已结算”；但不能保证“客户端收到 EOF ⇒ 成功”，所以终态校验是客户端契约的一部分。**capture 写入不参与结算事务**：结算提交后再用独立连接 best-effort 写入（短超时），然后才写成功终态；capture 失败不影响结算与终态。
- **不完整 usage 的保守处理**：提交后中断/取消且未收到终态 usage 合同时，按 §6.2.4 以预留上限做暂估结算（`estimated=true`，`settlement_reason='incomplete_usage'`）；绝不基于已转发文本/中途累计值释放预留。

#### 6.4.4 客户端断开、超时与背压

- 客户端断开（向 `HttpServletResponse` 写入/`flush()` 抛 `IOException`，或 Servlet 异步监听报告 client abort；写失败是最低限度可靠信号）：**已派发的 Step 默认不解耦取消**——先尝试获取 per-replica **`detached_stream_limit` 信号量**（如 32 个并发孤儿流或按副本容量配置）；拿到后，虚拟线程停止写客户端响应，但**不触发 Attempt 的取消句柄**，继续读取上游 SSE 到终态/截止时间并结算（受治理 Run 默认开启 capture，写入加密回放数据；显式关闭则无回放）。**拿不到信号量名额时，调用 `Call.cancel()` 关闭上游并按不完整 usage 保守暂估**（Step=`aborted`，指标 `detached_stream_rejected_total`），防止“客户端断连风暴”留下大量后台生成/内存缓冲。Run 保持 active；客户端用同 key 重试时在途返回 409、成功后回放。未派发（仍在 prelude 之前且未写出上游请求）的 Step 可按 `retryable_failed` 处理。**默认 `continue` 是为了不把“已经发生的模型生成”变成丢失结果/重复生成**；P1 可提供 `cancel` 成本优先模式。
- Run cancel / deadline / idle expiry：对 Run 在本副本注册表里的所有 Attempt 取消句柄执行 `Call.cancel()` 并关闭上游响应体；若尚未提交，返回 409/504；若已提交，发错误终态（客户端可能已断开，则仍需完成结算/租约释放）。取消后的不完整 usage 按 §6.4.3 保守暂估。
- 超时：每 attempt 有 `first_semantic_timeout` 与 `idle_chunk_timeout`（OkHttp per-read `readTimeout`），并受 Run `deadline_at` 约束；超时由调度器触发取消并按提交前后分别处理。
- 背压：逐事件 `flush()`；上游读取在客户端写入阻塞时自然减速（HTTP/2 流控或 TCP 窗口）；prelude 和单事件设有上限，防止内存滥用；提交后的完整响应默认不缓存（capture 开启时按 FR-14 有界 tee 到密文存储）。
- 响应头建议：`Content-Type: text/event-stream`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`；提交后不再发可影响语义的响应头。所有自定义头（`X-Run-Id`、`X-Step-Id`、`X-RunLedger-Route`、`X-RunLedger-Attempt`、剩余步数快照）在提交前写出；不泄露需要隐藏的上游细节（可用策略关闭 route 头）。

#### 6.4.5 SSE 解析器

- 不用 `BufferedReader.readLine()` 或假设事件在单次 `read()` 中完整；实现 SSE 增量字节状态机（复用 `byte[]`/`ByteBuffer`）：按 SSE 规范处理 `event:`、`data:` 多行、注释、空行、CRLF/LF、UTF-8 跨 chunk 切割；单事件大小上限可配（如 4 MiB，超出按错误处理）。
- 对任意字节切分（每次 1 字节、随机块、边界切在 UTF-8 中）做 fuzz；对 upstream 的真实 SSE 样本做 golden 测试。
- 只解析到事件层，不强行理解无关字段；对 OpenAI Chat profile 事件做最小结构校验，保留白名单内未知字段；Anthropic 事件解析为 P1。
- 空文本/thinking block start 不得作为提交点；tool_use block start 因为暴露工具 id/name 而提交。

#### 6.4.6 Usage 提取

- **OpenAI Chat profile（v1）**：网关在发给上游的流式请求中注入 `stream_options.include_usage = true`（只有 profile 声明支持时才允许该 route；不支持则要求非流式或拒绝，不能靠“降级估算”假装有完整 usage）。客户端是否传 `include_usage` **只控制是否把 usage-only chunk 转发给客户端**，不控制网关是否采集：客户端未请求时，网关**不把合成 usage chunk 转发**；客户端请求了则按原语义转发。若客户端显式 `false` 或省略，同样只影响转发。
- **终态判断**：OpenAI Chat profile 的完整 usage 只来自末尾 usage chunk，且流按 `terminal_mode` 正常结束；在此之前断开/取消都没有完整合同，按 §6.2.4 的 `incomplete_usage` 保守暂估，不以中途估算释放预留。
- **Anthropic（P1）**：`message_start` 仅作种子；`message_delta` 累计覆盖；带 `stop_reason` 且 output usage 完整的 `message_delta` 才是终态合同；`message_stop` 是正常结束标记。若在终态合同前中断，**不得**把最后累计值当最终账单，按不完整 usage 保守处理。
- 详见 §6.6。

### 6.5 路由固定、回退与 prompt-cache 亲和

**模型别名/策略**：客户端请求的是逻辑别名（如 `research-agent`），控制面把它绑定到 `routing_policy`（候选 route 优先级、最大 attempts、超时、是否允许回退、pinned mode）。

**Run 级固定（稳态承诺）**：

1. **首次派发前固定，而不是提交后竞争**：Step 的准入事务在锁定 Run 行时执行 `pinned_route_id = COALESCE(pinned_route_id, $selected_route)`、`cache_domain = COALESCE(...)`，返回最终 pin；若返回的 pin 与本次预选不同（并发首步输家），本事务立即用返回的 pin 重算价格与预留，再派发。这样同一 Run 的并行 fan-out 首步也使用同一个 route/cache domain，不存在“先各用 A/B 完成、再争谁写 pin”的竞态；`route_pinned` 事件只在首次从空变为非空时写入。若准入时没有任何可用候选，则不创建 pin、不派发（503）。
2. 后续 Step 在准入时读取同一 pinned route，不因单次请求的价格/延迟变化而切换；这保护了供应商 prompt cache 的稳定前缀与模型行为一致性。若 pinned route 不满足该 Step 声明需要的能力（如该请求需要 pinned route 未声明的能力），返回 `409 run_route_incompatible`，不自动换 route；要换 route 必须显式 cancel 后新建 Run。
3. **回退是显式例外**：若 pinned route 不可用（熔断/错误）且策略 `allow_fallback=true`，可在提交前用下一候选 B 派发。B 到达提交点时，在**向客户端写出首个语义事件之前的短事务**里锁 Run 行、条件更新 pin（`WHERE pinned_route_id = $old_route`）、把 Attempt 标为 `streaming` 并写入 `cache_affinity_broken` 与 `fallback_route_switch`；若该事务无法完成，不提交流（回到提交前错误路径）。其他**已经在旧 route 上提交/在途**的 Step 允许完成，并记录 `concurrent_old_route_step`（不重写它们的输出来伪装一致）；B 提交之后的新 Step 一律使用新 pin。若 pin 条件更新失败（另一个 fallback 先改了 pin），当前 Step 在 B 上正常完成并记录 `pin_race_lost`，最终 pin 仍是之后新 Step 的唯一权威。**唯一会出现同 Run 短暂多 route 的情形是显式 fallback 切换，且每一步都有事件与账本记录**。若策略不允许回退，返回 503。
4. 切换供应商/模型后的 Run 摘要保留完整时间线（每个 Step 的 route、切换事件、旧 route 的在途完成）；不会把不同模型的输出伪装成同一模型。
5. 请求显式指定与 Run 不同的模型别名/route → 409 `run_route_pinned`（除非策略允许 re-pin；v1 不允许，避免隐式缓存失效）。

**Tool schema hash**：每个 Step 计算 `tools` 的规范化 JSON hash（包含工具名、描述、参数 schema；**保留 tools 数组顺序**，仅对对象 key 排序）。工具顺序变化也可能击穿供应商前缀缓存，因此不做无序集合哈希。与 Run 记录的上一个 hash 比较，变化时写 `tool_schema_changed` 事件并标记“缓存前缀可能失效”。工具定义通常位于 prompt 缓存层级最上层，任何一个工具的增删改或重排都可能使系统提示和完整历史失效，进而增加成本；观测这一点对 Agent 开发者非常有价值（参考 [caching-economics](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/caching-economics.md)）。

**缓存 token 计费与度量**：

- 所有 route 按声明的 profile 把 usage 归一化为 `cache_read_tokens` / `cache_write_*`；Run 摘要展示 `cache_read_tokens`、按价格快照估算的 `cache_saved_micros`（相对全部按未缓存输入单价计费）。
- v1 只**保留/透传**协议已有的缓存控制字段（`openai_chat_v1` 的 `prompt_cache_key`）；不做自动缓存断点规划（P1）。Anthropic 显式 `cache_control` 属于 P1（届时按 profile 设计）；v1 对未声明的缓存扩展字段直接 400/422，避免静默丢字段。
- **不要缓存响应**：v1 不做响应/语义缓存；`step_responses` 仅用于同 Run 的幂等回放，不跨请求命中生成结果。

**被动健康与熔断**：

- 每副本按 route 维护滑动窗口的 `definite_retryable` / `definite_terminal` / `ambiguous` / `post_commit` 失败计数；失败率/连续失败达到阈值后打开熔断，冷却后半开探测。v1 状态在进程内（每副本独立）；P1 可入 Postgres/Redis 共享。
- 不做主动合成探针：供应商限额与 key 绑定，主动探测成功不代表真实大请求可成功；被动结果更诚实（参考 [failover-reliability](https://github.com/cuihuan/awesome-ai-gateway/blob/main/docs/failover-reliability.md) 对健康检查的分析）。
- 一个失败不会无限重试：`max_attempts`、`per_attempt_timeout`、`first_semantic_timeout`、`idle_chunk_timeout`、Run deadline 多重约束。

**自动回退的账务原则**：每次回退都是新的 Attempt；若旧 Attempt 可能已计费，必须先 `unknown_hold`，再检查剩余容量是否覆盖新预留；这会让“回退”在预算紧张时自动失败，但不会产生账本看不见的双花。

### 6.6 协议 profile 与 usage 归一化（v1：OpenAI Chat profile；Anthropic 为 P1）

#### 6.6.1 客户端与上游 profile

**客户端固定为 OpenAI Chat Completions 兼容端点**（`/v1/chat/completions`）。**上游在 v1 只支持一个显式声明的 profile：`openai_chat_v1`**。“OpenAI-compatible”不是充分条件：每个 route 必须在控制面声明：

- `protocol_profile = openai_chat_v1`；
- `usage_profile = openai_chat_v1`（字段名、包含关系、哪些字段是信息性、是否支持 `stream_options` 等）；
- `terminal_mode ∈ {require_done, finish_reason_sufficient}`（上游正常结束合同）；
- `supports_parallel_tools`、`max_output_field ∈ {max_tokens, max_completion_tokens}`、`output_cap_includes_reasoning=true`、`max_input_tokens`（输入上界阈值/预留上界；估算超过即 422）等能力。

v1 的支持范围：文本消息、system/developer 消息、assistant 的 `tool_calls`、tool 结果、函数 tools、`tool_choice`（自动/必选/指定/禁用）、流式与非流式、`max_tokens`/`max_completion_tokens`、`temperature`、`top_p`、`stop`、`stream`。**明确不支持（400/422）**：图片/音频、`n>1`、logprobs、`response_format` JSON Schema、provider server-side tools、batch/embeddings/responses API，以及未声明的 provider 专属计费字段（例如 DeepSeek 的 `prompt_cache_hit_tokens`/`prompt_cache_miss_tokens` 当前不在 `openai_chat_v1` 中）。DeepSeek、Qwen、vLLM 等只能接入那些实际符合该 profile 的端点/字段；差异化的缓存或推理字段需要新增 profile 与 fixtures（P1）。

- **输出上限字段**：客户端可能使用 `max_tokens` 或较新的 `max_completion_tokens`；canonical 统一为 `max_output_tokens`，同时出现且不一致时 400。上游按其声明的字段发送；**只有 route 声明输出上限覆盖全部可计费输出（含隐藏推理 token）时才允许准入**，否则 422，无法预留上界的推理模式直接拒绝。
- **同 profile 上游**：尽量按白名单透传字段；usage 解析必须匹配声明的 `usage_profile`；出现 profile 未声明的可计费字段时，不得静默按“未缓存”或 0 处理（见 §6.6.2）。
- **P1 跨协议映射参考（Anthropic Messages）**：v1 不实现，但保留设计锚点，避免未来把字段映射当成“顺手加个 adapter”：

| 语义 | OpenAI Chat Completions（客户端/v1 上游） | Anthropic Messages（P1 上游） |
|---|---|---|
| system | `role:"system"` 消息 | 顶层 `system` |
| 工具定义 | `tools:[{type:"function",function:{name,description,parameters}}]` | `tools:[{name,description,input_schema}]` |
| 工具选择 | `tool_choice:"auto"/"none"/"required"/{function:{name}}` | `{type:"auto"/"any"/"tool"/"none", name?}` |
| assistant 工具调用 | `tool_calls:[{id,type:"function",function:{name,arguments}}]` | `content:[{type:"tool_use",id,name,input}]`（arguments JSON 必须能解析为对象，否则 400） |
| 工具结果 | `role:"tool", tool_call_id, content` | `user` 消息中的 `tool_result` block（连续工具结果合并；`is_error` 可选） |
| 结束原因 | `finish_reason: stop/tool_calls/length` | `stop_reason: end_turn/tool_use/max_tokens` |
| 流式工具调用 | `delta.tool_calls[]` 分片 | `content_block_start(tool_use)` + `input_json_delta` 分片 |
| 流式 usage | 末尾 usage-only chunk | `message_start` 种子 + 累计 `message_delta`（P1 需按终态合同判断完整性） |

- 对于 `tool_choice:"required"`，Anthropic 对应 `any`；若同时指定具体工具则用 `tool` + name（P1）。
- 如果 Anthropic 返回 thinking block（P1）：不请求 thinking；若上游意外返回，适配器不能静默丢弃语义，要么显式支持映射到 `reasoning_content`，要么在请求校验阶段拒绝。v1 默认拒绝触发 thinking 的扩展参数。

#### 6.6.2 规范 usage 与 profile 表

```text
Usage {
  input_uncached_tokens      // 未命中缓存的输入，按 input 单价
  cache_read_tokens          // 缓存读取，按 cache_read 单价
  cache_write_5m_tokens      // 5 分钟缓存写入
  cache_write_1h_tokens      // 1 小时缓存写入
  cache_write_tokens         // 未区分 TTL / 其他缓存写入
  output_tokens              // 可计费输出总量（在 OpenAI Chat profile 中包含推理 token）
  reasoning_tokens           // 信息性：output 的子集，不重复计费
  estimated                  // 是否由估算/保守暂估
  raw                        // 原始 usage JSON（审计/重算）
}
```

| profile | 状态 | 归一化规则 / 备注 |
|---|---|---|
| `openai_chat_v1` | **P0** | `prompt_tokens` 包含缓存；`cache_read_tokens = prompt_tokens_details.cached_tokens`；`cache_write_tokens = prompt_tokens_details.cache_write_tokens`（若 profile 声明存在）；`input_uncached = max(0, prompt_tokens - cache_read - cache_write)`；`output_tokens = completion_tokens`；`reasoning_tokens = completion_tokens_details.reasoning_tokens`（信息性）。流式需 `stream_options.include_usage=true`（由网关注入），终态 usage chunk 才是完整合同。 |
| `deepseek_chat_v1`（示例） | P1 | 独立 profile：`prompt_cache_hit_tokens` / `prompt_cache_miss_tokens` 等字段单独映射并配 fixtures；在 profile 实现前，带这些字段的响应被视为未声明，**不得静默按未缓存计费**。 |
| `anthropic_messages_v1` | P1 | 独立 profile：`input_tokens` 不含缓存；`cache_creation_input_tokens` 按 5m/1h 明细分拆；`message_start` 只作种子，带 `stop_reason` 的 `message_delta` + 完整 output usage 才是终态合同。 |
| `gemini_generate_content_v1` | P1+ | 推理 token 可能是独立加项；届时把 `output_billable = output + reasoning` 并更新公式，不改变账本内核。 |

- **流式中断 / 不完整 usage**：统一按 §6.2.4 处理——没有终态 usage 合同就按预留上限保守暂估（`actual=reserved`，`estimated=true`，`settlement_reason='incomplete_usage'`），**不**用 `message_start` 或中途累计值当最终账单；不把缺失 usage 当 0。
- **未声明字段**：`raw` 保留完整 usage；若响应含 profile 未声明的可计费字段，按预留上限保守结算，标记 `unpriced_usage=true` 并暂停该 route（或要求管理员更新 profile/价格），不静默猜测。

**价格公式**：

```text
cost_micros =
  ceil(input_uncached * p.input / 1e6)
+ ceil(cache_read * p.cache_read / 1e6)
+ ceil(cache_write_5m * p.cache_write_5m / 1e6)
+ ceil(cache_write_1h * p.cache_write_1h / 1e6)
+ ceil(cache_write * p.cache_write / 1e6)
+ ceil(output * p.output / 1e6)
```

- 若某类 usage > 0 但价格缺失：准入阶段要求该 route 的 price book 覆盖其 profile 可能产生的计费类别（至少 input/output，以及可能出现的 cache read/write），否则拒绝使用该 route；若响应中仍出现未预配字段，按保守 fallback（至少 input 单价，或管理员配置的更高 fallback）计费并告警，**不把未知当 0**；在补齐前阻止该 route 继续承接可能触发该字段的请求。供应商用量 API 对账为 P1。
- 价格版本在 Attempt 准入时固定并写入 `attempts.price_book_id`；同一 Step 的多个 Attempt 可能使用各自版本，账本按各自版本结算；管理端改价不影响已准入的 Attempt。
- **推理 token**：v1 的 `openai_chat_v1` 假定 `completion_tokens` 已包含推理 token（`reasoning_tokens` 仅信息性）；route 必须声明 `output_cap_includes_reasoning=true` 才能准入。无法验证该假设的模型/模式不予支持，避免低估预留。未来 Gemini 等独立加项在各自 profile 里处理。

#### 6.6.3 为什么不直接做“全厂商字段映射”

供应商 usage 的包含关系、流式终态、缓存字段和推理字段语义不同；1:1 映射会把错误藏进账单。v1 用**单一、显式声明的 profile** + 规范 usage + 原始 usage 留存保证可验证；接入新厂商时，先定义 profile 与 fixtures，再允许该 route 承接流量，而不是把“OpenAI-compatible”当作已支持。

### 6.7 取消、截止时间与租约

- **Run cancel**：`POST /v1/runs/{id}/cancel` 在事务中 `UPDATE runs SET state='cancelled' WHERE state='active'`，并 `NOTIFY run_events, '<run_id>:cancel'`；cancel 幂等（已取消/已结束返回当前状态）。admission、`retryable_failed` 重试认领、结算、`resolve_unknown` 都会先锁/更新 `runs` 行；cancel/complete 也只通过 Run 行的锁/条件更新改变状态，因此它们与“新准入/重试”是串行化的：cancel 先提交则重试看到 `state=cancelled` 并在 Step CAS 之前回滚；重试先提交则 cancel 等它提交后再取消刚创建的 Attempt。`complete` 用条件更新检查没有活跃 Attempt 且没有未决 `unknown_hold`，避免“刚检查完没有在途，另一个 step 又准入”的竞态。已取消/已过期 Run 仍可持有未决 `unknown_hold`；`resolve_unknown` 与 cancel 解耦，保证挂账最终结清。
- **传播**：每个数据面副本有一个 Postgres `LISTEN` 连接；收到通知后取消本副本 `run_id → []cancelFunc` 注册表中的所有上游请求。为防止 LISTEN 连接断开/丢通知，对本地有在途请求的 Run 每 1s 兜底轮询一次状态（低成本、保证最终一致）。
- **边界**：已提交的流被 Run cancel 时，客户端收到错误终态；未提交的直接返回 409/504；未派发的 Attempt 释放预留。关闭时不能把在途结果当成功。
- **deadline**：每个上游请求的 context 由 `min(attempt_timeout, first_semantic_idle, run.deadline_at, step deadline)` 派生；deadline 到达即取消。Run 过期由 Worker 标记 `expired`，清理不活跃 Run。
- **idle TTL**：每次成功准入延长 `idle_expires_at = min(now + idle_ttl_seconds, deadline_at)`；**只有无活跃 Attempt、无未决 `unknown_hold` 的 Run 才会因 idle 过期**（正在流式生成的 Run 不因 idle 被误杀；长时间只思考/调用外部工具的 Agent 可调用 heartbeat）。硬 `deadline_at` 无论如何都会取消在途。
- **客户端断连**不取消整个 Run，也不取消已派发的当前 Step（见 §6.4.4）；它只结束当前 HTTP 交付，step 继续到终态，客户端之后用同 key 重取结果（capture 开启时回放）。显式 Run cancel 才取消整条 Run 的在途 Attempts。

### 6.8 可观测性、安全与隐私

**Trace/Span**（W3C trace context 透传；网关作为子 span）：

- `runledger.run`：run_id、agent、state、limits；
- `runledger.step`：step_id、idempotency key hash、request hash、route policy、step state；
- `runledger.attempt`：attempt_no、provider、model、route、price_book、reserved、actual、estimated、settlement_reason、error_class、TTFT、first_semantic_at、finish；
- GenAI 属性：`gen_ai.request.model`、`gen_ai.response.model`、`gen_ai.usage.input_tokens`、`gen_ai.usage.output_tokens`（按 OTel GenAI 语义约定；如字段名随规范更新，集中在 obs 层）；
- **默认不记录到日志/Trace**：messages、tool schema、tool 参数、响应正文、prompt；capture（FR-14）是独立的加密幂等回放存储（默认开启、可显式关闭、短 TTL、有大小上限），不进入 Trace/日志，可删除。

**Prometheus 指标**（标签避免高基数：tenant/project 可做聚合或可选）：

- `runledger_admission_total{result,reason}`、`runledger_reserve_micros`、`runledger_spend_micros`、`runledger_unknown_held_micros`
- `runledger_step_duration_seconds{state}`、`runledger_upstream_ttft_seconds{route}`
- `runledger_attempts_total{provider,model,outcome}`、`runledger_fallback_total{reason}`
- `runledger_stream_events_total{type}`、`runledger_settlement_failures_total`、`runledger_recovery_unknown_total`
- `runledger_capture_skipped_total{reason}`、`runledger_capture_bytes`、`runledger_detached_streams`、`runledger_detached_stream_rejected_total`
- `runledger_gateway_overhead_seconds{phase}`

**安全清单**：

- API Key：`lg_<prefix>_<secret>`，DB 存 `prefix` + `SHA-256(secret + pepper)`；不存明文；常量时间比较；撤销/过期在认证缓存中失效。
- Provider 密钥：AES-256-GCM 加密，master key 来自环境变量/KMS，不写日志/不返回；管理 API 只返回掩码。
- Admin API：独立端口/监听地址、独立 Bearer Token（或未来 OIDC）、审计日志；默认不暴露到公网。
- SSRF：Provider base URL 只能由管理员配置；禁止请求重定向到未配置主机（`CheckRedirect` 拒绝）；校验 scheme；支持出站 allowlist/私网策略（自托管 vLLM 允许私网需显式配置）。
- 输入边界：请求体大小上限（如 10 MiB，可配）、prelude 缓冲上限、单 SSE 事件上限、header 上限；防止慢客户端/慢上游占用。
- 错误脱敏：不把上游原始错误体（可能含密钥/内部信息）原样回显；按 taxonomy 转换为受控错误；日志记录上游请求 ID 而不记录 Authorization。
- 响应 capture（FR-14）：受治理 Run 默认开启、可显式关闭；密文存储（AES-256-GCM，AAD 绑定 run/step）、TTL 默认 15 分钟、单步默认 ≤1 MiB/硬上限 4 MiB、per-replica 内存预算；独立连接池写入、不进入日志/Trace；Run/租户删除与 TTL 清理会删除密文。
- 租户隔离：所有 SQL 都带 tenant 过滤或经由 ID（UUIDv7/ULID）关联校验；禁止跨 Run 的幂等键命中。

### 6.9 API 草图

**创建 Run**（需要 `runs:create` 的编排器 key；响应可附带只显示一次的 run-scoped key，供 Agent 只调用 `/v1/chat/completions`，不能创建新 Run）

```http
POST /v1/runs
Authorization: Bearer lg_orchestrator_...
Content-Type: application/json

{
  "agent": "research-agent@0.3.1",
  "budget": {"limit_micros": 5000000, "currency": "USD"},
  "limits": {"max_steps": 25, "deadline_seconds": 900, "idle_ttl_seconds": 300},
  "routing": {"alias": "research-agent", "mode": "pin"},
  "capture": {"response": true},
  "loop_guard": {"mode": "warn", "window": 8, "threshold": 3},
  "metadata": {"trace_id": "..."}
}
```

```json
{
  "id": "run_01J...",
  "state": "active",
  "budget": {"limit_micros": 5000000, "currency": "USD"},
  "limits": {"max_steps": 25, "deadline_at": "2026-12-19T12:00:00Z"},
  "routing": {"alias": "research-agent", "mode": "pin", "pinned_route": null}
}
```

**受治理的 Chat Completion**

```http
POST /v1/chat/completions
Authorization: Bearer lg_run_scoped_...     # 绑定 run_01J...，无 runs:create
X-Run-Id: run_01J...                        # 必须与 key 绑定的 run 一致
Idempotency-Key: run_01J...-step-007        # 必填；同一 step 重试必须复用
Content-Type: application/json

{
  "model": "research-agent",
  "stream": true,
  "stream_options": {"include_usage": true},
  "max_tokens": 1200,
  "messages": [
    {"role": "system", "content": "You are a research agent..."},
    {"role": "user", "content": "..."}
  ],
  "tools": [{"type": "function", "function": {"name": "search", "parameters": {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}}}]
}
```

响应头（提交前）：`X-Run-Id`、`X-Step-Id`、`X-RunLedger-Attempt`、`X-RunLedger-Route`（可按策略隐藏）、`X-RunLedger-Run-Remaining-Steps`、`X-RunLedger-Run-Remaining-Micros`（准入时快照，不是实时保证）。

**错误响应（示例）**

```json
{
  "error": {
    "message": "run budget exceeded: need 104000 micros, remaining 52000",
    "type": "invalid_request_error",
    "code": "run_budget_exceeded"
  }
}
```

**HTTP 状态与 SDK 重试契约**：OpenAI 官方 Java / Python / TypeScript SDK 默认会重试 `408 / 409 / 429 / >=500`，并识别 `x-should-retry: true|false` 响应头（非 HTTP 标准；Java SDK 默认最多重试 2 次）。**只把状态码映射对是不够的：所有不可恢复的 409 必须显式 `x-should-retry: false`**，否则 `idempotency_key_reuse` / `step_terminal_no_retry` / `run_cancelled` 会被 SDK 盲目重试。([openai-java README](https://github.com/openai/openai-java#retries)、[openai-python](https://raw.githubusercontent.com/openai/openai-python/main/src/openai/_base_client.py)、[openai-node](https://raw.githubusercontent.com/openai/openai-node/master/src/client.ts))

| 场景 | HTTP | `code` 示例 | `x-should-retry` | 说明 |
|---|---:|---|---|---|
| 预算不足（预留失败或 clamp 后仍低于最小输出） | 402 | `run_budget_exceeded` / `project_budget_exceeded` / `tenant_budget_exceeded` | `false` | SDK 默认不重试 402；其他客户端也应按不可重试处理 |
| 同 key 原 Step 仍在执行 | 409 | `step_in_progress` | **`true`** + `Retry-After: 1` | 只允许退避重试；同 key 的重复请求不会新派发 |
| 同 key 不同请求体 | 409 | `idempotency_key_reuse` | `false` | 终态，需换 key 或修正请求 |
| 同 key 命中终态且无回放 | 409 | `step_terminal_no_retry` / `step_already_succeeded` | `false` | capture 可用时不应走到这里，而是直接回放 |
| Run 已取消/非 active、步数用尽、路由不兼容 | 409 | `run_not_active` / `max_steps_exceeded` / `run_route_pinned` / `run_route_incompatible` | `false` | 终态；Agent 应停止/收敛，不要换 key 重试同一意图 |
| Loop Guard `block` 触发 | 409 | `run_loop_detected` | `false` | 见 §6.10；默认 `warn` 不阻断 |
| 请求/能力不支持或参数非法 | 400 / 422 | `unsupported_feature` / `max_output_tokens_exceeds_policy` / `max_input_tokens_exceeded` | `false`（默认不重试） | 显式失败优于静默降级 |
| 认证/策略拒绝 | 401 / 403 | `invalid_api_key` / `policy_denied` | `false` | — |
| 上游暂不可用（无可用候选，未产生 Step） | 503 | `no_healthy_route` | 默认 `true`（或不设置） | 可安全重试；同 key 无副作用 |
| 上游瞬态失败耗尽（Step 可重试） | 429 / 503 | `upstream_rate_limited` / `upstream_unavailable` | 默认 `true` + `Retry-After`（若有） | 仅当 Step=`retryable_failed`；同 key 重试安全 |
| 提交前超时/歧义失败，Step 已终态 | 504 | `upstream_timeout` | 默认 `true` 会触发 SDK 重试 | 同 key 重试会命中 `409 step_terminal_no_retry`（`x-should-retry:false`），不会重复派发；若想避免首次自动重试，可在响应上设 `false` |
| 已提交后上游中断/取消 | 200（已发头） | 流内 `runledger_stream_error` | 不适用 | 不发 `[DONE]`；由客户端终态校验识别 |

- 对于**所有**终态 409 都返回 `x-should-retry: false`；`step_in_progress` 返回 `x-should-retry: true` + 短 `Retry-After`。这两条是错误码设计的硬约束，需在 `C10b` 用官方 SDK 验证实际重试次数。
- 其他非 OpenAI SDK 可能忽略该头；README 需给出错误码分类与“终态错误不要重试”的说明。不要把 5xx 之外的不可恢复业务错误伪装成 429。

**Run 摘要**

```json
{
  "id": "run_01J...",
  "state": "active",
  "budget": {"limit_micros": 5000000, "reserved_micros": 180000, "spent_micros": 1240000, "unknown_held_micros": 0, "remaining_micros": 3580000},
  "steps": {"admitted": 7, "succeeded": 6, "failed": 0, "in_progress": 1},
  "route": {"pinned": true, "route": "openai/gpt-5.6-sol", "cache_domain": "openai:org-..."},
  "usage": {"input_uncached_tokens": 18000, "cache_read_tokens": 120000, "cache_write_tokens": 0, "output_tokens": 3200, "reasoning_tokens": 400},
  "cost": {"settled_micros": 1240000, "cache_saved_micros": 54000},
  "flags": ["tool_schema_changed"],
  "timeline": [{"t": "...", "type": "route_pinned"}, {"t": "...", "type": "tool_schema_changed", "step_id": "..."}]
}
```

**取消**

```http
POST /v1/runs/run_01J.../cancel
Authorization: Bearer lg_...
```

### 6.10 Runaway Loop Signal（FR-18：启发式 Agent 行为信号）

**定位**：这是 Core v1 的“Agent 行为观察”增量——复用已经解析的流式 `tool_calls` 与 Postgres，不引入 MCP/Redis/新中间件。它**不是硬保证**：抓不住每轮上下文增长的语义循环，也看不到工具执行结果；**真正的硬边界仍是预算、步数、截止时间**。默认只警告不阻断，`block` 必须由 Run 创建者显式开启。

**提取与存储**：

- 仅对**成功完成**的 Step，用组装好的 assistant `tool_calls`（OpenAI Chat profile；name + 完整 arguments 字符串）生成指纹；流中断/失败/未完成的 tool_calls 不记录。
- arguments 先做 canonical JSON（对象 key 排序、去空白、保留数组顺序与数值语义）；若 arguments 不是合法 JSON，则以原始字符串作为规范化输入并标记 `parse_error`，不阻止记录。指纹为 `HMAC-SHA256(server_key, "tool_call\0" + name + "\0" + canonical_args)`；**不存原始参数**。
- 每个完整 tool_call 一行写入 `run_tool_fingerprints`（`run_id, step_id, call_index, fingerprint`），与 Step 结算同一事务、在成功终态前提交；量很小（通常 0–2 行），不属于 capture 大字段。
- **看不到的部分**：网关不执行工具，默认不知道工具是否报错/结果是否变化；工具错误风暴、MCP 调用结果、跨轮语义无进展属于 P1（需要读取下一轮请求里的 `role=tool` 或接入工具平面）。

**检测与策略**：

- Run 创建参数：`loop_guard = {mode: "off" | "warn" | "block", window: 8, threshold: 3}`，默认 `{mode:"warn", window:8, threshold:3}`。策略在 Run 创建时快照到 Run（`runs.loop_guard_*`）且不可变；要改策略需新建 Run。
- **检测在 Step t 结算时完成（不是等 Step t+1 再扫描）**：Step t 成功的结算事务本来就持有 Run 行锁；在同一事务里写入 `run_tool_fingerprints` 后，用最近 `window` 条（`ORDER BY id DESC LIMIT window`）统计“最新一条所属指纹”的出现次数。若 ≥ `threshold`：写 `run_events(loop_suspected)` 并置 `runs.loop_suspected_at = COALESCE(loop_suspected_at, now())`；若 `mode=block`，同一事务再置 `runs.loop_blocked_at = COALESCE(loop_blocked_at, now())` 并写 `loop_blocked` 事件。**Step t 本身已经完成，照常结算/回放，不受影响。**
- **跨步阻断（block 模式）**：Step t+1 的新 Step 准入事务在 `UPDATE runs ... WHERE ... AND loop_blocked_at IS NULL` 上失败（0 rows ⇒ 读取原因）→ `409 run_loop_detected`（`x-should-retry:false`），Step 插入/名额/预算/上游全部不发生。`retryable_failed` 重试认领事务在锁 Run 后先检查 `loop_blocked_at`，非空即 409，Step 保持 `retryable_failed`，不认领。**已完成 Step 的同 key 幂等回放（capture 可用）仍在准入阻断之前处理，不受 loop_blocked 影响**；被阻断的是新的 Step/新的生成。
- **warn 模式**：不置 `loop_blocked_at`；Step t+1 正常准入，响应头 `X-RunLedger-Loop-Signal: repeated_tool_call; count=<n>; window=<w>`（由 `loop_suspected_at` 与最近指纹数计算），写 `loop_suspected` 事件，Run 摘要显示 `loop_suspected=true`。这是建议 Agent 收敛的信号，不会阻止执行。
- **block 错误体**只包含 `count/window/tool_name`（可选）与“请基于已有信息收敛或请求人工介入”的提示，不包含参数。若 Step t 正在执行时另一个并发 Step 已把 `loop_blocked_at` 置位，已准入的在途 Step 允许完成；只有之后的新 Step/重试被阻断。
- 并发前一步的 tool_calls 可能尚未结算，因此并发 fan-out 下信号仍是**尽力而为**；已发出的重复工具调用无法撤回（网关不执行工具）。要更强拦截，需要工具平面/客户端配合（P1）。
- 测试 `C11b`：相同参数（JSON key 重排仍视为相同）连续 3 个成功 Step 后，Step 3 结算置位 `loop_suspected_at`（warn）或 `loop_blocked_at`（block）；Step 4 在 warn 下放行且有头/事件，在 block 下返回 409、无 Step/Attempt、无上游、无预算消耗、SDK 只发 1 次；不同参数/不同工具/窗口淘汰不触发；参数 HMAC 不存原文；失败/中断 Step 的未完成 tool_calls 不记录；`mode=off` 不检测；已成功 Step 的同 key 回放在 block 模式下仍返回原结果而非 409。

---

## 7. 正确性验证、性能评估与验收

### 7.1 必须证明的不变量

| 编号 | 不变量 | 主要测试 |
|---|---|---|
| I1 | 限额非空时，任何新 admission/retry 认领都不会使任一账户的 `spent + reserved + unknown_held + r` 超过 limit | C1 并发准入；随机化属性测试（用模型/账本模拟器） |
| I2 | 结算幂等；同一 Attempt 对每个账户的 reserve/release/charge/unknown_hold/unknown_charge 各至多一条；普通结算与 `resolve_unknown` 互斥；重试/迟到不改变余额 | C2 重复结算；对账测试 C8 |
| I3 | 同 Run + 同 Idempotency-Key + 同请求体：任一时刻至多一个活跃 Attempt；进入“可能已生成/成功/终态”后不再派发；只有 `retryable_failed` 可再次派发，且并发重试只有一个原子认领赢家；capture 可用时成功结果可回放 | C3 并发幂等 |
| I4 | 提交点之前失败对客户端透明（无 200/内容）；提交点之后不产生新上游调用，并且**不发送成功终态**；正常情况下发流内错误对象，网关自身崩溃时以“无终态 EOF”结束（要求终态校验的客户端可识别，兼容性边界见 §6.4.3） | C4/C5/C10 故障注入 |
| I5 | 活跃 Attempt 有租约；崩溃/超时后先 `unknown_hold`，到 `resolve_after` 由幂等 `resolve_unknown` 按预留上限入账；不自动释放；逐账户账本可重建 | C2 进程崩溃注入 |
| I6 | Run 取消/截止时间正确传播到各副本并取消在途；客户端断连在 `detached_stream_limit` 有名额时不取消已派发 Attempt，而是继续到终态并结算/捕获；无名额时取消并按不完整 usage 保守暂估；Run 不继续准入 | C6/C6b/C7 |
| I7 | 受支持的协议 profile 经过网关后语义一致；usage 到 micros 的计算与 fixture 完全一致；未声明的 usage 语义不被静默当作支持 | C8/C10（P1：C13） |
| I8 | 默认日志/Trace 不含 prompt/工具参数/密钥；capture 密文且受 TTL 限制；Run 不能绕过 Project/Tenant 上限 | C12 检查 |

### 7.2 测试矩阵

**C1 · 并发预算悬崖**：Run 上限 $5.00（Project/Tenant 上限设得更高）；启动 100 个并发 step，每个预留 $0.60（mock 上游延迟 2s）；期望最多 8 个完成预留/派发，其余收到 402；任意时刻查询 DB 满足预算不变量；上游实际费用低于预留时，完成后释放差额，后续 step 可继续（但不会超过上限）；Run/Project/Tenant 三个账户各自都有 `reserve`/`release`/`charge` 条目，逐账户余额与 ledger 重算一致。对照组：Tenant/Project 设 `limit_micros IS NULL` 时，其账户行不被热路径锁定/更新（无对应 ledger 条目），只由 Run 级账本/遥测聚合。

**C1b · 保守预留放大与显式输出 clamp**：构造 80K 输入、90% 缓存命中、`max_tokens=8192` 的 route 与真实价格表，Run 余额只够“输入预留 + 4096 输出”：

- clamp 关闭：请求 8192 输出 → 402，无上游派发，余额/步骤名额不变；客户端不传输出上限时上游收到策略默认 2048（不是模型最大值）；显式超过 `max_output_tokens_cap` → 400。
- clamp 开启：请求 8192 → 准入时 `out_eff` 降到可负担值并注入上游，响应头 `X-RunLedger-Output-Clamped: true` 与 `X-RunLedger-Effective-Max-Output` 正确；若可负担输出 < `min_output_tokens` → 402；成功后账本无超支。
- 验证 clamp 路径与普通路径都使用锁定的账户余额和内存价格快照，不在持有 Run/账户锁时做 tokenizer 计算或价格表查询。

**C2 · 崩溃、租约与 unknown 生命周期**（Run/Project/Tenant 均设置限额的三层账户；另测无上限层级跳过）：

- `reserved` 已提交、上游未调用时杀进程（未进入 `dispatching`）；租约过期 + grace 后 Sweeper 释放，Step 变为 `retryable_failed`。
- 进入 `dispatching` 且 mock 已收到请求后杀进程；租约过期 → `unknown_hold`（`reserved−r, unknown_held+r`，每账户一条）；到 `resolve_after` 后 `resolve_unknown` → `unknown_charged`（`unknown_held−r, spent+r`）。并发重复执行 `resolve_unknown` 100 次余额不变，迟到普通结算被拒绝（no-op）。
- 流式 `streaming` 中途杀进程：同上；不会因为 `deadline_at` 尚未到而误伤仍在续租的活流（另测长思考无事件时租约续期）。
- 已收到终态 usage、但未结算时杀进程：因结算未提交，最终按预留上限入账（保守）；P1 对账后再 adjust。
- 逐账户用 `ledger_entries` 重建 `budget_accounts`（Run/Project/Tenant）完全一致。

**C3 · 幂等、预算顺序与回放**：

- 同一 `(run_id, idempotency_key)` 并发 50 次（相同请求体、上游延迟使首批处于 `in_progress`）；mock 只收到 1 次请求；1 个成功，其余 `step_in_progress`/`step_already_succeeded`；不同请求体同 key → `409 idempotency_key_reuse`；缺少 `Idempotency-Key` → 400。
- 预算已耗尽或 `max_steps` 已用尽时，用已有 key 重试不返回 402/步数错误，而返回既有 Step 的幂等状态/回放结果。
- 默认 capture 开启：已完成 Step 的同 key 重试回放相同响应（`Idempotency-Replayed: true`，无新 Attempt/ledger）；显式关闭 capture / 过期 / 超限时返回 409。capture 中响应以密文存储，TTL 到期被清理；显式关闭的 Run 不写 `step_responses`。
- 瞬态 `retryable_failed` 并发同 key 重试：只有一个请求成功原子认领并新建 Attempt；同时模拟“认领成功但预算不足”，事务回滚后 Step 仍为 `retryable_failed`，不会卡在 `in_progress`。

**C4 · 提交前回退透明（真实 Spring Boot/Tomcat 容器，不用 MockMvc）**：候选 A 在 prelude 返回 5xx/断开；候选 B 正常流；客户端只收到一个正常 200 流（无 A 的 prelude，且在首个语义事件前抓包/原始 socket 确认没有任何 HTTP 响应字节）；账本记录 A 的释放或 `unknown_hold` 与 B 的 charge；预算足够时 A 的 hold 不导致总超限，预算不足时回退失败但账务正确。若当前容器/框架提前 commit，按 ADR-0011 退到原生 Servlet/Jetty handler 后重跑。

**C5 · 提交后失败与不完整 usage**：

- (a) 上游在首段文本后中断、未发终态 usage：客户端收到错误 chunk 且无 `[DONE]`；不请求候选 B；Attempt=`interrupted`，`settlement_reason=incomplete_usage`，按预留上限 `release+charge`（净不释放），`estimated=true`；后续同 key 409，新 key 才能继续。
- (b) 上游满足 profile 的终态合同（完整 usage chunk + 按 `terminal_mode` 正常结束）后才断开：按实际 usage 结算，网关随后向客户端发送 `[DONE]`；若网关在“上游已完成、本地尚未结算”的窗口崩溃，则按 C2 的 unknown/预留上限路径处理，而不是乐观按估算释放。
- (c) 流以正常 finish_reason 结束但缺少 `[DONE]`：当 route 的 `terminal_mode=require_done` 时判 `interrupted`；当 `terminal_mode=finish_reason_sufficient` 且 usage 完整时判成功；两种模式都有测试。

**C6 · 客户端断连（continue 语义 + 有界孤儿流 + capture 边界）**：

- 名额可用时客户端在流中中断连接：mock 上游**不被取消**并继续完成；Step 走到 `succeeded`，按终态 usage 结算；Run 仍 active；默认 capture 同 key 重试直接回放（无新上游请求/ledger）；显式关闭 capture 的 Run 返回 409；两种配置都不得产生重复生成。
- 把 `detached_stream_limit` 占满后再断连：新的 Step 取消上游，Attempt 以不完整 usage 保守暂估（不释放预留），`detached_stream_rejected_total` 增加；内存/虚拟线程有界。
- 响应超过 `capture_max_bytes`：停止缓冲（不无限增长）、仍正常结算/发终态，但同 key 重试 409；capture DB 写入失败/超时：结算仍提交、终态正常发送、无回放；用故障注入验证 capture 与结算不在同一事务。

**C6b · capture 存储隔离**：模拟 `step_responses` 写入慢/失败（锁表/断连/超大 payload），断言 `budget_accounts` 结算事务不被阻塞且已提交；`step_responses` 使用独立连接池，不持有账本行锁；TTL 清理后同 key 返回 409。

**C7 · Run 取消跨副本与竞态**：2 个网关副本，各 5 个在途流；cancel 后 ≤2s 上游请求全部取消；未提交的请求得到 409/504（已连客户端）；已提交的得到错误终态；拿到终态 usage 的按实际结算，否则按预留上限保守暂估；unknown hold 按 `resolve_after` 处理；新 step 立即 409。**竞态测试**：并发重复多次（a）`retryable_failed` 重试认领 vs cancel/complete：最终要么 Attempt 在 cancel 前提交并被取消，要么重试被拒绝；不存在 cancel 已返回后仍派发的新 Attempt；（b）complete 与 new step 并发：complete 返回成功则之后无新 Attempt 被准入；返回 409 则说明仍有活跃 Attempt/未决 hold。

**C8 · Usage / 价格 / 账本表驱动**：为 v1 的 OpenAI Chat profile 构造 non-stream/stream fixtures（cached、cache_write、reasoning、字段缺失、未知字段），断言规范 usage、`cost_micros`、`settlement_reason`、每账户 ledger 条目精确匹配；验证三层均设限额时逐账户重建一致，并验证同一 Attempt 在三层上的金额一致（不把三层相加）；验证不支持/未声明的 usage profile（如带 DeepSeek 缓存字段的响应）不会静默按未缓存处理，而是被拒绝或按声明的保守规则处理并告警。Anthropic fixtures 归入 C13（P1）。

**C9 · SSE 解析 fuzz**：任意字节切分（1 字节、UTF-8 中间切分、CRLF、多行 data、注释、非法 UTF-8）；事件解析与参考实现一致；无 panic、无无限缓冲；prelude 超限按协议错误在提交前处理。

**C10 · 协议差分、工具调用与终态合同**：通过 mock 上游（OpenAI Chat profile）对比直连与经网关的流式事件序列；验证 assistant 文本、tool_calls（id/name/arguments）重建一致；官方 OpenAI Python SDK 跑通 streaming/tools/non-streaming；覆盖：正常 `[DONE]`、上游 EOF 无 `[DONE]`（按 `terminal_mode` 成功或中断）、提交后错误 chunk（SDK 行为记录在 README）、网关在提交后崩溃导致无终态 EOF（客户端校验器应判失败）。

**C10b · SDK 重试契约**：主测 **OpenAI Java SDK（当前 5.x）** 对准 mock gateway，并以 OpenAI Python/TypeScript SDK 作为可选的跨语言对照，验证：（a）`409 idempotency_key_reuse` / `step_terminal_no_retry` / `run_cancelled` 且 `x-should-retry:false` 时，SDK 只发出 1 次 HTTP 请求；（b）`409 step_in_progress` + `x-should-retry:true` + `Retry-After` 时，SDK 按重试策略重试同一 key；（c）402/400/422 不被重试；（d）无 `x-should-retry:false` 的 409 会被 SDK 重试（验证 mock 确实触发了默认行为，避免测试假阳性）。SDK 版本记录在 Maven/测试依赖锁定文件中。

**C11 · 路由固定与缓存亲和**：Run 首个 Step 在准入事务中 pin 到 A；并发 fan-out 首步（N 个同时准入）全部使用同一个 pin（只有一个 `route_pinned` 事件，所有 Step route=A）；后续价格变化/候选 B 更便宜时不切换；A 熔断且策略允许时，回退到 B 的 Step 到达提交点后条件更新 pin，记录 `cache_affinity_broken`/`fallback_route_switch`，已在 A 上在途的 Step 被显式记录为 `concurrent_old_route_step`，之后新 Step 全用 B；pin CAS 失败的并发 fallback 记录 `pin_race_lost` 且不覆盖最终 pin。工具定义变更（包括重排）记录 `tool_schema_changed`；Run 摘要与事件一致：稳态下所有 Step 的 route 与 pin 一致，任何例外都有事件。

**C11b · Runaway Loop Signal（跨步阻断）**：脚本化 Agent 连续 3 个成功 Step 产出相同 `(tool_name, args)` 的 tool_calls（其中 args 的 JSON key 顺序不同但语义相同）。

- Step 3 结算完成后断言：`run_tool_fingerprints` 有 3 条相同 HMAC 指纹（不存原文）；`run_events(loop_suspected)` 写入；`runs.loop_suspected_at` 非空；`warn` 下 `loop_blocked_at` 仍为 NULL，`block` 下 `loop_blocked_at` 非空。**Step 3 本身成功结算，不被拒绝。**
- Step 4（`warn` 默认）：准入成功；响应头 `X-RunLedger-Loop-Signal: repeated_tool_call; count=3; window=8`；预算/账本照常。
- Step 4（`block`）：`409 run_loop_detected` + `x-should-retry:false`；无新 Step/Attempt、无预留、无上游请求；SDK 只发 1 次请求；`run_events(loop_blocked)` 仍可见。
- 已成功 Step 的同 key 重试（capture 可用）在 block 模式下仍走幂等回放、不被 409；`retryable_failed` 重试在 block 模式下同样被 409 拦截且 Step 保持 `retryable_failed`。
- 反例：只有 2 次重复、参数不同、工具不同、窗口淘汰后不触发；失败/中断 Step 的未完成 tool_calls 不记录；`mode=off` 不检测不拦截；并发 fan-out 中已准入的在途 Step 允许完成，只阻断之后的新 Step/重试。

**C12 · 安全、隐私与信任边界**：API key 只存 hash；Provider 密钥密文；Admin 未授权失败；重定向到非配置主机被拒；日志/trace 采样不含 prompt 字面量与密钥；超大请求/prelude 返回受控错误；**run-scoped key 不能创建新 Run**；**多个 Run 的总和不能绕过 Project/Tenant 上限**；capture 密文/TTL/删除/内存上限/独立连接池验证。

**C13 ·（P1）Anthropic 跨协议差分**：Anthropic Messages 请求/流式/工具/usage（message_start 种子 + message_delta 累计值覆盖、cache 5m/1h）经转换后用 OpenAI SDK 验证；中断/不完整 usage 与终态合同测试；中文/UTF-8、空文本块 prelude、tool_use 流式等边界。

### 7.3 性能基准计划（不预编数字）

- **方法**：同一台机器上，直接对 mock 上游 vs 经过 1/2 副本网关；mock 上游固定 200ms 非流式延迟与首 token 50ms/后续 10ms 的 SSE 流；Postgres 同机/同局域网；预热后取 p50/p95/p99；分别记录网关纯开销、TTFT、事件间延迟、CPU、RSS、DB 连接数。使用 k6/wrk 对网关施压，JVM 侧记录 `-Xlog:gc*`/JFR/RSS（虚拟线程与载体线程配置一并报告）；报告原始配置与脚本，允许复现。
- **负载档位**：50/200/500 RPS 非流式；100/300/500 并发 SSE 流；单 Run 并发 10 个 step 的争用场景；**单租户设置限额 + 多 Run 并发（热点行）vs 单租户不设限额（应跳过全局锁）**；无上限层级跳过锁的对照；长上下文高缓存命中场景下的预留/有效并发度与 clamp 对比。
- **停止条件**：若租户账户行争用成为瓶颈，记录基线并尝试 P1 优化（账户租约/分片），不把未验证的优化写进 v1 结论。
- **不要做**：只测回环、不测 Postgres、不测流式、不测并发预算，然后报一个“0.5ms”。

### 7.4 需求—机制—测试追踪

| 需求 | 机制 | 测试 |
|---|---|---|
| FR-01/10 | Run 状态机、NOTIFY、context；断连 continue | C6/C7 |
| FR-02 | 有上限层级账户、reserve-if-fits、逐账户 ledger、默认输出策略/opt-in clamp、无上限层级跳过 | C1、C1b、I1 |
| FR-03 | 强制 key、幂等快速路径、原子重试认领、Attempt 账本 | C2/C3 |
| FR-04 | append-only ledger、租约、sweeper、`unknown_hold`/`resolve_unknown` | C2 |
| FR-05/06 | 强制 key、canonical protocol、OpenAI Chat profile、`terminal_mode`、x-should-retry 契约 | C9/C10/C10b |
| FR-07 | 规范 usage + 价格快照 + profile 声明 | C8 |
| FR-08 | late commit、error terminal、incomplete usage 保守暂估 | C4/C5/C10 |
| FR-09 | Run pin/cache domain/tool hash | C11 |
| FR-11/12/13 | OTel、最小 Admin 与 scope、安全/trust model | C8/C12 |
| FR-14 | capture（密文+TTL+有界内存+独立连接池）与同 key 回放 | C3/C6b/C12 |
| FR-17（P1） | Anthropic 适配器 | C13 |
| FR-18 | 流式 tool_calls 指纹、Run 窗口、warn/block、x-should-retry 契约 | C11b/C10b |
| NFR-03/04 | 流式代理、连接池、有界缓冲、孤儿流限流 | 基准计划 |

---

## 8. 里程碑（单人兼职估算，需按实际调整）

| 里程碑 | 预计（兼职） | 交付物 | 退出标准 |
|---|---|---|---|
| M0 · 设计定稿 | 2–3 天 | ADR（账本/幂等/提交点/断连语义/信任边界）、schema、mock 上游协议 | 关键不变量与错误码评审通过；不再改核心对象定义 |
| M1 · 协议内核（OpenAI Chat profile） | 1.5 周 | canonical types、usage profile、OpenAI 适配器、SSE 解析器、mock provider、差分 golden 测试 | C9/C10（OpenAI 部分）通过；官方 SDK 跑通 stream/tools |
| M2 · Run + 账本 + 幂等回放 | 1.5 周 | schema、逐账户 reserve/settle、幂等快速路径、重试认领、capture 回放（密文+TTL）、最小 Admin/seed | C1/C3/C8（基础）通过；账本逐账户重建一致 |
| M3 · 流式语义 + 生命周期 | 1.5 周 | late commit、提交前 failover、提交后错误终态/不完整 usage、租约、unknown_hold、`resolve_unknown`、Sweeper、Run cancel、断连 continue | C2/C4/C5/C6/C7 通过；Core 可演示 |
| M4 · 工程化与证明（核心收尾） | 1–1.5 周 | 基础 OTel/Prometheus、Run 摘要、trust model、**Runaway Loop Signal（FR-18）**、Docker Compose、CI、故障注入、循环 Agent 演示、基础基准与 README | C11/C11b/C12 通过；stop line 全过；可对外展示 |
| v1.1（P1） | +2–3 周 | Anthropic 适配器/C13、provider-specific profiles、live attach、子 Run、完整 Admin、负载/soak 基准 | 按需推进，不影响 Core 不变量 |

> **Core 总计约 6–8 周兼职 / 3–4 周全职**。如果时间被压缩，最早可展示的切片是 M1–M3 的部分功能，但 C2/C5/C8 未通过前不应宣称“账本/流式语义完成”；先保证不变量，再扩展协议与外围功能。

---

## 9. 风险、反方观点与应对

| 风险/质疑 | 诚实评估 | 应对 |
|---|---|---|
| “这只是 LiteLLM 的一个功能，大项目会补上” | 确实是一个 feature wedge，不是新品类；大项目可能吸收 | 项目价值在**可验证的机制与深度**（并发不变量、崩溃恢复、提交点、协议差分），以及公开的 RFC/测试/基准；可作为贡献思路回馈社区；面试讲的是设计与证据，不是永久护城河 |
| 硬预算太保守，拒绝本来“实际够用”的请求 | 真实存在：80K、90% 缓存命中的长上下文示例中，按最坏情况预留约为实际的 7.5 倍（详见 §6.2.1）；不完整 usage 按预留上限暂估会更痛 | 默认输出上限 2048/策略上限 8192；**Core v1 即支持 opt-in `allow_output_clamp`** 并显式加头；暴露 `reserved_micros`/`reserve_breakdown`；长上下文 Agent 应提高 Run 上限；不默认放松硬上限；P1 再谈对账/软上限模式 |
| 未知失败按预留上限入账，可能多收费 | 是的，保守；但可避免预算被穿透 | 标记 `estimated/unknown`，保留对账与 `adjust` 补偿路径；与供应商 usage 对账是 P1；产品文案明确“unknown hold 是上限，不是最终账单” |
| 单 Postgres 行锁在租户级高并发成为瓶颈 | 可能；Run 级热点本身需要串行化，带限额的 Tenant 账户是全局热点 | **无上限（`limit_micros IS NULL`）的 Project/Tenant 完全跳过热路径预留锁**；带限额的 Tenant 行热点用基准单独测量；扩展路径：租户分片/账户租约、按 Run 预分配切片；不在没有基准前引入 Redis 双写 |
| capture/孤儿流拖垮内存或 OLTP | 若不设上限，8 MiB×大量断连流确实会；大 `BYTEA` 与账本同事务会拖慢预算短事务 | 默认 capture ≤1 MiB/硬上限 4 MiB；per-replica 捕获内存预算；**capture 独立连接池/事务、短超时**；断连 continue 受 `detached_stream_limit` 限流，超额则取消并按不完整 usage 暂估；基准/故障注入验证（C6/C6b） |
| 流式/SSE 边界 bug 多 | 真实存在；流式提交点、终态判定和错误语义本身就难 | 范围严格限定在 OpenAI Chat profile（Anthropic 与跨协议为 v1.1）；不支持显式拒绝；差分测试 + fuzz + 官方 SDK；先过 C9/C10 再做外围 |
| 没有 MCP/Agent 协议会被认为“不够 Agent” | 需要讲清楚边界：本项目是 Run 经济层 + Agent 行为信号层，MCP 是工具执行平面 | Core v1 已含 **Runaway Loop Signal**（从流式 tool_calls 检测精确重复，warn 默认/block opt-in）、工具调用流式保真、工具 schema hash、Run 级预算；MCP 治理 sidecar 放 v1.1，不重做 MCP 代理 |
| Loop Guard 误伤/过度承诺 | 精确重复抓不住语义循环，合法轮询可能误报；它不是硬保证 | 默认 `warn`，`block` 必须 Run 创建者显式开启；只作行为信号，硬边界仍是预算/步数/截止时间；测试 C11b 覆盖反例；P1 才引入工具结果/错误风暴/豁免规则 |
| SDK 自动重试绕过终态错误 | OpenAI Java/Python/TS SDK 默认重试 409；不加 `x-should-retry:false` 会放大终态错误 | 所有终态 409 强制 `x-should-retry:false`；`step_in_progress` 用 `true` + 短 `Retry-After`；C10b 用真实 SDK 验证 |
| “Agent 可以再开一个 Run 绕过预算” | 如果 Agent 有 `runs:create` 权限，确实可以；Run 上限不是防绕过边界 | 见 §2.4 信任模型：编排器创建 Run + run-scoped key；Project/Tenant 硬上限 + Run 创建策略兜底；C12 专门测试 |
| 过度工程/做不完 | 一个人容易失控；初版范围一度包含 Anthropic、完整 Admin、OTel 等 | 以 §4.4 的 Core v1 清单为唯一权威；Anthropic/跨协议、完整 Admin、高级可观测全部放 v1.1；不写前端；Postgres only；stop line 未过不扩围 |

**什么情况下应该调整方向**：

- 如果 SSE/prelude/终态差分测试（C9/C10）在 OpenAI Chat profile 上都不稳定，先把流式范围缩到能稳定通过的子集（例如先 non-stream + 提交前断开的流式），不要同时开 Anthropic 或更多 provider。
- 如果基准显示 Postgres 账本在目标负载下延迟不可接受，再评估“按 Run 预分配 + 账户租约”的批量预留方案，而不是直接换 Redis。
- 如果目标岗位更偏 Agent 框架/应用，可把演示 Agent 做得更完整；但项目卖点仍是后端正确性，不要变成又一个 LangGraph demo。

---

## 10. 求职表达与面试要点

### 10.0 与“后端 + Agent”岗位的对应关系

| 岗位关注点 | 项目中的可验证证据 |
|---|---|
| 后端并发与事务 | Postgres 条件 UPDATE / 行锁 / 固定锁序 / 唯一约束 / 幂等事务；C1/C2/C3 |
| 高可靠网络编程 | SSE 解析与转发、背压、取消句柄、延迟提交（原生 Servlet 不提前 commit）、优雅停机、跨副本取消（LISTEN/NOTIFY + 轮询兜底）；C4–C7/C9 |
| JVM/运行时工程 | Java 25 虚拟线程、JDK 24+ 无 synchronized pinning、分代 ZGC、HikariCP 账本池/capture 池隔离、流式期间不持连接；ADR-0011、M4 基准 |
| 分布式一致性 | 单源账本、unknown hold、失败分类、sweeper、账本重建；C2/C8 |
| 协议与兼容性 | OpenAI Chat profile 的流式/工具/usage 与终态合同（v1）；Anthropic 跨协议转换作为 v1.1 加分项；C10/C13 |
| 可观测与安全 | OTel/GenAI 语义、Prometheus、审计、密钥加密、SSRF、隐私默认；C12 |
| Agent 领域理解 | Run 生命周期、循环预算、步数/截止时间、Step 幂等/capture、工具调用流式保真、prompt cache 亲和、工具 schema 变化、**Runaway Loop Signal（重复 tool_calls 指纹）**；C4/C5/C10/C11/C11b |
| 工程判断力 | 明确拒绝 semantic cache/自动降级/MCP 重造；第一性原理与反方观点；§9 |

### 10.1 60 秒项目介绍（模板）

> 我发现 Agent 长循环的预算治理有个被现有网关忽略的缝隙：会话预算多是“记录后检查”，流式请求往往响应后才扣费，并发和重试可以穿透上限；而首段语义输出之后失败又没有清晰的协议语义。我设计并实现了一个以 Run 为治理单元的 OpenAI 兼容 AI Gateway，用 Postgres 单事务做有上限层级账户的保守预留、逐账户账本与幂等结算；把首段语义输出定义为提交点，实现提交前透明回退、提交后不换模型且不伪造成功终态；用强制 Step 幂等、capture 回放和 unknown hold 处理推理请求缺少可靠 provider 幂等键的问题；并利用流式旁路解析出的 tool_calls 做轻量 Runaway Loop Signal，在烧完预算前给 Agent 反馈。核心不变量都有并发、崩溃注入、真实 SDK 重试契约和协议差分测试，流式路径不做整包缓冲。

### 10.2 面试官可能追问的 9 个问题

1. **为什么用 Postgres 而不是 Redis 做预算？** 因为需要多账户集合原子性、持久化、idempotency 唯一约束，以及崩溃后可恢复；LLM 延迟远大于本地短事务。Redis 快但需要额外持久化/恢复与双写一致性。规模变大可以分片/租约，但账本源仍是 Postgres。
2. **怎么保证并发下不超支？** 条件 UPDATE 在行锁等待后基于最新已提交行重新评估，同一事务按固定顺序更新 Run 绑定的有上限账户（Tenant→Project→Run；上限为 NULL 的层级不参与热路径锁）；结算把 reserved 转 spent；unknown 不释放；用并发测试与账本重建验证。
3. **流式失败怎么处理？** 延迟 200 和内容直到首段语义事件（role-only/空块 prelude 缓冲，超限算提交前协议错误）；之前失败丢弃缓冲换候选（客户端无感）；之后失败发错误 chunk 且不发 `[DONE]`，不换模型；没有终态 usage 合同时按预留上限暂估（`incomplete_usage`），不乐观释放。明确“首段语义提交点”的 profile 级定义与兼容性边界（网关崩溃时以无终态 EOF 结束，需终态校验客户端）。
4. **幂等怎么做到？** 强制 Step 级幂等键 + 请求 HMAC；幂等快速路径先于预算检查；在途返回 409；已完成时 capture 可用则回放原响应（不派发、不记账），否则 409；只有确认未生成/未计费的瞬态失败允许用 `UPDATE ... WHERE state='retryable_failed'` 原子认领后重试；Attempt 独立结算，每账户用唯一账本键防重复；客户端断连不取消已派发 Step，而是继续结算/捕获，避免“结果丢失后重复生成”。
5. **为什么不做语义缓存/自动降级/智能路由？** 语义缓存会把“看起来成功”的错答案变成 200，且租户隔离风险高；自动降级会击穿 prompt cache、改变模型行为、破坏可审计性；Agent 长前缀下 Run 内固定路由更重要。智能路由需要评测数据，作为未来扩展。
6. **遇到 Postgres 或上游结果未知怎么办？** 账务 fail-closed：DB 不可用不放行；已派发但结果未知的 Attempt 不释放预留——先转 `unknown_hold`，租约过期由 sweeper 接管，`resolve_after` 后用幂等 `resolve_unknown` 按预留上限入账；之后可对账调整；普通结算与 `resolve_unknown` 互斥，迟到 usage 不能重复扣费。
7. **网关怎么识别 Agent 陷入死循环？为什么不是 MCP 工具执行？** 网关在流式旁路已经组装出完整 tool_calls；对成功的 Step 记录 `(tool_name, canonical_args)` 的 HMAC 指纹到 Postgres，**在该 Step 结算事务内（持 Run 行锁）**写指纹并评估窗口，置 `loop_suspected_at`；`block` 模式同时置 `loop_blocked_at`。Step t 本身照常完成；Step t+1 准入/重试在 409 `run_loop_detected`（`x-should-retry:false`）前不扣预算、不派发。默认 `warn` 加头/事件，`block` 需显式开启。它是启发式行为信号：抓不住语义循环，也看不到工具执行结果；硬保证仍是预算/步数/截止时间。工具结果/错误风暴和 MCP 治理是 v1.1 的 sidecar。
8. **为什么 OpenAI SDK 不会对终态错误反复重试？** OpenAI Java/Python/TS SDK 默认确实会重试 409；网关对所有终态 409 统一加 `x-should-retry:false`，`step_in_progress` 才用 `true` + 短 `Retry-After`，并用真实 Java SDK 的 C10b 验证（包括“无该头的 409 会被重试”的对照，防止测试假阳性）。
9. **为什么用 Java 而不是 Go？怎么保证流式延迟提交和尾延迟？** 瓶颈是事务正确性与流式状态机，不是微秒级转发。Java 25 虚拟线程让阻塞式 JDBC/OkHttp 读保持可读，JDK 24 的 JEP 491 基本消除 synchronized pinning；流式端点用原生 `HttpServletResponse`，不写 `SseEmitter`/`StreamingResponseBody`，首个语义事件前不提交；`Call.cancel` + 调度器实现超时/取消；Hikari 账本池/capture 池隔离、流式不持连接；用 `-XX:+UseZGC`（JDK 24+ 默认分代，不再加 `-XX:+ZGenerational`）。代价是启动/RSS 高于 Go，基准如实报告 RSS、GC pause、尾延迟。见 ADR-0011。

### 10.3 简历 Bullet 模板（**数字必须来自你的实测，不要编造**）

- 设计并实现 Run-aware AI Gateway（Java 25 / Spring Boot / PostgreSQL，OpenAI 兼容入口与 OpenAI Chat profile，Anthropic 适配为 v1.1 扩展），以 Agent Run 为单元管理预算、步数、截止时间与取消。
- 用单事务有上限层级账户 `reserve-if-fits` 与逐账户 append-only 账本，实现并发、流式中断与崩溃下的预算不变量；租约 + `unknown_hold` + 幂等 `resolve_unknown` 防止丢账/重复入账；通过 `__` 并发测试与崩溃注入，逐账户账本重建误差为 `__`。
- 设计流式“语义提交点”：首段语义输出前可透明 failover，之后不切换模型、不伪造成功终态；无终态 usage 的中断按预留上限保守暂估；协议差分/SSE fuzz 覆盖 `__` 个用例，工具调用参数保真。
- 实现强制 Step 幂等、capture 回放与 Attempt 级账本，解决 Agent/SDK 重试导致的重复生成；在 `__` 并发同 key 成功路径测试中上游派发次数为 1，瞬态未计费失败重试有原子认领保护；断连 continue 语义避免结果丢失；按 OpenAI Java/Python/TS SDK 的重试行为实现 `x-should-retry` 契约。
- 实现轻量 Runaway Loop Signal：从流式 tool_calls 提取 HMAC 指纹，在 Run 窗口内检测重复工具调用（默认 warn、可选 block），在不引入 MCP/新中间件的前提下提供 Agent 行为风控。
- 建立信任边界：编排器创建 Run、Agent 使用 run-scoped key，Project/Tenant 上限与 Run 创建策略防止新开 Run 绕过预算。
- 基于 Java 25 + Spring Boot + PostgreSQL 单一服务、`__` 副本部署；基准显示非流式网关引入 p95 `__` ms、流式提交后事件引入 p99 `__` ms（写明测试方法、RSS、GC pause 与虚拟线程配置）。

### 10.4 不要写进简历的话

- 不要写“实现零开销/零风险/保证 exactly-once 外部副作用”；截至调研未发现 OpenAI/Anthropic 推理 API 提供可用于此场景的幂等键保证，不能假设 provider 幂等；工具副作用也不在网关保证范围。
- 不要把“Run 级硬预算”写成“Agent 无法通过新开 Run 绕过”；必须说明 run-scoped key 与 Project/Tenant 的防绕过边界。
- 不要把厂商 README 的数字写成自己的实测结果。
- 不要把“支持 100 家模型”当亮点；你没做，也不需要做。
- 不要把“语义缓存/智能路由”写成卖点，除非你真做了并给出了正确性/收益证据。

---

## 11. 参考与延伸

- 调研与证据：[01-landscape-research.md](01-landscape-research.md)、[sources.md](sources.md)
- 关键外部依据：
  - [LiteLLM Agent Iteration Budgets](https://docs.litellm.ai/docs/a2a_iteration_budgets)、[LiteLLM #34732](https://github.com/BerriAI/litellm/issues/34732)
  - [Agent Router Usage-based Rate Limiting](https://theagentrouter.ai/docs/capabilities/traffic/usage-based-ratelimiting/)
  - [MCP 2026-07-28 changelog](https://modelcontextprotocol.io/specification/2026-07-28/changelog)
  - [awesome-ai-gateway 源码审计系列](https://github.com/cuihuan/awesome-ai-gateway)：gateway-anatomy、failover-reliability、virtual-keys-metering、caching-economics、mcp-agent-gateways
  - [OpenAI Chat Completions streaming events reference](https://developers.openai.com/api/reference/resources/chat/subresources/completions/streaming-events.md)（具体字段以当前 API 文档与 fixture 为准）
  - [Anthropic streaming 文档](https://platform.claude.com/docs/en/build-with-claude/streaming)（同上）
