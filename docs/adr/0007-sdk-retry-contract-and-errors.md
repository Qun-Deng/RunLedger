# ADR-0007: 真实 SDK 重试契约与错误分类

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0004, ADR-0008, `docs/02-first-principles-and-design.md` §6.9

## Context

OpenAI 官方 Java/Python/TypeScript SDK 的默认重试分类包含 `409`（以及 408/429/>=500），并支持 `x-should-retry: true|false` 覆盖。如果网关把不可恢复的业务冲突映射为裸 `409`，SDK 会自动重发（Java SDK 默认最多重试 2 次），放大错误、干扰测试与 Agent 逻辑。证据（2026-12-19 读取）：

- **openai-java**（主测，5.x）：README “Retries” 明确列出 `409 Conflict` 会被重试；OkHttp 重试器测试使用 `X-Should-Retry: false` 覆盖重试行为；社区源码 `RetryingHttpClient` 同样先检查 `x-should-retry`。([openai-java](https://github.com/openai/openai-java#retries))
- openai-python `_base_client.py`: `_http_stop_reason` 对 408/409/429/>=500 返回可重试；`x-should-retry == "false"` 优先返回 non_retryable。
- openai-node `client.ts`: `shouldRetry()` 同样先读 `x-should-retry`，然后对 408/409/429/>=500 返回 true。

## Decision

1. **`x-should-retry` 是签约响应头**（非 HTTP 标准；OpenAI Java/Python/TS SDK 支持；其他 SDK 可能忽略，README 需说明）。
2. **所有终态/不可恢复 409 强制 `x-should-retry: false`**。包括：`idempotency_key_reuse`、`step_terminal_no_retry`、`step_already_succeeded`（无 capture 回放时）、`run_not_active`/`run_cancelled`、`max_steps_exceeded`、`run_route_pinned`、`run_route_incompatible`、`run_loop_detected`。
3. **`409 step_in_progress`** 返回 `x-should-retry: true` + 短 `Retry-After`（建议 1s；可配，<=5s），只允许退避重试同一幂等键；绝不新派发。
4. **其他状态**：
   - 402 预算不足：`x-should-retry: false`；SDK 默认不重试 402；错误体给 `needed/remaining` 建议由编排器提高上限或停止。
   - 400/422 参数/能力不支持：显式失败；`x-should-retry: false`（默认不重试）。
   - 401/403 认证/策略：`false`。
   - 429 上游限流（Step=`retryable_failed`）：`Retry-After`（若有）；SDK 可重试同 key，幂等安全。
   - 503 无可用候选（尚未创建 Step）或瞬态暂不可用：可重试（默认不设 false）。
   - 504/提交前超时且 Step 已终态：SDK 可能重试；同 key 重试会得到 `409 step_terminal_no_retry` + `false`，不会重复派发。若需避免首次自动重试可显式设 `false`。
   - 提交后中断：HTTP 200 已发出；流内 `error` 对象且不发 `[DONE]`，无 HTTP 状态可改。
5. **幂等快速路径优先**：同一 key 的重试若命中 `succeeded` 且有 capture → 回放 200（不是 409）；命中 `in_progress` → 409 + true；命中 `retryable_failed` → 原子认领重试（可能成功 200）；其余终态 → 409 + false。
6. **错误体结构稳定**：`{"error":{"message","type","code","...":...}}`，`code` 机器可读；不泄漏上游原始错误体/密钥。
7. **测试 C10b 必须包含负向对照**：主测 **OpenAI Java SDK 5.x**（JUnit + MockWebServer），把裸 409 应被 SDK 重试作为负向对照（证明 mock/依赖真实触发了默认行为）；带 `x-should-retry:false` 的终态 409 只请求 1 次；`step_in_progress` 的 true+Retry-After 会重试；可选加入 Python/TS SDK 作为跨语言对照；锁定 SDK 版本并记录。

## Consequences

- 这是 SDK 专属兼容层，不是 HTTP 标准；其他客户端（如直接 httpx/requests）不会自动识别，需按 `code` 处理。
- 如果未来 SDK 改变重试策略，C10b 会失败并提醒更新；不允许删除负向对照。
- 仍需在 README 说明终态校验（无 `[DONE]` 的 EOF）与错误分类，SDK 重试头不能替代终态校验。

## Verification

- C10b（OpenAI Java SDK 为主，Python/TypeScript SDK 可选交叉；锁版本）；C3/C7 的错误码与响应头；C11b 的 `409 run_loop_detected` 不重试。
