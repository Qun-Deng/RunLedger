# ADR-0003: 流式语义提交点与终态合同

- Status: Accepted
- Date: 2026-12-19
- Related: `docs/02-first-principles-and-design.md` §6.4, §6.6

## Context

SSE 流在传输层没有“事务回滚”。一旦客户端看到语义内容，换模型重试会产生拼接与重复计费；若网关在中途静默截断，Agent 会把不完整输出当成功。另一方面，HTTP 200 已发出后无法再改状态码；网关自身崩溃时甚至无法发流内错误对象。

## Decision

1. **延迟响应头 + prelude 缓冲**：上游 2xx 后不立刻向客户端写 200/字节。仅缓冲语义前事件（OpenAI Chat profile：role-only/空 choices；Anthropic（P1）：`message_start`、空文本/thinking 块 start），上限 256 KiB / 64 事件。
2. **prelude 超限不是提交点**：按提交前协议错误处理（回滚/释放或挂账、可选回退下一候选、返回 502/503），绝不无内容提前写 200。
3. **提交点 = 首个会改变客户端可见语义的输出**：
   - OpenAI Chat profile：首个非空 `delta.content`、`delta.reasoning_content`、`delta.refusal`、非空 `delta.tool_calls`；若流以空内容成功结束，在终态提交。
   - Anthropic（P1）：首个非空文本/thinking delta，或 tool_use 的 `content_block_start`/`input_json_delta`。
4. **提交前失败**：可安全丢弃缓冲并重试/回退下一候选；客户端从未看到 200/语义内容。
   - 连接拒绝/DNS（未写出）、429、明确未生成 4xx → 释放；429/连接拒绝可按策略换候选；非瞬态 4xx 不通用回退。
   - 已发出的超时/重置/5xx → `unknown_hold`；预算允许时才能回退；结果未知不释放。
5. **提交后失败**：不 failover、不换模型；正常尝试发 OpenAI 风格流内错误对象并关闭连接，**不发 `[DONE]`**。若网关自身崩溃，则连接以无终态 EOF 结束。
6. **客户端成功终态合同**：网关只在其自身结算成功后发送 `[DONE]`（非流式：200 完整 JSON）。客户端必须把“未见 `[DONE]` 的 EOF”视为不完整；官方 SDK 行为由 C10 固化，并提供客户端校验器示例。不能宣称所有 OpenAI 兼容客户端自动识别。
7. **上游终态按 route profile 判定**：`terminal_mode = require_done` 要求 `[DONE]`；`finish_reason_sufficient` 允许“有效 finish_reason + 终态 usage chunk 且 `CanonicalUsage.isComplete()`（input/output/total 齐全）+ 正常 EOF”。不因某个兼容服务不发 `[DONE]` 就一律判中断，也不在 `require_done` 下把缺 `[DONE]` 当成功。
8. **usage 不完整时保守**：提交后中断/取消且未得到 profile 定义的终态 usage 合同时，按预留上限 `incomplete_usage` 暂估；`message_start`、中途累计值、已转发文本均不构成终态合同（细节见 ADR-0005）。

## Consequences

- 延迟响应头意味着提交前 failover 对客户端不可见，TTFT 只承担“首个语义输出”的等待；角色元数据延迟不损害语义。
- 错误终态依赖终态校验；README 必须明确兼容性边界与示例。
- 不使用“把已生成文本发给 fallback 模型续写”的方案。

## Verification

- C4 提交前回退透明；C5 提交后失败与不完整 usage；C9 SSE fuzz；C10/C10b 真实 SDK 与终态合同；C13（P1）Anthropic。
