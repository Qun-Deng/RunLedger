# ADR-0008: Runaway Loop Guard 与跨步阻断时序

- Status: Accepted (Core v1 minimal)
- Date: 2026-12-19
- Related: ADR-0001, ADR-0004, `docs/02-first-principles-and-design.md` §6.10

## Context

`max_steps`/预算/截止时间是静态硬上限，但 Agent 可能在早期反复调用同一工具，烧完剩余预算。网关在流式旁路已经组装 `tool_calls`，可在不引入 MCP/Redis/向量库的前提下做**精确重复**检测。另一方面，工具执行在网关之外：网关看不到工具结果/错误，不能宣称能识别所有语义循环。若在 Step 已经流式输出后再拒绝，会与“已交付内容”冲突；`block` 必须是**跨步阻断**。

## Decision

1. **范围**：Core v1 只做**精确重复工具调用指纹**信号：同一 Run 内最近 `window`（默认 8）条已完成 tool_call 指纹中，最新一条所属指纹出现次数 ≥ `threshold`（默认 3）。不做语义相似、工具错误风暴、无进展检测、上下文斜率（v1.1+，需要工具结果/外部平面）。
2. **参数**：Run 创建时快照 `loop_guard = {mode: off|warn|block, window, threshold}`（默认 warn/8/3）到 `runs.loop_guard_*`，Run 内不可变。`block` 必须显式开启。
3. **指纹提取**：
   - 仅对**成功完成**的 Step，用已组装完整的 assistant `tool_calls`（每个 call：`name` + 完整 `arguments` 字符串）；流中断/失败/半截 tool_calls 不记录。
   - `arguments` canonical JSON（对象 key 排序、去空白、保留数组顺序与数值语义）；非法 JSON 以原始字符串并标 `parse_error`（不阻止记录）。
   - `fingerprint = HMAC-SHA256(server_hmac_key, "tool_call\0" + name + "\0" + canonical_args)`；**不存原始参数**。写入 `run_tool_fingerprints(run_id, step_id, call_index, fingerprint)`。
4. **检测点 = Step t 的结算事务**（不是 Step t+1 再扫描）：
   - 结算事务已持有 Run 行锁；在写入成功终态前插入本次 tool_call 指纹并查询最近窗口。
   - 若达到阈值：写 `run_events(type='loop_suspected')`；置 `runs.loop_suspected_at = COALESCE(loop_suspected_at, now())`。
   - 若 `mode=block`：同一事务再置 `runs.loop_blocked_at = COALESCE(loop_blocked_at, now())` 并写 `loop_blocked` 事件。
   - **Step t 已经完成**：照常结算/记录指纹/返回结果，不被拒绝。
5. **跨步阻断（Step t+1）**：
   - 新 Step 准入事务的 `UPDATE runs ... WHERE state='active' AND deadline_at>now() AND steps_admitted<max_steps AND loop_blocked_at IS NULL` 0 行 → 回滚（Step 插入/名额/预算均不发生）→ `409 run_loop_detected` + `x-should-retry:false`。不得扣预算/派发上游。
   - `retryable_failed` 重试认领事务锁 Run 后检查 `loop_blocked_at`：非空 → 回滚 → `409 run_loop_detected` + false；Step 保持 `retryable_failed`，不认领。
   - 已成功 Step 的同 key **capture 回放**在幂等快速路径处理，不受 `loop_blocked_at` 影响；被阻断的是新 Step/新生成。
   - Run 仍为 `active`，可 `complete`/`cancel`；`loop_blocked_at` 在 Run 内只置不清（清零/重开需新 Run）。
6. **warn 模式**：不置 `loop_blocked_at`；Step t+1 正常准入，响应头 `X-RunLedger-Loop-Signal: repeated_tool_call; count=<n>; window=<w>`（基于 `loop_suspected_at` 与最近窗口计算），Run 摘要 `loop_suspected=true`。
7. **block 错误体**：仅包含 `count/window/tool_name`（可选）与收敛提示；不返回参数；不记录原始参数进事件。
8. **并发边界**：检测在 Run 行锁内原子完成；并发 fan-out 中已准入的在途 Step 允许完成；之后的新 Step/重试被阻断。信号是尽力而为，不能阻止已经发给客户端的重复工具调用。
9. **不替代硬上限**：预算/步数/截止时间始终是最终边界。

## Consequences

- 可能误报合法轮询（因此默认 warn，block 显式 opt-in；窗口和阈值可配）。
- Core v1 不能识别参数变化的语义循环或工具错误风暴；不要宣传为通用死循环检测。
- `run_tool_fingerprints` 可在 Run 结束/TTL 后清理；保留期策略在 P1 /config 定（建议默认与 Run 同期或 24h）。

## Verification

- C11b：3 个成功 Step 产出相同指纹（JSON key 重排）→ Step 3 结算置位 `loop_suspected_at`（warn）或 `loop_blocked_at`（block）；Step 4 warn 放行+头/事件，block 409+false、无新 Step/Attempt/预留/上游、SDK 只 1 次；同 key capture 回放不受 block 影响；反例与并发说明逐项验证。
