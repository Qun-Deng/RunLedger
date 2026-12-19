# ADR-0004: Step 幂等、capture 回放与客户端断连

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0001, ADR-0005, `docs/02-first-principles-and-design.md` §4.2, §6.3, §6.4.4

## Context

推理请求没有可依赖的 provider 幂等键。Agent/SDK 超时重试必须不重复生成，并且应能取回已生成结果；同时 capture 不能变成无界存储/内存/OLTP 负担，客户端断连也不能留下无限后台生成。

## Decision

1. **强制 `Idempotency-Key`**：受治理 `/v1/chat/completions` 缺失 → `400 idempotency_key_required`。官方 SDK 自动重试会复用自定义 header，因此默认受幂等保护。键作用域 `(run_id, idempotency_key)`；请求体 + 影响输出 header 的 canonical JSON 做 `HMAC-SHA256` 得 `request_hmac`。
2. **幂等优先**：
   - 先快速读已有 Step（不检查预算/步数）；`request_hmac` 不同 → 409 reuse；`in_progress` → 409 `step_in_progress`；`succeeded` → capture 可用则回放，否则 409；`retryable_failed` → 原子认领重试；其他终态 → 409 terminal。
   - 新 Step 准入事务先锁 `runs FOR UPDATE`（避免 `steps.run_id` 外键导致的 `FOR KEY SHARE → FOR UPDATE` 锁升级死锁），紧接着在步数/预算/Loop 校验前唯一插入 Step 作为幂等声明；唯一冲突 → 回滚后回快速路径，不返回预算/步数错误。
   - 重试认领事务：锁 Run（检查 active/deadline/loop_blocked）→ `UPDATE steps SET state='in_progress', completed_at=NULL WHERE id=? AND state='retryable_failed'` → 预留绑定账户 → 插入新 Attempt；预留失败整体回滚，Step 保持 `retryable_failed`。**V2（M1）**：`in_progress` 与 `retryable_failed` 均要求 `completed_at IS NULL`，仅 succeeded/failed/interrupted/aborted 等终态要求 `completed_at` 非空。
   - 同 key 只有一个活跃/可能生成派发；仅 `retryable_failed`（确认未生成/未计费且无 unknown hold）可重试。
3. **capture 默认开启、可显式关闭**（`capture.response` / `runs.capture_response`，默认 true）：
   - 仅保存**客户端可见的完整成功响应**（非流式 JSON；流式 SSE 含 `[DONE]`），AES-256-GCM 加密，AAD 绑定 `run_id+step_id`，TTL 可配（默认 15 分钟）。
   - 单步默认上限 **1 MiB**、硬上限 **4 MiB**；超限停止缓冲并标记不可回放；每个副本有 **capture 内存预算**（加权信号量，建议 256 MiB），拿不到则跳过 capture（`capture_skipped_total`），不影响转发/结算。
   - capture 使用**独立 DB 连接池/短事务**，**绝不进入结算事务**；推荐顺序：结算提交 → capture best-effort 写入（短超时）→ 发成功终态 `[DONE]`。写入失败/超时只让之后同 key 命中 409，不把成功生成改判失败。
   - 回放：同 run/key/HMAC、Step=succeeded、记录未过期 → 返回原 Content-Type/body，`Idempotency-Replayed: true`；不建 Attempt、不写 ledger、不调上游。
   - 进行中 live attach 不做（P1）。
4. **客户端断连与孤儿流**：
   - 已派发 Step 默认与客户端连接解耦（**Java 实现**：虚拟线程在客户端写失败后停止写响应，但不触发 Attempt 的取消句柄；上游 `Call` 继续读取；ADR-0011），但必须先取得 per-replica **`detached_stream_limit`** 信号量（如 32）。
   - 有名额：继续到终态/截止时间，正常结算；capture 开启则保存供同 key 重放。
   - 无名额：取消上游，Step=`aborted`，按不完整 usage 保守暂估（`incomplete_usage`），记 `detached_stream_rejected_total`。
   - 未派发（尚未写上游）的断连按 `retryable_failed` 处理。显式 Run cancel / deadline / idle expiry 会取消在途，不依赖断连。
5. **回放不受 Loop Guard 阻断**：已完成 Step 的同 key 回放走幂等快速路径，即便 `loop_blocked_at` 非空仍返回原结果；被阻断的是新 Step/新生成。

## Consequences

- 默认 capture 开启是产品级取舍（便于幂等取回结果）；隐私优先时可设默认关闭，但 README 必须说明“已成功但无回放只能 409”，且 C6 要同时覆盖默认与关闭配置。
- 大 capture 不与账本行锁耦合；但 Postgres 仍需承受 capture WAL/TOAST，需要 `capture_max_bytes`/全局预算/超时与基准验证。
- 断连风暴下，超额流会被取消并按预留上限暂估，可能比实际账单保守。

## Verification

- C3 并发幂等、预算顺序、回放；C6 断连 continue + 孤儿流限流 + capture 边界；C6b capture 存储隔离；C10b 终态 409 不被 SDK 重试。
