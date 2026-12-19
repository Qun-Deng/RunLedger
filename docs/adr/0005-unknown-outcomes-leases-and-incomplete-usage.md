# ADR-0005: 未知结果、租约与不完整 usage 的保守入账

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0001, ADR-0002, `docs/02-first-principles-and-design.md` §6.2.3–§6.2.5

## Context

网关可能在“已派发上游但尚未结算”的任意位置崩溃；流式请求在首段语义输出后中断时通常没有终态 usage；上游用量字段在中断时可能严重低估（推理 token、半截 tool_calls 参数）。账本必须不丢账、不重复入账，并且不把未知当 0。

## Decision

1. **活跃 Attempt 有租约**：`lease_owner`、`lease_expires_at`；数据面每 `lease_ttl/3`（如 5s）续租，覆盖无事件的长思考期。Sweeper 只处理 `lease_expires_at < now() - grace` 的活跃 Attempt。
2. **Attempt 状态**（小写枚举）：
   - 活跃：`reserved`、`dispatching`、`prelude`、`streaming`；每个 Step 至多一个活跃 Attempt。
   - 终态：`succeeded`、`interrupted`、`aborted`、`failed_pre_commit`、`unknown_charged`（必须设置 `finished_at`）。
   - 待决：`unknown_hold`（非活跃；必须有 `resolve_after`）。
   - `reserved` 崩溃/本地失败 → `failed_pre_commit` + 逐账户 release；`dispatching/prelude/streaming` 歧义失败/崩溃 → `unknown_hold`。
3. **确定不生成/不计费**（连接拒绝/未写出、429、非瞬态 4xx）：逐账户 `release`，Attempt=`failed_pre_commit`；若 Step 之前无歧义尝试且属于瞬态 429/连接拒绝 → Step=`retryable_failed`，否则 `failed`。
4. **提交前歧义失败与单事务 Failover**：转 `unknown_hold`（逐账户 `reserved−r, unknown_held+r`）；`resolve_after = COALESCE(deadline_at, now()+max_attempt_timeout)+grace`。策略允许且余额足够时在**同一事务 + Savepoint** 中原子完成旧 Attempt 结算与下一候选预留（新候选被拒时仅回滚 Savepoint 并终结 Step，不留孤儿 `in_progress` Step）。租约过期的活跃 Attempt 由 Sweeper 通过 `FOR UPDATE SKIP LOCKED` 在持锁事务内重验状态与 `lease_expires_at < cutoff` 做 CAS 回收（`reserved` 仅在仍为 `reserved` 且未续租时释放），并辅以孤儿 `in_progress` Step 对账。
5. **`resolve_unknown`**：锁 Run→Step→Attempt（Sweeper 入口使用 `FOR UPDATE SKIP LOCKED` 且重验 `resolve_after <= now()`）；`UPDATE attempts ... WHERE id=? AND state='unknown_hold'` 转 `unknown_charged`（0 行即 no-op）；逐账户 `unknown_held−r, spent+r`，写 `unknown_charge:<attempt_id>` 条目；若 Step 无活跃 Attempt 且仍 in_progress → `failed`。普通结算与 `resolve_unknown` 互斥；迟到 usage 不重开 Attempt，真实对账调整（P1）只能写 `adjust`。
6. **不完整 usage = 按预留上限保守暂估**：仅当拿到 profile 定义的**终态 usage 合同**才按实际值结算；否则（提交后中断/取消、缺终态 usage）`actual = reserved`、`estimated=true`、`settlement_reason='incomplete_usage'`，逐账户 `release`+`charge`（净不释放）。绝不使用 `message_start`、中途 `message_delta`、已转发文本或本地 tokenizer 估算来释放余额。
   - 终态合同：OpenAI Chat profile = 末尾 usage chunk 且按 `terminal_mode` 正常结束；Anthropic（P1）= 带 `stop_reason` 的 `message_delta` 且 output usage 完整、流未中断。
7. **逐账户账本**：`ledger_entries` 每账户每次转换一条（reserve/release/charge/unknown_hold/unknown_charge/adjust），`UNIQUE(account_id, idempotency_key)`；append-only 触发器。逐账户重建余额；父/子账户是同一笔钱的不同范围，不可相加；额外校验同一 Attempt 在绑定账户上的金额一致。
8. **overshoot**：`actual > reserved` 时允许结算，`overshoot_micros = actual - reserved`，`spent` 增加实际值；后续 admission 因余额不足失败。**不得用 CHECK 禁止超出限额**。
9. **完成 Run**：必须无活跃 Attempt、无未决 `unknown_hold` 且无 `in_progress` Step；cancel/expire 后仍可由 `resolve_unknown` 完成挂账。

## Consequences

- 一次 3 美分左右的断流可能暂估为更大的预留上限（默认 capture + 断连 continue + 输出 clamp 可降低触发率/额度）；P1 供应商对账后再 adjust。
- unknown 挂账最多占用预留直到 `resolve_after`；预算利用率下降，但不会让新调用穿透上限。
- `attempts.resolve_after`/`lease_expires_at` 需有索引支撑 Sweeper。

## Verification

- C2 崩溃/租约/`unknown_hold → resolve_unknown`/重复与迟到 no-op/逐账户重建；C5 提交后失败与不完整 usage；C8 fixtures 与账本。
