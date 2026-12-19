# ADR-0001: Postgres 单一账本与加锁规则

- Status: Accepted
- Date: 2026-12-19
- Related: `docs/02-first-principles-and-design.md` §5–§7, `migrations/0001_init.sql`

## Context

预算预留、结算、重试、取消和崩溃恢复必须共享同一个一致性边界。使用 Redis 预扣 + Postgres/ClickHouse 落账会引入双写、TTL 与真实上游运行竞态、未知结果与对账缺口。Core v1 的目标不是极限吞吐，而是**可证明的硬预算不变量**。

## Decision

1. **PostgreSQL 是唯一账务事实源**。Core v1 不引入 Redis/Kafka/ClickHouse。预算、Step/Attempt 状态、幂等、账本、capture、Loop Guard 指纹和审计事件全部在 Postgres。
2. **每个参与的有上限账户各自记账**。`ledger_entries` append-only，`UNIQUE(account_id, idempotency_key)`；每次状态转换每个参与账户一条。账户余额（`reserved_micros/spent_micros/unknown_held_micros`）与 ledger 同事务更新。
3. **准入只对 Run 绑定的有上限账户做同步预留**：顺序固定为 `tenant → project → run`；无上限/未绑定的 Project、Tenant 完全跳过热路径锁与 ledger（见 ADR-0002）。
4. **加锁规则**：
   - 会新增 Attempt 的事务必须**先持有 Run 行锁（`SELECT ... FROM runs FOR UPDATE`）**，再执行新 Step 唯一插入、准入校验与账户预留（**M2 实测修订**：原先设想“先 `INSERT INTO steps` 再锁 `runs`”，但在 PostgreSQL 16 并发 fan-out 实测中，`steps.run_id REFERENCES runs(id)` 外键会在 `INSERT` 时对父 `runs` 行加 `FOR KEY SHARE`，随后升级 `FOR UPDATE` 必然触发锁升级死锁；改为先锁 `runs FOR UPDATE` 后再 `INSERT INTO steps` 彻底消除死锁，且 `INSERT INTO steps` 仍排在步数/预算/Loop 校验之前，重复幂等键冲突依然优先回滚并走幂等快速路径，不返回误导性 402/max_steps）。`retryable_failed` 重试认领同样先锁 Run，再做 Step CAS。
   - 结算与 `resolve_unknown` 也先锁 Run 行以保持顺序，但即使 Run 已 cancelled/expired 仍必须完成；它们不要求 active。
   - 统一既有行顺序：`runs → steps → attempts → budget_accounts（tenant → project → run）`；新行插入（Step/Attempt/ledger）不改变既有行锁序。
   - 结算先用 `SELECT ... FOR UPDATE` 锁 Run/Step/Attempt，再按固定顺序更新账户；重试认领锁 Run 后再 CAS Step，随后锁账户、插入新 Attempt。
5. **reserve-if-fits 用条件 UPDATE** 检查 `limit_micros IS NOT NULL AND spent+reserved+unknown_held+r <= limit_micros`。数据库**不把上限写成 CHECK**：`actual > reserved` 的 overshoot、`incomplete_usage` 保守暂估必须可入账；超出后继续 admission 自然失败，直到余额恢复。
6. **每个 Step 至多一个活跃 Attempt**：`attempts_one_active_per_step` 部分唯一索引覆盖 `reserved/dispatching/prelude/streaming`；`unknown_hold` 不算活跃，允许失败回退时同 Step 同时有旧挂账与新活跃 Attempt。
7. **幂等优先**：幂等快速路径先于任何名额/预算检查；新 Step 准入事务先锁 `runs FOR UPDATE`（避免外键 `FOR KEY SHARE → FOR UPDATE` 锁升级死锁），紧接着在步数/预算/Loop 检查之前唯一插入 Step，冲突回滚后读赢家；重试认领用 `UPDATE steps ... WHERE state='retryable_failed'` 做 CAS，且认领/预留/新 Attempt 在同一事务。
8. **死锁处理**：对 Postgres `40P01`/`40001` 做有限次整事务幂等重试；业务唯一键保证重放不双账。

### Ledger entry 语义（逐账户重建的唯一口径）

`ledger_entries.amount_micros` 对非 adjust 条目必须 `>=0`；余额效果由 `entry_type` 决定，**不需要也不允许额外 direction 字段**：

| entry_type | 何时写 | 对账户余额的效果（同一事务同步更新 `budget_accounts`） |
|---|---|---|
| `reserve` | admission 预留 `r` | `reserved += r` |
| `release` | 失败未派发/结算释放/结束 | `reserved -= r` |
| `charge` | 正常结算 `actual`（与 `release` 配对写） | `spent += actual`（reserved 的扣减由配对 `release` 体现） |
| `unknown_hold` | 歧义失败/崩溃恢复：reserved 转挂账 `r` | `reserved -= r` 且 `unknown_held += r`（**单条** `unknown_hold` 同时表达两侧，不再另写 release） |
| `unknown_charge` | `resolve_unknown` 按预留上限入账 | `unknown_held -= r` 且 `spent += r` |
| `adjust` | P1 对账；v1 不产生 | 带符号金额，只作用于 `spent`（`spent += amount`，metadata 记录 reason/source） |

- 例：成功结算写 `release:<attempt_id>`（r）与 `charge:<attempt_id>`（actual）；净效果 `reserved -= r, spent += actual`，`actual > r` 的 overshoot 由 `charge` 与 `release` 的差额体现。
- `incomplete_usage` 结算写 `release r` + `charge r`，净效果 `reserved -= r, spent += r`；不释放余额。
- 逐账户重建：`reserved = Σreserve − Σrelease − Σunknown_hold`；`unknown_held = Σunknown_hold − Σunknown_charge`；`spent = Σcharge + Σunknown_charge + Σadjust`。校验必须只在同一 `account_id` 的条目内求和，不得跨账户/跨层级相加。
- 幂等键约定：`reserve:<attempt_id>`、`release:<attempt_id>`、`charge:<attempt_id>`、`unknown_hold:<attempt_id>`、`unknown_charge:<attempt_id>`；`UNIQUE(account_id, idempotency_key)` 是唯一闸门。`resolve_unknown` 的 `attempts.state` CAS 与 `unknown_charge` 条目共同防止重复入账。

## Consequences

- 单 Run 的 admission/settlement 在 Run 行上串行（语义要求）；带限额的大租户账户行会成为跨 Run 热点，基准必须单测（§7.3）。
- 无上限层级跳过同步账本；按租户汇总需从 Run 级账本或按 `attempt_id` 去重，不能把三层余额相加。
- ledger 只允许 `adjust` 条目修正（P1 对账）；触发器禁止 UPDATE/DELETE。

## Rejected alternatives

- Redis Lua 作为配额主账本：崩溃/TTL/双写风险；留作未来热点优化，不替代 Postgres。
- 三层账户汇总相加：同一笔钱会在 Run/Project/Tenant 重复计算；正确做法是逐账户重建 + 同 Attempt 金额一致性校验。
- 用 CHECK 强制上限：会阻止记录真实 overshoot，破坏账本完整性。

## Verification

- C1 并发预算悬崖；C1b clamp；C2 崩溃/租约/unknown；C3 幂等与回滚；C8 逐账户重建。
