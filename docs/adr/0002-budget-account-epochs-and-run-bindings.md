# ADR-0002: 预算账户 epoch 与 Run 绑定

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0001, ADR-0010, `migrations/0001_init.sql` (`budget_accounts`, `runs`)

## Context

无上限（`limit_micros IS NULL`）的 Project/Tenant 跳过同步预留与 ledger，否则每个请求都要锁同一行。但如果管理员之后把同一个账户从 `NULL` 改成有限额：

- 历史没有 ledger 条目，无法满足“逐账户账本重建”；
- 旧 Run 与新 Run 对同一账户的语义不一致；
- 并发修改限额可能发生在新 Step 准入中途。

需要一条无需双写、可解释且可测试的规则。

## Decision

1. **Run 创建时解析并绑定账户 epoch**：`runs.run_account_id`（必有）、`runs.project_account_id`（可空）、`runs.tenant_account_id`（可空）。绑定后不随管理员改限额而改变；准入/结算只使用绑定的账户。
2. **tracked 模式在账户创建时确定，且原地不可变**：
   - `limit_micros IS NOT NULL` 的账户参与热路径；
   - `limit_micros IS NULL` 的账户不参与热路径、不写 ledger；
   - 禁止把同一账户从 `NULL` 改为非 `NULL`（或反向）。要启用/停用限额：关闭当前 open 账户（`closed_at`），创建新 epoch；新 Run 绑定新 epoch，旧 Run 继续使用旧绑定。
3. **每个 `(scope_type, scope_id, currency)` 至多一个 open 账户**：`budget_accounts_one_open_per_scope` 部分唯一索引 `WHERE closed_at IS NULL`。
4. **tracked 限额数值**可以在 open 状态原地增减（非 NULL→非 NULL，必须仍 ≥0）；这不破坏历史 ledger；已有 Run 会立即受新限额约束。要改变“是否 tracked”或改变 epoch，则关闭并新建。
5. **关闭账户的语义**：关闭后不再被新 Run 绑定，但已绑定它的 Run 仍可继续结算/`resolve_unknown`，使旧 epoch 的余额最终稳定。关闭账户的 `scope/currency/limit` 不可再改；余额字段仍可由绑定的 Run 更新。
6. **untracked 层级的 Run 绑定为 NULL**：新建 Run 时查找当前 open 且 tracked 的 Project/Tenant 账户；没有则绑定 NULL。之后启用限额只影响新 Run；旧 Run 在该层级仍无硬限额（仍有 Run 账户上限）。
7. **Run 账户必须 tracked**，`limit_micros = Run 预算上限`，与 Run 在同一创建事务中生成（应用先生成 run_id，插入账户，再插入 Run）。
8. **API/控制面规则**：管理员“设置限额/取消限额”实现为 open 账户的关闭 + 新 epoch 创建；不得尝试 UPDATE 现有账户的 `limit_micros` 或 `closed_at` 以绕过触发器。DDL 的 `budget_accounts_guard` 触发器拒绝 identity、tracked 模式、关闭账户的 reopen/limit 变更。

## Consequences

- 例：T1 时租户无上限。Run A 创建时绑定 `tenant_account_id = NULL`。T2 管理员启用租户限额（新建 tracked epoch E1）。Run B 绑定 E1；Run A 仍不受租户限制，但有 Run 账户上限。T1 之前的 Run 不会被追溯限制。
- 基准测试需覆盖：无上限层级（无行锁）vs 有上限单租户（热点行）。
- `budget_accounts.closed_at` 不再仅表示“Run 结束”，也用于 epoch 关闭；现有 Run 的绑定关系以 `runs.*_account_id` 为准。

## Rejected alternatives

- 直接把 NULL 改为有限额并补历史：需要重建不可考的 spend/reserve，无法满足 I5。
- 每次 admission 动态查询当前账户：管理员改限额会让在途 Run 行为突变、且缓存/锁复杂；改为 Run 快照绑定。
- 把 untracked 账户也纳入同步账本：制造无意义全局锁与写放大。

## Verification

- C1 对照组：NULL 限额层级不加锁/不写 ledger；三层 tracked 时逐账户重建。
- C12 / 新测试：关闭 epoch 后新 Run 绑定新账户、旧 Run 继续更新旧账户；DDL 触发器拒绝原地 NULL↔non-NULL。
