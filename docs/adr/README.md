# RunLedger Architecture Decision Records (M0)

> Status: **Accepted for M0** · Date: 2026-12-19 · Scope: Core v1 (OpenAI Chat profile; Anthropic/MCP are v1.1+).  
> These ADRs are the implementation contract for `migrations/0001_init.sql` and the M1–M4 tests. When an ADR and a narrative doc disagree, fix both before coding; do not silently deviate.

| ADR | Decision | Primary tests |
|---|---|---|
| [0001](0001-postgres-ledger-and-lock-order.md) | Postgres is the single accounting source of truth; per-account append-only ledger; fixed lock rules | C1/C2/C8 |
| [0002](0002-budget-account-epochs-and-run-bindings.md) | Budget account epochs; Run binds account IDs at creation; tracked mode immutable | C1/C1b/C12 |
| [0003](0003-streaming-commit-and-terminal-contract.md) | Semantic commit point; post-commit no failover; upstream `terminal_mode`; explicit no-terminal EOF caveat | C4/C5/C10 |
| [0004](0004-idempotency-capture-and-disconnect.md) | Required idempotency key; capture default on but bounded/separate pool; disconnect continue with orphan limit | C3/C6/C6b |
| [0005](0005-unknown-outcomes-leases-and-incomplete-usage.md) | Lease-based attempt ownership; `unknown_hold` → `resolve_unknown`; incomplete usage = reserved provisional charge | C2/C5/C8 |
| [0006](0006-run-pin-and-cache-affinity.md) | Pin at admission via Run row lock + COALESCE; explicit fallback; cache domain and tool-order semantics | C11 |
| [0007](0007-sdk-retry-contract-and-errors.md) | OpenAI SDK 409 retry behavior; `x-should-retry` contract; error taxonomy | C10b |
| [0008](0008-runaway-loop-guard.md) | Exact-repeat tool_call fingerprints; detect in settlement txn; cross-step block flag; warn default / block opt-in | C11b |
| [0009](0009-trust-model-and-run-scoped-keys.md) | Orchestrator vs run-scoped keys; Run cap is delegated, Project/Tenant is anti-bypass | C12 |
| [0010](0010-output-limits-and-reservation-inflation.md) | Conservative reservation ADR; default output limits 2048/8192; opt-in clamp; no silent relaxation | C1/C1b |
| [0011](0011-java-runtime-and-web-stack.md) | **Java 25 LTS + Spring Boot 4.2.x + virtual threads + raw servlet Late Commit + JdbcClient/Flyway + OkHttp**（替代原 Go 方案） | C4/C6/C7/C10b + 基准 |

## Conventions

- **Runtime (ADR-0011)**: Java 25 LTS + Spring Boot 4.2.x (Spring MVC + virtual threads), raw `HttpServletResponse` streaming, OkHttp upstream, pgjdbc + HikariCP + JdbcClient + Flyway; no WebFlux/R2DBC/JPA.
- **Money** is integer micros; **token prices** are micros per 1M tokens. `cost_micros = ceil(tokens * price_per_mtok / 1_000_000)` per line.
- **Account order** for lock acquisition is always `tenant → project → run` (only accounts actually bound/enabled).
- **Run row lock first** for admission, retry claim, settlement, resolve, cancel, complete; see ADR-0001 for the one new-row exception.
- **States** are TEXT + CHECK; the database schema is in [`migrations/0001_init.sql`](../../migrations/0001_init.sql).
- **Not in Core v1**: MCP federation, Anthropic adapter, Redis/ClickHouse, shadow/replay, admin UI.

## Still open product-level choices (not blockers for M0)

1. Capture default ON vs OFF (this draft keeps ON with TTL/size/memory bounds and opt-out; see ADR-0004).
2. Calibration of `detached_stream_limit`, capture memory budget, `default_max_output_tokens` (test-driven tuning).
3. Loop Guard `block` false-positive evaluation on real agent traces (default remains `warn`).
4. Whether `runs.loop_blocked_at` should also block `complete` (draft: **no** — it only blocks new attempts; complete/cancel still allowed).
