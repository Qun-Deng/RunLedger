# Migrations

- `0001_init.sql` is the **M0 canonical Core v1 schema** (PostgreSQL 16+; 17 tables). It is frozen as the M0 contract snapshot.
- It contains no `BEGIN`/`COMMIT`; run it atomically:

  ```bash
  psql -v ON_ERROR_STOP=1 -1 -f migrations/0001_init.sql
  ```

- **Runtime migrations (M1+)** live under `src/main/resources/db/migration/` and are owned by Flyway: `V1__init.sql` (M0 DDL) and `V2__steps_completed_at_terminal_only.sql` (Step `in_progress`/`retryable_failed` require `completed_at IS NULL`; terminal states require it non-null). Do not edit an applied migration; add a new version instead.
- **Verified on PostgreSQL 16.16 (2026-12-19)**: V1+V2 apply on PostgreSQL 16 Testcontainers instances; 47 tests pass (Flyway 3, ErrorResponses 3, C10b SDK 4, protocol kernel 11, SSE unit 11, SSE jqwik 1, real-Tomcat harness/C4 14). Future schema changes must be new versioned migrations. See `docs/05-environment.md`.
- Business invariants not expressible as simple CHECK constraints (lock order, admission cap, ledger effects) are defined in `docs/adr/` — see ADR-0001/0002/0004/0005/0008.
