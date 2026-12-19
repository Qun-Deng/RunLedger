# Migrations

- `0001_init.sql` is the **M0 canonical Core v1 schema** (PostgreSQL 16+; 17 tables).
- It contains no `BEGIN`/`COMMIT`; run it atomically:

  ```bash
  psql -v ON_ERROR_STOP=1 -1 -f migrations/0001_init.sql
  ```

- **M1 (Java/Flyway):** copy/rename this file to `src/main/resources/db/migration/V1__init.sql` and let Flyway own transactional execution. Do not edit the applied migration later; schema changes after M0 must be new numbered migrations.
- **Verified on PostgreSQL 16.16 (2026-12-19)**: applied atomically to Docker container `runledger-pg16` (`localhost:55432`), 17 tables. Ten negative smoke checks passed (budget-account epoch guard, ledger append-only, price-book immutability, active-attempt lease/uniqueness, capture size cap, run-scoped key cannot create runs, loop flags, step state/completed_at pair). Fixtures were removed; the dev database is currently a clean migrated schema. See `docs/05-environment.md`.
- M1 has adopted this as Flyway `src/main/resources/db/migration/V1__init.sql`; Testcontainers integration tests (`FlywaySchemaIntegrationTest` + `ProtocolHarnessIntegrationTest`) now run it against a real PostgreSQL 16 container (38 tests total as of 2026-12-19). Future schema changes must be new versioned migrations; do not edit applied migrations.
- Business invariants not expressible as simple CHECK constraints (lock order, admission cap, ledger effects) are defined in `docs/adr/` — see ADR-0001/0002/0004/0005/0008.
