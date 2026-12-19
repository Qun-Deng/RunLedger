package com.runledger.ledger;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Verifies core accounting invariants I2/I5 (ADR-0001):
 * <ol>
 *   <li>Per-account rebuild: {@code budget_accounts.(reserved, unknown_held, spent)} must equal
 *       the exact sum of that account's append-only {@code ledger_entries}.</li>
 *   <li>Cross-account per-attempt parity: for any Attempt across its Run's bound tracked accounts,
 *       every {@code entry_type} amount must match identically (never summed across tiers).</li>
 * </ol>
 */
@Service
public class LedgerReconciler {

    private final JdbcClient jdbc;

    public LedgerReconciler(@Qualifier("jdbcClient") JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public record AccountRebuildResult(
            UUID accountId,
            String scopeType,
            long actualReserved,
            long rebuiltReserved,
            long actualUnknownHeld,
            long rebuiltUnknownHeld,
            long actualSpent,
            long rebuiltSpent) {

        public boolean matches() {
            return actualReserved == rebuiltReserved
                    && actualUnknownHeld == rebuiltUnknownHeld
                    && actualSpent == rebuiltSpent;
        }
    }

    public AccountRebuildResult verifyAccount(UUID accountId) {
        AccountRebuildResult result = jdbc.sql("""
                SELECT a.id, a.scope_type,
                       a.reserved_micros, a.unknown_held_micros, a.spent_micros,
                       COALESCE(SUM(CASE WHEN l.entry_type = 'reserve' THEN l.amount_micros ELSE 0 END), 0)
                         - COALESCE(SUM(CASE WHEN l.entry_type = 'release' THEN l.amount_micros ELSE 0 END), 0)
                         - COALESCE(SUM(CASE WHEN l.entry_type = 'unknown_hold' THEN l.amount_micros ELSE 0 END), 0)
                         AS rebuilt_reserved,
                       COALESCE(SUM(CASE WHEN l.entry_type = 'unknown_hold' THEN l.amount_micros ELSE 0 END), 0)
                         - COALESCE(SUM(CASE WHEN l.entry_type = 'unknown_charge' THEN l.amount_micros ELSE 0 END), 0)
                         AS rebuilt_unknown,
                       COALESCE(SUM(CASE WHEN l.entry_type IN ('charge', 'unknown_charge', 'adjust')
                                         THEN l.amount_micros ELSE 0 END), 0)
                         AS rebuilt_spent
                FROM budget_accounts a
                LEFT JOIN ledger_entries l ON l.account_id = a.id
                WHERE a.id = :accountId
                GROUP BY a.id
                """)
                .param("accountId", accountId)
                .query((rs, rowNum) -> new AccountRebuildResult(
                        rs.getObject("id", UUID.class),
                        rs.getString("scope_type"),
                        rs.getLong("reserved_micros"),
                        rs.getLong("rebuilt_reserved"),
                        rs.getLong("unknown_held_micros"),
                        rs.getLong("rebuilt_unknown"),
                        rs.getLong("spent_micros"),
                        rs.getLong("rebuilt_spent")))
                .single();
        return result;
    }

    public List<AccountRebuildResult> verifyAllAccounts() {
        List<UUID> accountIds = jdbc.sql("SELECT id FROM budget_accounts ORDER BY created_at")
                .query(UUID.class)
                .list();
        List<AccountRebuildResult> results = new ArrayList<>(accountIds.size());
        for (UUID id : accountIds) {
            results.add(verifyAccount(id));
        }
        return results;
    }

    /**
     * Verifies all budget accounts owned by a specific tenant (tenant epochs, its projects' epochs,
     * and its runs' accounts) for tenant-isolated Admin reconciliation (M4).
     */
    public List<AccountRebuildResult> verifyAccountsForTenant(UUID tenantId) {
        List<UUID> accountIds = jdbc.sql("""
                SELECT id FROM budget_accounts
                WHERE (scope_type = 'tenant' AND scope_id = :tenantId)
                   OR (scope_type = 'project' AND scope_id IN (SELECT id FROM projects WHERE tenant_id = :tenantId))
                   OR (scope_type = 'run' AND scope_id IN (SELECT id FROM runs WHERE tenant_id = :tenantId))
                ORDER BY created_at
                """)
                .param("tenantId", tenantId)
                .query(UUID.class)
                .list();
        List<AccountRebuildResult> results = new ArrayList<>(accountIds.size());
        for (UUID id : accountIds) {
            results.add(verifyAccount(id));
        }
        return results;
    }

    /**
     * Checks that for a given Run, every Attempt has identical amounts per {@code entry_type}
     * across all bound tracked accounts (tenant/project/run).
     */
    public List<String> verifyAttemptParityForRun(UUID runId) {
        List<UUID> boundAccounts = jdbc.sql("""
                SELECT tenant_account_id, project_account_id, run_account_id
                FROM runs WHERE id = :runId
                """)
                .param("runId", runId)
                .query((rs, rowNum) -> {
                    List<UUID> ids = new ArrayList<>();
                    UUID t = rs.getObject("tenant_account_id", UUID.class);
                    UUID p = rs.getObject("project_account_id", UUID.class);
                    UUID r = rs.getObject("run_account_id", UUID.class);
                    if (t != null) ids.add(t);
                    if (p != null) ids.add(p);
                    if (r != null) ids.add(r);
                    return ids;
                })
                .single();

        int expectedAccountCount = boundAccounts.size();
        return jdbc.sql("""
                SELECT attempt_id, entry_type,
                       COUNT(*) AS cnt,
                       COUNT(DISTINCT amount_micros) AS distinct_amounts
                FROM ledger_entries
                WHERE run_id = :runId AND attempt_id IS NOT NULL
                GROUP BY attempt_id, entry_type
                HAVING COUNT(*) <> :expectedCount OR COUNT(DISTINCT amount_micros) <> 1
                """)
                .param("runId", runId)
                .param("expectedCount", expectedAccountCount)
                .query((rs, rowNum) -> "Parity mismatch for attempt=" + rs.getObject("attempt_id")
                        + " type=" + rs.getString("entry_type")
                        + " cnt=" + rs.getInt("cnt")
                        + " distinctAmounts=" + rs.getInt("distinct_amounts"))
                .list();
    }
}
