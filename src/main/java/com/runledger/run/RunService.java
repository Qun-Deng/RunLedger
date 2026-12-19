package com.runledger.run;

import com.runledger.api.ApiError;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.controlplane.ControlPlaneService.PolicySnapshot;
import com.runledger.ledger.LedgerException;
import com.runledger.ledger.LedgerReconciler;
import com.runledger.ledger.LedgerReconciler.AccountRebuildResult;
import com.runledger.observability.RunLedgerMetrics;
import com.runledger.protocol.CanonicalJson;
import com.runledger.security.AuthService.AuthenticatedKey;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Run lifecycle service: creation (with epoch binding + optional run-scoped key minting),
 * summary read, complete, and idempotent cancel with PostgreSQL {@code NOTIFY} (ADR-0002, ADR-0009).
 */
@Service
public class RunService {

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ControlPlaneService controlPlane;
    private final LedgerReconciler reconciler;
    private final RunLedgerMetrics metrics;

    public RunService(
            @Qualifier("jdbcClient") JdbcClient jdbc,
            @Qualifier("ledgerTransactionTemplate") TransactionTemplate tx,
            ControlPlaneService controlPlane,
            LedgerReconciler reconciler,
            RunLedgerMetrics metrics) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.controlPlane = controlPlane;
        this.reconciler = reconciler;
        this.metrics = metrics;
    }

    public record CreateRunRequest(
            String agentName,
            String modelAlias,
            long budgetLimitMicros,
            String currency,
            int maxSteps,
            int deadlineSeconds,
            Integer idleTtlSeconds,
            boolean captureResponse,
            String loopGuardModeOverride,
            Integer loopGuardWindowOverride,
            Integer loopGuardThresholdOverride,
            boolean mintRunScopedKey,
            Map<String, Object> metadata) {
    }

    public record CreatedRun(
            UUID runId,
            UUID runAccountId,
            UUID projectAccountId,
            UUID tenantAccountId,
            String state,
            long limitMicros,
            String currency,
            int maxSteps,
            Instant deadlineAt,
            String modelAlias,
            String loopGuardMode,
            MintedApiKey runScopedKey) {
    }

    public CreatedRun createRun(AuthenticatedKey caller, CreateRunRequest req) {
        if (!caller.hasScope("runs:create")) {
            throw new LedgerException(new ApiError(
                    403, "forbidden_scope", "API key lacks required scope 'runs:create'",
                    "auth_error", null, false, null));
        }
        if (caller.runId() != null) {
            throw new LedgerException(new ApiError(
                    403, "run_scoped_key_cannot_create_run",
                    "Run-scoped keys cannot create new Runs",
                    "auth_error", null, false, null));
        }
        if (req.budgetLimitMicros() < 0) {
            throw new LedgerException(ApiError.invalidRequest("invalid_budget", "budget.limit_micros", "Must be >= 0"));
        }
        if (req.maxSteps() <= 0) {
            throw new LedgerException(ApiError.invalidRequest("invalid_limits", "limits.max_steps", "Must be > 0"));
        }
        if (req.deadlineSeconds() <= 0) {
            throw new LedgerException(ApiError.invalidRequest("invalid_limits", "limits.deadline_seconds", "Must be > 0"));
        }
        if (caller.maxRunLimitMicros() != null && req.budgetLimitMicros() > caller.maxRunLimitMicros()) {
            throw new LedgerException(new ApiError(
                    403, "run_limit_exceeds_key_policy",
                    "Requested budget exceeds API key max_run_limit_micros (" + caller.maxRunLimitMicros() + ")",
                    "auth_error", "budget.limit_micros", false, null));
        }
        if (caller.maxRunSteps() != null && req.maxSteps() > caller.maxRunSteps()) {
            throw new LedgerException(new ApiError(
                    403, "run_steps_exceeds_key_policy",
                    "Requested max_steps exceeds API key max_run_steps (" + caller.maxRunSteps() + ")",
                    "auth_error", "limits.max_steps", false, null));
        }
        if (caller.maxRunDeadlineSeconds() != null && req.deadlineSeconds() > caller.maxRunDeadlineSeconds()) {
            throw new LedgerException(new ApiError(
                    403, "run_deadline_exceeds_key_policy",
                    "Requested deadline exceeds API key max_run_deadline_seconds (" + caller.maxRunDeadlineSeconds() + ")",
                    "auth_error", "limits.deadline_seconds", false, null));
        }

        String currency = req.currency() == null || req.currency().isBlank() ? "USD" : req.currency();
        PolicySnapshot policy = controlPlane.findPolicyByAlias(caller.tenantId(), req.modelAlias())
                .orElseThrow(() -> new LedgerException(ApiError.invalidRequest(
                        "unknown_model_alias", "routing.alias",
                        "No routing policy found for alias: " + req.modelAlias())));

        String loopMode = req.loopGuardModeOverride() != null ? req.loopGuardModeOverride() : policy.loopGuardMode();
        int loopWindow = req.loopGuardWindowOverride() != null ? req.loopGuardWindowOverride() : policy.loopGuardWindow();
        int loopThreshold = req.loopGuardThresholdOverride() != null ? req.loopGuardThresholdOverride() : policy.loopGuardThreshold();
        if (!"off".equals(loopMode) && !"warn".equals(loopMode) && !"block".equals(loopMode)) {
            throw new LedgerException(ApiError.invalidRequest(
                    "invalid_request", "loop_guard.mode", "loop_guard.mode must be one of off, warn, block"));
        }
        if (loopWindow < 1 || loopWindow > 100) {
            throw new LedgerException(ApiError.invalidRequest(
                    "invalid_request", "loop_guard.window", "loop_guard.window must be between 1 and 100"));
        }
        if (loopThreshold < 2 || loopThreshold > 20) {
            throw new LedgerException(ApiError.invalidRequest(
                    "invalid_request", "loop_guard.threshold", "loop_guard.threshold must be between 2 and 20"));
        }
        if (loopThreshold > loopWindow) {
            throw new LedgerException(ApiError.invalidRequest(
                    "invalid_request", "loop_guard.threshold",
                    "Effective loop_guard.threshold (" + loopThreshold
                            + ") must be <= loop_guard.window (" + loopWindow + ")"));
        }

        return tx.execute(status -> {
            if (caller.maxActiveRuns() != null) {
                // Lock the API key row to serialize concurrent max_active_runs checks (prevents race).
                jdbc.sql("SELECT id FROM api_keys WHERE id = :keyId FOR UPDATE")
                        .param("keyId", caller.id())
                        .query(UUID.class)
                        .single();
                int activeRuns = jdbc.sql("""
                        SELECT COUNT(*) FROM runs
                        WHERE api_key_id = :keyId AND state = 'active'
                        """)
                        .param("keyId", caller.id())
                        .query(Integer.class)
                        .single();
                if (activeRuns >= caller.maxActiveRuns()) {
                    throw new LedgerException(new ApiError(
                            409, "max_active_runs_exceeded",
                            "API key reached max_active_runs (" + caller.maxActiveRuns() + ")",
                            "runledger_error", null, false, null));
                }
            }

            UUID runId = UUID.randomUUID();
            UUID runAccountId = UUID.randomUUID();
            Instant now = Instant.now();
            Instant deadlineAt = now.plusSeconds(req.deadlineSeconds());
            Instant idleExpiresAt = null;
            if (req.idleTtlSeconds() != null) {
                Instant candidateIdle = now.plusSeconds(req.idleTtlSeconds());
                idleExpiresAt = candidateIdle.isBefore(deadlineAt) ? candidateIdle : deadlineAt;
            }

            // Bind current open tracked tenant/project account epochs (NULL if untracked per ADR-0002).
            UUID tenantAccountId = findOpenTrackedAccount("tenant", caller.tenantId(), currency).orElse(null);
            UUID projectAccountId = caller.projectId() == null
                    ? null
                    : findOpenTrackedAccount("project", caller.projectId(), currency).orElse(null);

            jdbc.sql("""
                    INSERT INTO budget_accounts (id, scope_type, scope_id, currency, limit_micros)
                    VALUES (:id, 'run', :runId, :currency, :limitMicros)
                    """)
                    .param("id", runAccountId)
                    .param("runId", runId)
                    .param("currency", currency)
                    .param("limitMicros", req.budgetLimitMicros())
                    .update();

            String metadataJson = CanonicalJson.write(req.metadata() == null ? Map.of() : req.metadata());
            jdbc.sql("""
                    INSERT INTO runs (
                        id, tenant_id, project_id, api_key_id, state, policy_id, agent_name, model_alias,
                        run_account_id, project_account_id, tenant_account_id,
                        max_steps, capture_response,
                        loop_guard_mode, loop_guard_window, loop_guard_threshold,
                        deadline_at, idle_ttl_seconds, idle_expires_at, metadata
                    ) VALUES (
                        :id, :tenantId, :projectId, :apiKeyId, 'active', :policyId, :agentName, :modelAlias,
                        :runAccId, :projAccId, :tenAccId,
                        :maxSteps, :captureResponse,
                        :loopMode, :loopWindow, :loopThreshold,
                        :deadlineAt, :idleTtlSeconds, :idleExpiresAt, CAST(:metadata AS jsonb)
                    )
                    """)
                    .param("id", runId)
                    .param("tenantId", caller.tenantId())
                    .param("projectId", caller.projectId())
                    .param("apiKeyId", caller.id())
                    .param("policyId", policy.id())
                    .param("agentName", req.agentName())
                    .param("modelAlias", req.modelAlias())
                    .param("runAccId", runAccountId)
                    .param("projAccId", projectAccountId)
                    .param("tenAccId", tenantAccountId)
                    .param("maxSteps", req.maxSteps())
                    .param("captureResponse", req.captureResponse())
                    .param("loopMode", loopMode)
                    .param("loopWindow", loopWindow)
                    .param("loopThreshold", loopThreshold)
                    .param("deadlineAt", Timestamp.from(deadlineAt))
                    .param("idleTtlSeconds", req.idleTtlSeconds())
                    .param("idleExpiresAt", idleExpiresAt == null ? null : Timestamp.from(idleExpiresAt))
                    .param("metadata", metadataJson)
                    .update();

            MintedApiKey runScopedKey = null;
            if (req.mintRunScopedKey()) {
                runScopedKey = controlPlane.createApiKey(
                        caller.tenantId(),
                        caller.projectId(),
                        "run-scoped-" + runId,
                        List.of("chat:invoke", "runs:read"),
                        runId,
                        null, null, null, null,
                        deadlineAt);
            }

            return new CreatedRun(
                    runId, runAccountId, projectAccountId, tenantAccountId,
                    "active", req.budgetLimitMicros(), currency, req.maxSteps(),
                    deadlineAt, req.modelAlias(), loopMode, runScopedKey);
        });
    }

    /**
     * Authorizes access to a Run BEFORE any idempotency lookup, capture replay, or ledger
     * admission (P0 tenant/project/run-scoped isolation per ADR-0009).
     */
    public void verifyRunAccess(AuthenticatedKey caller, UUID runId) {
        if (caller.runId() != null && !caller.runId().equals(runId)) {
            throw new LedgerException(new ApiError(
                    403, "run_scoped_key_mismatch",
                    "Run-scoped key is bound to another Run",
                    "auth_error", "X-Run-Id", false, null));
        }
        jdbc.sql("SELECT tenant_id, project_id FROM runs WHERE id = :runId")
                .param("runId", runId)
                .query((rs, rowNum) -> {
                    UUID tenantId = rs.getObject("tenant_id", UUID.class);
                    UUID projectId = rs.getObject("project_id", UUID.class);
                    assertTenantAndProjectOwnership(caller, tenantId, projectId);
                    return tenantId;
                })
                .optional()
                .orElseThrow(() -> new LedgerException(new ApiError(
                        404, "run_not_found", "Run not found: " + runId,
                        "invalid_request_error", "X-Run-Id", false, null)));
    }

    public Map<String, Object> getRunSummary(AuthenticatedKey caller, UUID runId) {
        if (!caller.hasScope("runs:read")) {
            throw new LedgerException(new ApiError(
                    403, "forbidden_scope", "API key lacks required scope 'runs:read'",
                    "auth_error", null, false, null));
        }
        if (caller.runId() != null && !caller.runId().equals(runId)) {
            throw new LedgerException(new ApiError(
                    403, "forbidden", "Run-scoped key cannot access another run",
                    "auth_error", null, false, null));
        }
        Map<String, Object> run = jdbc.sql("""
                SELECT r.id, r.tenant_id, r.project_id, r.state, r.agent_name, r.model_alias,
                       r.pinned_route_id, r.cache_domain, r.max_steps, r.steps_admitted,
                       r.capture_response, r.loop_guard_mode, r.loop_suspected_at, r.loop_blocked_at,
                       r.deadline_at, r.created_at, r.closed_at,
                       a.limit_micros, a.reserved_micros, a.spent_micros, a.unknown_held_micros, a.currency
                FROM runs r
                JOIN budget_accounts a ON a.id = r.run_account_id
                WHERE r.id = :runId
                """)
                .param("runId", runId)
                .query((rs, rowNum) -> {
                    UUID tenantId = rs.getObject("tenant_id", UUID.class);
                    UUID projectId = rs.getObject("project_id", UUID.class);
                    assertTenantAndProjectOwnership(caller, tenantId, projectId);
                    long limit = rs.getLong("limit_micros");
                    long reserved = rs.getLong("reserved_micros");
                    long spent = rs.getLong("spent_micros");
                    long unknown = rs.getLong("unknown_held_micros");
                    long remaining = Math.max(0L, limit - (spent + reserved + unknown));

                    Map<String, Object> budget = new LinkedHashMap<>();
                    budget.put("currency", rs.getString("currency"));
                    budget.put("limit_micros", limit);
                    budget.put("reserved_micros", reserved);
                    budget.put("spent_micros", spent);
                    budget.put("unknown_held_micros", unknown);
                    budget.put("remaining_micros", remaining);

                    Map<String, Object> route = new LinkedHashMap<>();
                    UUID pinnedId = rs.getObject("pinned_route_id", UUID.class);
                    route.put("pinned", pinnedId != null);
                    route.put("pinned_route_id", pinnedId == null ? null : pinnedId.toString());
                    route.put("cache_domain", rs.getString("cache_domain"));

                    Map<String, Object> loop = new LinkedHashMap<>();
                    loop.put("mode", rs.getString("loop_guard_mode"));
                    loop.put("loop_suspected", rs.getTimestamp("loop_suspected_at") != null);
                    loop.put("loop_blocked", rs.getTimestamp("loop_blocked_at") != null);

                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("id", rs.getObject("id", UUID.class).toString());
                    out.put("state", rs.getString("state"));
                    out.put("agent", rs.getString("agent_name"));
                    out.put("model_alias", rs.getString("model_alias"));
                    out.put("max_steps", rs.getInt("max_steps"));
                    out.put("steps_admitted", rs.getInt("steps_admitted"));
                    out.put("capture_response", rs.getBoolean("capture_response"));
                    out.put("budget", budget);
                    out.put("route", route);
                    out.put("loop_guard", loop);
                    out.put("deadline_at", rs.getTimestamp("deadline_at").toInstant().toString());
                    return out;
                })
                .optional()
                .orElseThrow(() -> new LedgerException(new ApiError(
                        404, "run_not_found", "Run not found: " + runId,
                        "invalid_request_error", null, false, null)));
        return run;
    }

    /** Audit read: ordered Steps with nested Attempts for a Run (requires runs:read + ownership). */
    public Map<String, Object> getRunSteps(AuthenticatedKey caller, UUID runId) {
        requireReadAccess(caller, runId);
        List<Map<String, Object>> steps = jdbc.sql("""
                SELECT id, idempotency_key, state, created_at, updated_at, completed_at
                FROM steps
                WHERE run_id = :runId
                ORDER BY created_at ASC, id ASC
                """)
                .param("runId", runId)
                .query((rs, rowNum) -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", rs.getObject("id", UUID.class).toString());
                    m.put("idempotency_key", rs.getString("idempotency_key"));
                    m.put("state", rs.getString("state"));
                    m.put("created_at", rs.getTimestamp("created_at").toInstant().toString());
                    m.put("updated_at", rs.getTimestamp("updated_at").toInstant().toString());
                    Timestamp comp = rs.getTimestamp("completed_at");
                    m.put("completed_at", comp == null ? null : comp.toInstant().toString());
                    m.put("attempts", new ArrayList<Map<String, Object>>());
                    return m;
                })
                .list();

        Map<String, Map<String, Object>> byStepId = new LinkedHashMap<>();
        for (Map<String, Object> step : steps) {
            byStepId.put((String) step.get("id"), step);
        }

        jdbc.sql("""
                SELECT id, step_id, attempt_no, route_id, cache_domain, state,
                       reserved_micros, cost_micros, overshoot_micros, estimated,
                       settlement_reason, error_class, upstream_status,
                       in_tokens_bound, requested_max_output_tokens, effective_max_output_tokens,
                       started_at, first_semantic_at, finished_at
                FROM attempts
                WHERE run_id = :runId
                ORDER BY attempt_no ASC, started_at ASC
                """)
                .param("runId", runId)
                .query((rs, rowNum) -> {
                    String stepId = rs.getObject("step_id", UUID.class).toString();
                    Map<String, Object> a = new LinkedHashMap<>();
                    a.put("id", rs.getObject("id", UUID.class).toString());
                    a.put("attempt_no", rs.getInt("attempt_no"));
                    a.put("route_id", rs.getObject("route_id", UUID.class).toString());
                    a.put("cache_domain", rs.getString("cache_domain"));
                    a.put("state", rs.getString("state"));
                    a.put("reserved_micros", rs.getLong("reserved_micros"));
                    a.put("cost_micros", rs.getObject("cost_micros"));
                    a.put("overshoot_micros", rs.getLong("overshoot_micros"));
                    a.put("estimated", rs.getBoolean("estimated"));
                    a.put("settlement_reason", rs.getString("settlement_reason"));
                    a.put("error_class", rs.getString("error_class"));
                    a.put("upstream_status", rs.getObject("upstream_status"));
                    a.put("in_tokens_bound", rs.getInt("in_tokens_bound"));
                    a.put("requested_max_output_tokens", rs.getInt("requested_max_output_tokens"));
                    a.put("effective_max_output_tokens", rs.getInt("effective_max_output_tokens"));
                    a.put("started_at", rs.getTimestamp("started_at").toInstant().toString());
                    Timestamp firstSem = rs.getTimestamp("first_semantic_at");
                    a.put("first_semantic_at", firstSem == null ? null : firstSem.toInstant().toString());
                    Timestamp fin = rs.getTimestamp("finished_at");
                    a.put("finished_at", fin == null ? null : fin.toInstant().toString());
                    Map<String, Object> parent = byStepId.get(stepId);
                    if (parent != null) {
                        @SuppressWarnings("unchecked")
                        List<Map<String, Object>> list = (List<Map<String, Object>>) parent.get("attempts");
                        list.add(a);
                    }
                    return a;
                })
                .list();

        return Map.of("run_id", runId.toString(), "steps", steps);
    }

    /** Audit read: chronological run_events for a Run (requires runs:read + ownership). */
    public Map<String, Object> getRunEvents(AuthenticatedKey caller, UUID runId, int limit) {
        requireReadAccess(caller, runId);
        int bounded = Math.max(1, Math.min(500, limit));
        List<Map<String, Object>> events = jdbc.sql("""
                SELECT id, step_id, attempt_id, type, payload::text AS payload_text, created_at
                FROM run_events
                WHERE run_id = :runId
                ORDER BY id ASC
                LIMIT :limit
                """)
                .param("runId", runId)
                .param("limit", bounded)
                .query((rs, rowNum) -> {
                    Map<String, Object> e = new LinkedHashMap<>();
                    e.put("id", rs.getLong("id"));
                    UUID sId = rs.getObject("step_id", UUID.class);
                    UUID aId = rs.getObject("attempt_id", UUID.class);
                    e.put("step_id", sId == null ? null : sId.toString());
                    e.put("attempt_id", aId == null ? null : aId.toString());
                    e.put("type", rs.getString("type"));
                    String payload = rs.getString("payload_text");
                    e.put("payload", payload == null ? Map.of() : CanonicalJson.parseObject(payload));
                    e.put("created_at", rs.getTimestamp("created_at").toInstant().toString());
                    return e;
                })
                .list();
        return Map.of("run_id", runId.toString(), "events", events);
    }

    /** Audit read: append-only ledger entries + live rebuild reconciliation for a Run. */
    public Map<String, Object> getRunLedger(AuthenticatedKey caller, UUID runId) {
        requireReadAccess(caller, runId);
        UUID runAccountId = jdbc.sql("SELECT run_account_id FROM runs WHERE id = :runId")
                .param("runId", runId)
                .query(UUID.class)
                .single();
        AccountRebuildResult rebuild = reconciler.verifyAccount(runAccountId);
        List<String> parityMismatches = reconciler.verifyAttemptParityForRun(runId);

        List<Map<String, Object>> entries = jdbc.sql("""
                SELECT l.id, l.account_id, a.scope_type, l.step_id, l.attempt_id,
                       l.entry_type, l.amount_micros, l.idempotency_key,
                       l.metadata::text AS meta_text, l.created_at
                FROM ledger_entries l
                JOIN budget_accounts a ON a.id = l.account_id
                WHERE l.run_id = :runId
                ORDER BY l.id ASC
                """)
                .param("runId", runId)
                .query((rs, rowNum) -> {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("id", rs.getLong("id"));
                    row.put("account_id", rs.getObject("account_id", UUID.class).toString());
                    row.put("scope_type", rs.getString("scope_type"));
                    UUID sId = rs.getObject("step_id", UUID.class);
                    UUID aId = rs.getObject("attempt_id", UUID.class);
                    row.put("step_id", sId == null ? null : sId.toString());
                    row.put("attempt_id", aId == null ? null : aId.toString());
                    row.put("entry_type", rs.getString("entry_type"));
                    row.put("amount_micros", rs.getLong("amount_micros"));
                    row.put("idempotency_key", rs.getString("idempotency_key"));
                    String meta = rs.getString("meta_text");
                    row.put("metadata", meta == null ? Map.of() : CanonicalJson.parseObject(meta));
                    row.put("created_at", rs.getTimestamp("created_at").toInstant().toString());
                    return row;
                })
                .list();

        Map<String, Object> recon = new LinkedHashMap<>();
        recon.put("run_account_id", runAccountId.toString());
        recon.put("matches", rebuild.matches());
        recon.put("actual_reserved_micros", rebuild.actualReserved());
        recon.put("rebuilt_reserved_micros", rebuild.rebuiltReserved());
        recon.put("actual_unknown_held_micros", rebuild.actualUnknownHeld());
        recon.put("rebuilt_unknown_held_micros", rebuild.rebuiltUnknownHeld());
        recon.put("actual_spent_micros", rebuild.actualSpent());
        recon.put("rebuilt_spent_micros", rebuild.rebuiltSpent());
        recon.put("attempt_parity_mismatches", parityMismatches);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("run_id", runId.toString());
        out.put("reconciliation", recon);
        out.put("entries", entries);
        return out;
    }

    private void requireReadAccess(AuthenticatedKey caller, UUID runId) {
        if (!caller.hasScope("runs:read")) {
            throw new LedgerException(new ApiError(
                    403, "forbidden_scope", "API key lacks required scope 'runs:read'",
                    "auth_error", null, false, null));
        }
        verifyRunAccess(caller, runId);
    }

    public void completeRun(AuthenticatedKey caller, UUID runId) {
        if (caller.runId() != null || !caller.hasScope("runs:create")) {
            throw new LedgerException(new ApiError(
                    403, "forbidden_scope", "Completing a run requires orchestrator scope 'runs:create'",
                    "auth_error", null, false, null));
        }
        tx.executeWithoutResult(status -> {
            String state = lockAndCheckOwnership(caller, runId);
            if ("completed".equals(state)) {
                return;
            }
            if (!"active".equals(state)) {
                throw new LedgerException(ApiError.terminalConflict(
                        "run_not_active", "Cannot complete run in state: " + state));
            }
            int pendingAttempts = jdbc.sql("""
                    SELECT COUNT(*) FROM attempts
                    WHERE run_id = :runId
                      AND state IN ('reserved', 'dispatching', 'prelude', 'streaming', 'unknown_hold')
                    """)
                    .param("runId", runId)
                    .query(Integer.class)
                    .single();
            int inProgressSteps = jdbc.sql("""
                    SELECT COUNT(*) FROM steps
                    WHERE run_id = :runId AND state = 'in_progress'
                    """)
                    .param("runId", runId)
                    .query(Integer.class)
                    .single();
            if (pendingAttempts > 0 || inProgressSteps > 0) {
                throw new LedgerException(ApiError.terminalConflict(
                        "run_has_pending_attempts",
                        "Cannot complete run while " + pendingAttempts
                                + " active/unknown_hold attempts or " + inProgressSteps
                                + " in_progress steps remain"));
            }
            jdbc.sql("""
                    UPDATE runs SET state = 'completed', closed_at = now()
                    WHERE id = :runId AND state = 'active'
                    """)
                    .param("runId", runId)
                    .update();
        });
    }

    public void cancelRun(AuthenticatedKey caller, UUID runId) {
        if (!caller.hasScope("runs:cancel")) {
            throw new LedgerException(new ApiError(
                    403, "forbidden_scope", "Cancelling a run requires scope 'runs:cancel'",
                    "auth_error", null, false, null));
        }
        tx.executeWithoutResult(status -> {
            String state = lockAndCheckOwnership(caller, runId);
            if ("cancelled".equals(state)) {
                return; // Idempotent cancel
            }
            if (!"active".equals(state)) {
                throw new LedgerException(ApiError.terminalConflict(
                        "run_not_active", "Cannot cancel run in state: " + state));
            }
            jdbc.sql("""
                    UPDATE runs SET state = 'cancelled', closed_at = now()
                    WHERE id = :runId AND state = 'active'
                    """)
                    .param("runId", runId)
                    .update();
            jdbc.sql("""
                    INSERT INTO run_events (run_id, type, payload)
                    VALUES (:runId, 'cancelled', '{}'::jsonb)
                    """)
                    .param("runId", runId)
                    .update();
            // Cross-replica cancellation notification (consumed by M3 LISTEN worker).
            jdbc.sql("SELECT pg_notify('run_events', :payload)")
                    .param("payload", "cancel:" + runId)
                    .query(String.class)
                    .optional();
            if (TransactionSynchronizationManager.isSynchronizationActive()) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        metrics.recordCancellation("api");
                    }
                });
            } else {
                metrics.recordCancellation("api");
            }
        });
    }

    private String lockAndCheckOwnership(AuthenticatedKey caller, UUID runId) {
        return jdbc.sql("SELECT tenant_id, project_id, state FROM runs WHERE id = :runId FOR UPDATE")
                .param("runId", runId)
                .query((rs, rowNum) -> {
                    UUID tenantId = rs.getObject("tenant_id", UUID.class);
                    UUID projectId = rs.getObject("project_id", UUID.class);
                    assertTenantAndProjectOwnership(caller, tenantId, projectId);
                    if (caller.runId() != null && !caller.runId().equals(runId)) {
                        throw new LedgerException(new ApiError(
                                403, "forbidden", "Run-scoped key cannot modify another run",
                                "auth_error", null, false, null));
                    }
                    return rs.getString("state");
                })
                .optional()
                .orElseThrow(() -> new LedgerException(new ApiError(
                        404, "run_not_found", "Run not found: " + runId,
                        "invalid_request_error", null, false, null)));
    }

    private static void assertTenantAndProjectOwnership(
            AuthenticatedKey caller, UUID runTenantId, UUID runProjectId) {
        if (!caller.tenantId().equals(runTenantId)) {
            throw new LedgerException(new ApiError(
                    403, "forbidden", "Cannot access another tenant's run",
                    "auth_error", null, false, null));
        }
        if (caller.projectId() != null && !caller.projectId().equals(runProjectId)) {
            throw new LedgerException(new ApiError(
                    403, "forbidden", "API key is scoped to another project",
                    "auth_error", null, false, null));
        }
    }

    private Optional<UUID> findOpenTrackedAccount(String scopeType, UUID scopeId, String currency) {
        return jdbc.sql("""
                SELECT id FROM budget_accounts
                WHERE scope_type = :scopeType
                  AND scope_id = :scopeId
                  AND currency = :currency
                  AND closed_at IS NULL
                  AND limit_micros IS NOT NULL
                """)
                .param("scopeType", scopeType)
                .param("scopeId", scopeId)
                .param("currency", currency)
                .query(UUID.class)
                .optional();
    }
}
