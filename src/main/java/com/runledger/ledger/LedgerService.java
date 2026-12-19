package com.runledger.ledger;

import com.runledger.api.ApiError;
import com.runledger.config.RunLedgerProperties;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.PolicySnapshot;
import com.runledger.controlplane.ControlPlaneService.RouteSnapshot;
import com.runledger.observability.RunLedgerMetrics;
import com.runledger.pricing.PricingEngine;
import com.runledger.pricing.PricingEngine.CostBreakdown;
import com.runledger.pricing.PricingEngine.ReserveBreakdown;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.CanonicalUsage;
import com.runledger.protocol.ChatStreamAssembler.AssembledToolCall;
import com.runledger.routing.RouteHealthTracker;
import com.runledger.security.CryptoService;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * PostgreSQL single-source-of-truth ledger & Run/Step/Attempt state machine
 * (ADR-0001, ADR-0002, ADR-0004, ADR-0005, ADR-0006, ADR-0008, ADR-0010).
 *
 * <p>All existing-row locks follow the strict global order:
 * {@code runs -> steps -> attempts -> budget_accounts (tenant -> project -> run)}.
 * No DB connection or transaction is ever held across upstream HTTP/SSE streaming.</p>
 */
@Service
public class LedgerService {

    private static final int MAX_DEADLOCK_RETRIES = 3;
    private static final int MAX_PIN_CACHE_RETRIES = 2;

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ControlPlaneService controlPlane;
    private final RouteHealthTracker routeHealth;
    private final CryptoService crypto;
    private final RunLedgerProperties props;
    private final RunLedgerMetrics metrics;

    public LedgerService(
            @Qualifier("jdbcClient") JdbcClient jdbc,
            @Qualifier("ledgerTransactionTemplate") TransactionTemplate tx,
            ControlPlaneService controlPlane,
            RouteHealthTracker routeHealth,
            CryptoService crypto,
            RunLedgerProperties props,
            RunLedgerMetrics metrics) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.controlPlane = controlPlane;
        this.routeHealth = routeHealth;
        this.crypto = crypto;
        this.props = props;
        this.metrics = metrics;
    }

    // -----------------------------------------------------------------------
    // Public commands & results
    // -----------------------------------------------------------------------

    public enum IdempotencyStatus {
        NOT_FOUND,
        IN_PROGRESS,
        SUCCEEDED,
        RETRYABLE_FAILED,
        TERMINAL_NO_RETRY,
        KEY_REUSE_CONFLICT
    }

    public record IdempotencyLookup(
            IdempotencyStatus status,
            UUID stepId,
            String stepState) {
    }

    public record AdmissionCommand(
            UUID runId,
            String idempotencyKey,
            byte[] requestHmac,
            String requestedModelAlias,
            int inTokensBound,
            Integer clientMaxOutputTokens,
            String toolsSchemaHash) {
    }

    public record AdmittedAttempt(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            int attemptNo,
            RouteSnapshot route,
            UUID runPinnedRouteId,
            PolicySnapshot policy,
            int requestedMaxOutputTokens,
            int effectiveMaxOutputTokens,
            boolean outputClamped,
            ReserveBreakdown reserve,
            boolean captureResponse,
            String loopSignalHeader,
            long runRemainingStepsSnapshot,
            long runRemainingMicrosSnapshot,
            Instant attemptDeadline,
            int firstSemanticTimeoutMs,
            int idleChunkTimeoutMs) {
    }

    public record SettlementResult(
            boolean applied,
            long costMicros,
            long overshootMicros,
            long cacheSavedMicros,
            boolean loopSuspected,
            boolean loopBlocked) {
    }

    public enum DispatchResult {
        DISPATCHING,
        RUN_CANCELLED,
        RUN_EXPIRED,
        NOT_DISPATCHABLE
    }

    public sealed interface FailoverTransitionResult permits FailoverTransitionResult.Admitted, FailoverTransitionResult.Denied {
        record Admitted(AdmittedAttempt attempt) implements FailoverTransitionResult {}
        record Denied(ApiError error) implements FailoverTransitionResult {}
    }

    // -----------------------------------------------------------------------
    // 1. Idempotency fast path (ALWAYS runs before budget/step/loop checks)
    // -----------------------------------------------------------------------

    public IdempotencyLookup lookupIdempotentStep(UUID runId, String idempotencyKey, byte[] requestHmac) {
        Optional<StepRow> opt = jdbc.sql("""
                SELECT id, request_hmac, state
                FROM steps
                WHERE run_id = :runId AND idempotency_key = :key
                """)
                .param("runId", runId)
                .param("key", idempotencyKey)
                .query((rs, rowNum) -> new StepRow(
                        rs.getObject("id", UUID.class),
                        rs.getBytes("request_hmac"),
                        rs.getString("state")))
                .optional();

        if (opt.isEmpty()) {
            return new IdempotencyLookup(IdempotencyStatus.NOT_FOUND, null, null);
        }
        StepRow step = opt.get();
        if (!crypto.constantTimeEquals(step.requestHmac(), requestHmac)) {
            return new IdempotencyLookup(IdempotencyStatus.KEY_REUSE_CONFLICT, step.id(), step.state());
        }
        return switch (step.state()) {
            case "in_progress" -> new IdempotencyLookup(IdempotencyStatus.IN_PROGRESS, step.id(), step.state());
            case "succeeded" -> new IdempotencyLookup(IdempotencyStatus.SUCCEEDED, step.id(), step.state());
            case "retryable_failed" -> new IdempotencyLookup(IdempotencyStatus.RETRYABLE_FAILED, step.id(), step.state());
            default -> new IdempotencyLookup(IdempotencyStatus.TERMINAL_NO_RETRY, step.id(), step.state());
        };
    }

    // -----------------------------------------------------------------------
    // 2. New Step admission (Step insert -> Run lock/pin -> Account reserve -> Attempt + Ledger)
    // -----------------------------------------------------------------------

    /**
     * Admits a new Step & Attempt atomically. Returns {@code Optional.empty()} ONLY when a
     * concurrent request won the {@code (run_id, idempotency_key)} unique constraint, signaling
     * the caller to re-run {@link #lookupIdempotentStep} without returning 402/max_steps.
     */
    public Optional<AdmittedAttempt> admitNewStep(AdmissionCommand cmd) {
        RunHeader preRun = loadRunHeader(cmd.runId());
        PolicySnapshot policy = controlPlane.getPolicySnapshot(preRun.policyId());
        validateAliasMatchesRun(cmd.requestedModelAlias(), preRun.modelAlias());
        int requestedOut = resolveRequestedOutputTokens(cmd.clientMaxOutputTokens(), policy);

        // Preload candidate routes before entering the transaction so pin-race recompute is O(1) memory.
        controlPlane.preloadPolicyRoutes(policy);
        if (policy.candidateRouteIds().isEmpty()) {
            throw new LedgerException(new ApiError(
                    503, "no_candidates", "Routing policy has no configured routes",
                    "runledger_error", null, true, null));
        }
        RouteSnapshot preselected = selectInitialRoute(preRun.pinnedRouteId(), policy);

        for (int pinRetry = 0; pinRetry <= MAX_PIN_CACHE_RETRIES; pinRetry++) {
            final RouteSnapshot selectedForTx = preselected;
            try {
                AdmittedAttempt admitted = executeWithDeadlockRetry(() -> tx.execute(status -> {
                    // 1) Lock Run row FIRST (strict total lock order: runs -> steps -> attempts -> accounts).
                    //    Locking runs before INSERT INTO steps prevents PostgreSQL's FK trigger
                    //    (steps.run_id REFERENCES runs(id)) from acquiring FOR KEY SHARE and then
                    //    deadlocking on lock upgrade to FOR UPDATE under concurrent fan-out!
                    RunRow run = lockRunForUpdate(cmd.runId());

                    // 2) Idempotency declaration BEFORE budget/step/loop checks: if a concurrent
                    //    same-key winner already inserted this Step, 23505 rolls back cleanly and
                    //    the caller re-runs lookupIdempotentStep (never returning misleading 402/max_steps).
                    UUID stepId = UUID.randomUUID();
                    try {
                        jdbc.sql("""
                                INSERT INTO steps (id, run_id, idempotency_key, request_hmac, state)
                                VALUES (:id, :runId, :key, :hmac, 'in_progress')
                                """)
                                .param("id", stepId)
                                .param("runId", cmd.runId())
                                .param("key", cmd.idempotencyKey())
                                .param("hmac", cmd.requestHmac())
                                .update();
                    } catch (DataAccessException e) {
                        if (isSqlState(e, "23505")) {
                            throw new DuplicateStepSignal();
                        }
                        throw e;
                    }

                    // 3) Verify lifecycle/limits/loop_blocked (ADR-0001, ADR-0008).
                    Instant now = Instant.now();
                    checkRunAdmissible(run, now, true);

                    // 3) Atomic route pin resolution via Run row lock (ADR-0006).
                    //    If pinned route is currently circuit-open and allowFallback=true, dispatch on
                    //    the preselected healthy fallback WITHOUT mutating pinned_route_id until commit!
                    boolean newlyPinned = run.pinnedRouteId() == null;
                    UUID effectiveRouteId;
                    UUID pinToPersist;
                    String cacheDomainToPersist;
                    if (newlyPinned) {
                        effectiveRouteId = selectedForTx.id();
                        pinToPersist = selectedForTx.id();
                        cacheDomainToPersist = selectedForTx.cacheDomain();
                    } else if (!selectedForTx.id().equals(run.pinnedRouteId())
                            && policy.allowFallback()
                            && routeHealth.isCircuitOpen(run.pinnedRouteId())) {
                        effectiveRouteId = selectedForTx.id();
                        pinToPersist = run.pinnedRouteId();
                        cacheDomainToPersist = run.cacheDomain();
                    } else {
                        effectiveRouteId = run.pinnedRouteId();
                        pinToPersist = run.pinnedRouteId();
                        cacheDomainToPersist = run.cacheDomain();
                    }
                    RouteSnapshot effectiveRoute = effectiveRouteId.equals(selectedForTx.id())
                            ? selectedForTx
                            : controlPlane.getCachedRouteSnapshot(effectiveRouteId)
                                    .orElseThrow(() -> new PinCacheMissSignal(effectiveRouteId));

                    if (cmd.inTokensBound() > effectiveRoute.maxInputTokens()) {
                        throw new LedgerException(new ApiError(
                                422, "max_input_tokens_exceeded",
                                "Estimated input tokens (" + cmd.inTokensBound()
                                        + ") exceed route max_input_tokens (" + effectiveRoute.maxInputTokens() + ")",
                                "invalid_request_error", "messages", false, null));
                    }

                    int clampedCap = Math.min(requestedOut, effectiveRoute.maxOutputTokens());
                    String updatedMetadataJson = updateToolsHashMetadata(run.metadataJson(), cmd.toolsSchemaHash());
                    boolean toolsSchemaChanged = detectToolsHashChanged(run.metadataJson(), cmd.toolsSchemaHash());

                    Instant refreshedIdle = computeRefreshedIdleExpiry(run, now);
                    jdbc.sql("""
                            UPDATE runs
                            SET steps_admitted = steps_admitted + 1,
                                last_active_at = now(),
                                idle_expires_at = COALESCE(:idleExpiresAt, idle_expires_at),
                                pinned_route_id = COALESCE(pinned_route_id, :routeId),
                                cache_domain = COALESCE(cache_domain, :cacheDomain),
                                metadata = CAST(:metadata AS jsonb)
                            WHERE id = :runId
                            """)
                            .param("idleExpiresAt", refreshedIdle == null ? null : Timestamp.from(refreshedIdle))
                            .param("routeId", pinToPersist)
                            .param("cacheDomain", cacheDomainToPersist)
                            .param("metadata", updatedMetadataJson)
                            .param("runId", run.id())
                            .update();

                    if (newlyPinned) {
                        insertRunEvent(run.id(), stepId, null, "route_pinned",
                                Map.of("route_id", effectiveRoute.id().toString(),
                                        "cache_domain", effectiveRoute.cacheDomain()));
                        afterCommit(() -> metrics.recordPinEvent("route_pinned"));
                    }
                    if (toolsSchemaChanged) {
                        insertRunEvent(run.id(), stepId, null, "tool_schema_changed",
                                Map.of("tools_hash", cmd.toolsSchemaHash()));
                    }

                    // 4) Reserve bound tracked accounts in fixed order: tenant -> project -> run.
                    ReservationOutcome outcome = reserveBoundAccounts(
                            run, policy, effectiveRoute, cmd.inTokensBound(), clampedCap);

                    // 5) Insert Attempt (active, with lease) + per-account reserve ledger entries.
                    UUID attemptId = UUID.randomUUID();
                    Instant attemptDeadline = minInstant(
                            now.plusMillis(policy.perAttemptTimeoutMs()), run.deadlineAt());
                    Instant leaseExpiresAt = now.plusSeconds(props.getLease().getTtlSeconds());
                    insertAttemptAndReserveLedger(
                            run, stepId, attemptId, 1, effectiveRoute,
                            cmd.inTokensBound(), requestedOut, outcome.effectiveMaxOutputTokens(),
                            outcome.reserve().totalReserveMicros(), attemptDeadline, leaseExpiresAt);

                    String loopSignal = buildLoopWarnSignal(run);
                    long remainingSteps = Math.max(0, run.maxSteps() - (run.stepsAdmitted() + 1));
                    return new AdmittedAttempt(
                            run.id(), stepId, attemptId, 1, effectiveRoute, pinToPersist, policy,
                            requestedOut, outcome.effectiveMaxOutputTokens(), outcome.clamped(),
                            outcome.reserve(), run.captureResponse(), loopSignal,
                            remainingSteps, outcome.runRemainingAfterReserveMicros(),
                            attemptDeadline, policy.firstSemanticTimeoutMs(), policy.idleChunkTimeoutMs());
                }));
                return Optional.of(admitted);
            } catch (DuplicateStepSignal dup) {
                return Optional.empty();
            } catch (PinCacheMissSignal miss) {
                // Load missed pin outside the DB transaction and retry cleanly.
                preselected = controlPlane.getRouteSnapshot(miss.routeId());
            }
        }
        throw new LedgerException(new ApiError(
                503, "route_cache_miss", "Could not resolve pinned route snapshot",
                "runledger_error", null, true, null));
    }

    // -----------------------------------------------------------------------
    // 3. Atomic retry claim for retryable_failed Step (ADR-0001, ADR-0004)
    // -----------------------------------------------------------------------

    public AdmittedAttempt claimRetryAttempt(
            UUID runId,
            UUID stepId,
            String requestedModelAlias,
            int inTokensBound,
            Integer clientMaxOutputTokens) {
        RunHeader preRun = loadRunHeader(runId);
        PolicySnapshot policy = controlPlane.getPolicySnapshot(preRun.policyId());
        validateAliasMatchesRun(requestedModelAlias, preRun.modelAlias());
        int requestedOut = resolveRequestedOutputTokens(clientMaxOutputTokens, policy);
        controlPlane.preloadPolicyRoutes(policy);

        return executeWithDeadlockRetry(() -> tx.execute(status -> {
            // 1) Lock Run row FIRST (strict lock order: runs -> steps -> attempts -> accounts).
            RunRow run = lockRunForUpdate(runId);
            Instant now = Instant.now();
            checkRunAdmissible(run, now, false);

            // 2) Atomic Step CAS: only one concurrent retry can win.
            Optional<UUID> claimed = jdbc.sql("""
                    UPDATE steps
                    SET state = 'in_progress', completed_at = NULL, updated_at = now()
                    WHERE id = :stepId AND run_id = :runId AND state = 'retryable_failed'
                    RETURNING id
                    """)
                    .param("stepId", stepId)
                    .param("runId", runId)
                    .query(UUID.class)
                    .optional();
            if (claimed.isEmpty()) {
                String current = jdbc.sql("SELECT state FROM steps WHERE id = :stepId")
                        .param("stepId", stepId)
                        .query(String.class)
                        .single();
                if ("in_progress".equals(current)) {
                    throw new LedgerException(ApiError.stepInProgress(1));
                }
                throw new LedgerException(ApiError.terminalConflict(
                        "step_terminal_no_retry", "Step is no longer retryable (state=" + current + ")"));
            }

            // 3) Ensure no unknown_hold/unknown_charged exists and check max_attempts & input cap.
            int priorAmbiguous = jdbc.sql("""
                    SELECT COUNT(*) FROM attempts
                    WHERE step_id = :stepId AND state IN ('unknown_hold', 'unknown_charged')
                    """)
                    .param("stepId", stepId)
                    .query(Integer.class)
                    .single();
            if (priorAmbiguous > 0) {
                throw new LedgerException(ApiError.terminalConflict(
                        "step_terminal_no_retry",
                        "Step has prior ambiguous attempt(s); cannot retry with the same Idempotency-Key"));
            }

            int priorAttempts = jdbc.sql("SELECT COALESCE(MAX(attempt_no), 0) FROM attempts WHERE step_id = :stepId")
                    .param("stepId", stepId)
                    .query(Integer.class)
                    .single();
            int nextAttemptNo = priorAttempts + 1;
            if (nextAttemptNo > policy.maxAttempts()) {
                throw new LedgerException(ApiError.terminalConflict(
                        "max_attempts_exceeded",
                        "Step exceeded max_attempts (" + policy.maxAttempts() + "); start a new step"));
            }

            RouteSnapshot route = selectInitialRoute(run.pinnedRouteId(), policy);
            if (inTokensBound > route.maxInputTokens()) {
                throw new LedgerException(new ApiError(
                        422, "max_input_tokens_exceeded",
                        "Estimated input tokens (" + inTokensBound
                                + ") exceed route max_input_tokens (" + route.maxInputTokens() + ")",
                        "invalid_request_error", "messages", false, null));
            }
            Instant refreshedIdle = computeRefreshedIdleExpiry(run, now);
            jdbc.sql("""
                    UPDATE runs
                    SET last_active_at = now(),
                        idle_expires_at = COALESCE(:idleExpiresAt, idle_expires_at)
                    WHERE id = :runId
                    """)
                    .param("idleExpiresAt", refreshedIdle == null ? null : Timestamp.from(refreshedIdle))
                    .param("runId", run.id())
                    .update();
            int clampedCap = Math.min(requestedOut, route.maxOutputTokens());

            // 4) Reserve bound accounts in the SAME transaction; failure rolls back Step to retryable_failed!
            ReservationOutcome outcome = reserveBoundAccounts(run, policy, route, inTokensBound, clampedCap);

            UUID attemptId = UUID.randomUUID();
            Instant attemptDeadline = minInstant(
                    now.plusMillis(policy.perAttemptTimeoutMs()), run.deadlineAt());
            Instant leaseExpiresAt = now.plusSeconds(props.getLease().getTtlSeconds());
            insertAttemptAndReserveLedger(
                    run, stepId, attemptId, nextAttemptNo, route,
                    inTokensBound, requestedOut, outcome.effectiveMaxOutputTokens(),
                    outcome.reserve().totalReserveMicros(), attemptDeadline, leaseExpiresAt);

            String loopSignal = buildLoopWarnSignal(run);
            long remainingSteps = Math.max(0, run.maxSteps() - run.stepsAdmitted());
            return new AdmittedAttempt(
                    run.id(), stepId, attemptId, nextAttemptNo, route,
                    run.pinnedRouteId() != null ? run.pinnedRouteId() : route.id(), policy,
                    requestedOut, outcome.effectiveMaxOutputTokens(), outcome.clamped(),
                    outcome.reserve(), run.captureResponse(), loopSignal,
                    remainingSteps, outcome.runRemainingAfterReserveMicros(),
                    attemptDeadline, policy.firstSemanticTimeoutMs(), policy.idleChunkTimeoutMs());
        }));
    }

    // -----------------------------------------------------------------------
    // 3b. Pre-commit failover admission & conditional pin-switch commit (ADR-0006)
    // -----------------------------------------------------------------------

    /**
     * Atomically finalizes a pre-commit failed Attempt AND either admits the next fallback candidate
     * or finalizes the Step in a SINGLE PostgreSQL transaction (eliminates any orphan
     * {@code in_progress} Step window on crash or DB error, P1-2).
     *
     * <p>Uses a transaction savepoint before candidate reservation so a partial multi-tier
     * reservation failure rolls back ONLY the new candidate attempt while still committing the
     * previous Attempt's settlement and finalizing {@code steps.state}.</p>
     */
    public FailoverTransitionResult transitionToFallbackAttempt(
            UUID runId,
            UUID stepId,
            UUID failedAttemptId,
            boolean definiteRetryable,
            String errorClass,
            Integer upstreamStatus,
            Instant resolveAfter,
            UUID fallbackRouteId,
            int inTokensBound,
            Integer clientMaxOutputTokens) {
        RunHeader preRun = loadRunHeader(runId);
        PolicySnapshot policy = controlPlane.getPolicySnapshot(preRun.policyId());
        RouteSnapshot fallbackRoute = controlPlane.getRouteSnapshot(fallbackRouteId);
        int requestedOut = resolveRequestedOutputTokens(clientMaxOutputTokens, policy);

        return executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            AttemptRow failedAttempt = lockAttemptForUpdate(failedAttemptId);
            if (!isActiveAttemptState(failedAttempt.state())) {
                return new FailoverTransitionResult.Denied(ApiError.terminalConflict(
                        "attempt_already_transitioned",
                        "Previous attempt was already transitioned before failover"));
            }

            // 1) Finalize the failed Attempt inside this transaction (kept even if fallback is denied).
            if (definiteRetryable) {
                releaseAttemptReservationInTx(run, stepId, failedAttempt, errorClass, upstreamStatus);
            } else {
                markAttemptUnknownHoldInTx(run, stepId, failedAttempt, resolveAfter, errorClass);
            }

            // 2) Try admitting the fallback candidate behind a savepoint so partial reservations roll back cleanly.
            Object sp = status.createSavepoint();
            try {
                Instant now = Instant.now();
                checkRunAdmissible(run, now, false);

                String stepState = jdbc.sql("SELECT state FROM steps WHERE id = :stepId")
                        .param("stepId", stepId)
                        .query(String.class)
                        .single();
                if (!"in_progress".equals(stepState)) {
                    throw new LedgerException(ApiError.terminalConflict(
                            "step_not_in_progress", "Cannot failover step in state " + stepState));
                }

                if (inTokensBound > fallbackRoute.maxInputTokens()) {
                    throw new LedgerException(new ApiError(
                            422, "max_input_tokens_exceeded",
                            "Estimated input tokens exceed fallback route max_input_tokens",
                            "invalid_request_error", "messages", false, null));
                }

                int priorAttempts = jdbc.sql("SELECT COALESCE(MAX(attempt_no), 0) FROM attempts WHERE step_id = :stepId")
                        .param("stepId", stepId)
                        .query(Integer.class)
                        .single();
                int nextAttemptNo = priorAttempts + 1;
                if (nextAttemptNo > policy.maxAttempts()) {
                    throw new LedgerException(ApiError.terminalConflict(
                            "max_attempts_exceeded", "Step exceeded max_attempts during failover"));
                }

                int clampedCap = Math.min(requestedOut, fallbackRoute.maxOutputTokens());
                ReservationOutcome outcome = reserveBoundAccounts(run, policy, fallbackRoute, inTokensBound, clampedCap);

                Instant refreshedIdle = computeRefreshedIdleExpiry(run, now);
                jdbc.sql("""
                        UPDATE runs
                        SET last_active_at = now(),
                            idle_expires_at = COALESCE(:idleExpiresAt, idle_expires_at)
                        WHERE id = :runId
                        """)
                        .param("idleExpiresAt", refreshedIdle == null ? null : Timestamp.from(refreshedIdle))
                        .param("runId", run.id())
                        .update();

                UUID attemptId = UUID.randomUUID();
                Instant attemptDeadline = minInstant(
                        now.plusMillis(policy.perAttemptTimeoutMs()), run.deadlineAt());
                Instant leaseExpiresAt = now.plusSeconds(props.getLease().getTtlSeconds());
                insertAttemptAndReserveLedger(
                        run, stepId, attemptId, nextAttemptNo, fallbackRoute,
                        inTokensBound, requestedOut, outcome.effectiveMaxOutputTokens(),
                        outcome.reserve().totalReserveMicros(), attemptDeadline, leaseExpiresAt);

                status.releaseSavepoint(sp);
                String loopSignal = buildLoopWarnSignal(run);
                long remainingSteps = Math.max(0, run.maxSteps() - run.stepsAdmitted());
                return new FailoverTransitionResult.Admitted(new AdmittedAttempt(
                        run.id(), stepId, attemptId, nextAttemptNo, fallbackRoute,
                        run.pinnedRouteId(), policy,
                        requestedOut, outcome.effectiveMaxOutputTokens(), outcome.clamped(),
                        outcome.reserve(), run.captureResponse(), loopSignal,
                        remainingSteps, outcome.runRemainingAfterReserveMicros(),
                        attemptDeadline, policy.firstSemanticTimeoutMs(), policy.idleChunkTimeoutMs()));
            } catch (LedgerException denied) {
                status.rollbackToSavepoint(sp);
                status.releaseSavepoint(sp);
                boolean allowRetry = definiteRetryable && denied.apiError().httpStatus() != 409;
                finalizeStepStateInTx(stepId, allowRetry);
                return new FailoverTransitionResult.Denied(denied.apiError());
            }
        }));
    }

    /**
     * Short pre-commit transaction executed right before writing HTTP 200 / first semantic output
     * when a streaming fallback candidate reaches commit (ADR-0006 §4). Conditionally updates
     * {@code runs.pinned_route_id} and records {@code fallback_route_switch},
     * {@code cache_affinity_broken}, {@code concurrent_old_route_step}, or {@code pin_race_lost}.
     */
    public boolean commitWithOptionalPinSwitch(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            UUID expectedOldPinRouteId,
            RouteSnapshot committedRoute,
            boolean markStreamingState) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            AttemptRow attempt = lockAttemptForUpdate(attemptId);
            if (!isActiveAttemptState(attempt.state())) {
                return false;
            }
            if (markStreamingState) {
                Instant nextLease = Instant.now().plusSeconds(props.getLease().getTtlSeconds());
                int updated = jdbc.sql("""
                        UPDATE attempts
                        SET state = 'streaming',
                            first_semantic_at = COALESCE(first_semantic_at, now()),
                            lease_expires_at = :leaseExpires
                        WHERE id = :id
                          AND state IN ('dispatching', 'prelude')
                          AND lease_owner = :owner
                        """)
                        .param("id", attemptId)
                        .param("leaseExpires", Timestamp.from(nextLease))
                        .param("owner", props.getLease().getOwnerId())
                        .update();
                if (updated != 1) {
                    return false;
                }
            }
            applyConditionalPinSwitchInTx(run, stepId, attemptId, expectedOldPinRouteId, committedRoute);
            return true;
        })));
    }

    private void applyConditionalPinSwitchInTx(
            RunRow run,
            UUID stepId,
            UUID attemptId,
            UUID expectedOldPinRouteId,
            RouteSnapshot committedRoute) {
        if (committedRoute == null) {
            return;
        }
        UUID currentPin = run.pinnedRouteId();
        UUID newRouteId = committedRoute.id();
        if (currentPin != null && !currentPin.equals(newRouteId)) {
            if (expectedOldPinRouteId != null && expectedOldPinRouteId.equals(currentPin)) {
                int concurrentOld = jdbc.sql("""
                        SELECT COUNT(*) FROM attempts
                        WHERE run_id = :runId
                          AND id <> :attemptId
                          AND route_id = :oldRoute
                          AND state IN ('dispatching', 'prelude', 'streaming')
                        """)
                        .param("runId", run.id())
                        .param("attemptId", attemptId)
                        .param("oldRoute", currentPin)
                        .query(Integer.class)
                        .single();

                jdbc.sql("""
                        UPDATE runs
                        SET pinned_route_id = :newRouteId,
                            cache_domain = :newDomain
                        WHERE id = :runId AND pinned_route_id = :oldRouteId
                        """)
                        .param("newRouteId", newRouteId)
                        .param("newDomain", committedRoute.cacheDomain())
                        .param("runId", run.id())
                        .param("oldRouteId", currentPin)
                        .update();

                insertRunEvent(run.id(), stepId, attemptId, "fallback_route_switch",
                        Map.of("from_route_id", currentPin.toString(),
                                "to_route_id", newRouteId.toString(),
                                "to_cache_domain", committedRoute.cacheDomain()));
                afterCommit(() -> metrics.recordPinEvent("fallback_route_switch"));
                insertRunEvent(run.id(), stepId, attemptId, "cache_affinity_broken",
                        Map.of("from_cache_domain", run.cacheDomain() == null ? "" : run.cacheDomain(),
                                "to_cache_domain", committedRoute.cacheDomain()));
                afterCommit(() -> metrics.recordPinEvent("cache_affinity_broken"));
                if (concurrentOld > 0) {
                    insertRunEvent(run.id(), stepId, attemptId, "concurrent_old_route_step",
                            Map.of("old_route_id", currentPin.toString(), "count", concurrentOld));
                    afterCommit(() -> metrics.recordPinEvent("concurrent_old_route_step"));
                }
            } else {
                insertRunEvent(run.id(), stepId, attemptId, "pin_race_lost",
                        Map.of("current_pin_route_id", currentPin.toString(),
                                "attempt_route_id", newRouteId.toString()));
                afterCommit(() -> metrics.recordPinEvent("pin_race_lost"));
            }
        }
    }

    public void finalizeStepAfterFallbackDenied(UUID runId, UUID stepId, boolean allowRetryIfNoAmbiguous) {
        executeWithDeadlockRetry(() -> tx.execute(status -> {
            lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            int priorAmbiguous = jdbc.sql("""
                    SELECT COUNT(*) FROM attempts
                    WHERE step_id = :stepId AND state IN ('unknown_hold', 'unknown_charged')
                    """)
                    .param("stepId", stepId)
                    .query(Integer.class)
                    .single();
            if (allowRetryIfNoAmbiguous && priorAmbiguous == 0) {
                jdbc.sql("""
                        UPDATE steps
                        SET state = 'retryable_failed', updated_at = now(), completed_at = NULL
                        WHERE id = :stepId AND state = 'in_progress'
                        """)
                        .param("stepId", stepId)
                        .update();
            } else {
                jdbc.sql("""
                        UPDATE steps
                        SET state = 'failed', updated_at = now(), completed_at = now()
                        WHERE id = :stepId AND state = 'in_progress'
                        """)
                        .param("stepId", stepId)
                        .update();
            }
            return null;
        }));
    }

    public boolean markRunExpired(UUID runId, String reason) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            if (!"active".equals(run.state())) {
                return false;
            }
            Instant now = Instant.now();
            if ("deadline_expired".equals(reason)) {
                if (run.deadlineAt().isAfter(now)) {
                    return false;
                }
            } else if ("idle_expired".equals(reason)) {
                if (run.idleExpiresAt() == null || run.idleExpiresAt().isAfter(now)) {
                    return false;
                }
                int activeOrUnknown = jdbc.sql("""
                        SELECT COUNT(*) FROM attempts
                        WHERE run_id = :runId
                          AND state IN ('reserved', 'dispatching', 'prelude', 'streaming', 'unknown_hold')
                        """)
                        .param("runId", runId)
                        .query(Integer.class)
                        .single();
                if (activeOrUnknown > 0) {
                    return false;
                }
            }
            jdbc.sql("""
                    UPDATE runs SET state = 'expired', closed_at = now()
                    WHERE id = :runId AND state = 'active'
                    """)
                    .param("runId", runId)
                    .update();
            insertRunEvent(runId, null, null, reason, Map.of());
            jdbc.sql("SELECT pg_notify('run_events', :payload)")
                    .param("payload", "cancel:" + runId)
                    .query(String.class)
                    .optional();
            return true;
        })));
    }

    private RouteSnapshot selectInitialRoute(UUID pinnedRouteId, PolicySnapshot policy) {
        if (pinnedRouteId != null) {
            if (routeHealth.isAvailable(pinnedRouteId)) {
                return controlPlane.getRouteSnapshot(pinnedRouteId);
            }
            if (!policy.allowFallback()) {
                throw new LedgerException(new ApiError(
                        503, "route_unavailable",
                        "Pinned route is circuit-open and policy disallows fallback",
                        "runledger_error", null, true, 1L));
            }
            for (UUID candidate : policy.candidateRouteIds()) {
                if (!candidate.equals(pinnedRouteId) && routeHealth.isAvailable(candidate)) {
                    return controlPlane.getRouteSnapshot(candidate);
                }
            }
            throw new LedgerException(new ApiError(
                    503, "no_healthy_candidates",
                    "Pinned route and all fallback candidates are currently unavailable",
                    "runledger_error", null, true, 1L));
        }
        for (UUID candidate : policy.candidateRouteIds()) {
            if (routeHealth.isAvailable(candidate)) {
                return controlPlane.getRouteSnapshot(candidate);
            }
        }
        throw new LedgerException(new ApiError(
                503, "no_healthy_candidates",
                "All routing policy candidates are currently unavailable",
                "runledger_error", null, true, 1L));
    }

    // -----------------------------------------------------------------------
    // 4. Active Attempt state transitions & lease renewal (checked row-count)
    // -----------------------------------------------------------------------

    /**
     * Sweeper-only CAS recovery for an expired {@code reserved} Attempt (P1-1, ADR-0005).
     * Re-verifies {@code state = 'reserved'} AND {@code lease_expires_at < leaseCutoff} inside
     * the locked transaction ({@code FOR UPDATE SKIP LOCKED}) so a live controller that renewed
     * its lease or advanced to {@code dispatching} can never be wrongly released.
     */
    public boolean sweepReleaseExpiredReservedAttempt(
            UUID runId, UUID stepId, UUID attemptId, Instant leaseCutoff) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            Optional<AttemptLeaseRow> opt = lockAttemptForUpdateSkipLocked(attemptId);
            if (opt.isEmpty()) {
                return false;
            }
            AttemptLeaseRow attempt = opt.get();
            if (!"reserved".equals(attempt.state())
                    || attempt.leaseExpiresAt() == null
                    || !attempt.leaseExpiresAt().isBefore(leaseCutoff)) {
                return false;
            }
            releaseAttemptReservationInTx(run, stepId, attempt.toAttemptRow(), "crash_before_dispatch", null);
            finalizeStepStateInTx(stepId, true);
            return true;
        })));
    }

    /**
     * Sweeper-only CAS recovery for an expired dispatched Attempt ({@code dispatching/prelude/streaming},
     * P1-1, ADR-0005). Re-verifies active dispatched state AND {@code lease_expires_at < leaseCutoff}
     * inside the locked transaction ({@code FOR UPDATE SKIP LOCKED}) so a live streaming request that
     * renewed its lease is never falsely transitioned to {@code unknown_hold}.
     */
    public boolean sweepMarkExpiredActiveAttemptUnknown(
            UUID runId, UUID stepId, UUID attemptId, Instant leaseCutoff, long resolveGraceSeconds) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            Optional<AttemptLeaseRow> opt = lockAttemptForUpdateSkipLocked(attemptId);
            if (opt.isEmpty()) {
                return false;
            }
            AttemptLeaseRow attempt = opt.get();
            boolean dispatchedActive = "dispatching".equals(attempt.state())
                    || "prelude".equals(attempt.state())
                    || "streaming".equals(attempt.state());
            if (!dispatchedActive
                    || attempt.leaseExpiresAt() == null
                    || !attempt.leaseExpiresAt().isBefore(leaseCutoff)) {
                return false;
            }
            Instant now = Instant.now();
            Instant base = attempt.deadlineAt().isAfter(now) ? attempt.deadlineAt() : now;
            Instant resolveAfter = base.plusSeconds(resolveGraceSeconds);
            markAttemptUnknownHoldInTx(run, stepId, attempt.toAttemptRow(), resolveAfter, "lease_expired_crash");
            finalizeStepIfNoActiveAttemptsInTx(stepId);
            return true;
        })));
    }

    /**
     * Sweeper-only CAS resolution for a due {@code unknown_hold} Attempt ({@code resolve_after <= now()}
     * checked under {@code FOR UPDATE SKIP LOCKED}).
     */
    public boolean sweepResolveDueUnknown(UUID runId, UUID stepId, UUID attemptId) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            Optional<Long> held = jdbc.sql("""
                    SELECT reserved_micros
                    FROM attempts
                    WHERE id = :attemptId
                      AND state = 'unknown_hold'
                      AND resolve_after <= now()
                    FOR UPDATE SKIP LOCKED
                    """)
                    .param("attemptId", attemptId)
                    .query(Long.class)
                    .optional();
            if (held.isEmpty()) {
                return false;
            }
            return resolveUnknownLockedInTx(run, stepId, attemptId);
        })));
    }

    /**
     * Reconciles an orphan {@code steps.state = 'in_progress'} row that has zero active attempts
     * (P1-2, docs/02 §6.3.2): guarantees a Step can never stay stuck in {@code in_progress} after
     * a crash between Attempt transitions.
     */
    public boolean reconcileOrphanInProgressStep(UUID runId, UUID stepId) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            lockRunForUpdate(runId);
            Optional<String> stepState = jdbc.sql("""
                    SELECT state FROM steps WHERE id = :stepId FOR UPDATE SKIP LOCKED
                    """)
                    .param("stepId", stepId)
                    .query(String.class)
                    .optional();
            if (stepState.isEmpty() || !"in_progress".equals(stepState.get())) {
                return false;
            }
            int activeAttempts = jdbc.sql("""
                    SELECT COUNT(*) FROM attempts
                    WHERE step_id = :stepId
                      AND state IN ('reserved', 'dispatching', 'prelude', 'streaming')
                    """)
                    .param("stepId", stepId)
                    .query(Integer.class)
                    .single();
            if (activeAttempts > 0) {
                return false;
            }
            int succeededAttempts = jdbc.sql("""
                    SELECT COUNT(*) FROM attempts
                    WHERE step_id = :stepId AND state = 'succeeded'
                    """)
                    .param("stepId", stepId)
                    .query(Integer.class)
                    .single();
            if (succeededAttempts > 0) {
                jdbc.sql("UPDATE steps SET state = 'succeeded', updated_at = now(), completed_at = now() WHERE id = :id")
                        .param("id", stepId)
                        .update();
                return true;
            }
            int ambiguousAttempts = jdbc.sql("""
                    SELECT COUNT(*) FROM attempts
                    WHERE step_id = :stepId AND state IN ('unknown_hold', 'unknown_charged')
                    """)
                    .param("stepId", stepId)
                    .query(Integer.class)
                    .single();
            Optional<String> lastStateAndClass = jdbc.sql("""
                    SELECT state || ':' || COALESCE(error_class, '')
                    FROM attempts
                    WHERE step_id = :stepId
                    ORDER BY attempt_no DESC
                    LIMIT 1
                    """)
                    .param("stepId", stepId)
                    .query(String.class)
                    .optional();
            boolean lastWasRetryablePreCommit = lastStateAndClass.map(s ->
                    s.equals("failed_pre_commit:upstream_429")
                            || s.equals("failed_pre_commit:connect_failed")
                            || s.equals("failed_pre_commit:crash_before_dispatch"))
                    .orElse(false);
            if (ambiguousAttempts == 0 && lastWasRetryablePreCommit) {
                jdbc.sql("UPDATE steps SET state = 'retryable_failed', updated_at = now(), completed_at = NULL WHERE id = :id")
                        .param("id", stepId)
                        .update();
            } else {
                jdbc.sql("UPDATE steps SET state = 'failed', updated_at = now(), completed_at = now() WHERE id = :id")
                        .param("id", stepId)
                        .update();
            }
            return true;
        })));
    }

    public boolean markDispatching(UUID attemptId) {
        Instant nextLease = Instant.now().plusSeconds(props.getLease().getTtlSeconds());
        int updated = jdbc.sql("""
                UPDATE attempts
                SET state = 'dispatching', lease_expires_at = :leaseExpires
                WHERE id = :id AND state = 'reserved' AND lease_owner = :owner
                """)
                .param("id", attemptId)
                .param("leaseExpires", Timestamp.from(nextLease))
                .param("owner", props.getLease().getOwnerId())
                .update();
        return updated == 1;
    }

    /**
     * Run-aware pre-dispatch transition serialized with {@code cancelRun} / {@code markRunExpired}
     * via the Run row lock (P2-2). If the Run was cancelled or expired between admission and
     * dispatch, releases the {@code reserved} Attempt cleanly without contacting upstream!
     */
    public DispatchResult markDispatchingChecked(UUID runId, UUID stepId, UUID attemptId) {
        return executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            AttemptRow attempt = lockAttemptForUpdate(attemptId);
            if (!"reserved".equals(attempt.state())) {
                return DispatchResult.NOT_DISPATCHABLE;
            }
            Instant now = Instant.now();
            if (!"active".equals(run.state())) {
                releaseAttemptReservationInTx(run, stepId, attempt, "run_not_active_pre_dispatch", null);
                finalizeStepStateInTx(stepId, false);
                return "cancelled".equals(run.state()) ? DispatchResult.RUN_CANCELLED : DispatchResult.RUN_EXPIRED;
            }
            if (!run.deadlineAt().isAfter(now)) {
                releaseAttemptReservationInTx(run, stepId, attempt, "run_expired_pre_dispatch", null);
                finalizeStepStateInTx(stepId, false);
                return DispatchResult.RUN_EXPIRED;
            }
            Instant nextLease = now.plusSeconds(props.getLease().getTtlSeconds());
            int updated = jdbc.sql("""
                    UPDATE attempts
                    SET state = 'dispatching', lease_expires_at = :leaseExpires
                    WHERE id = :id AND state = 'reserved' AND lease_owner = :owner
                    """)
                    .param("id", attemptId)
                    .param("leaseExpires", Timestamp.from(nextLease))
                    .param("owner", props.getLease().getOwnerId())
                    .update();
            return updated == 1 ? DispatchResult.DISPATCHING : DispatchResult.NOT_DISPATCHABLE;
        }));
    }

    public boolean markPrelude(UUID attemptId) {
        Instant nextLease = Instant.now().plusSeconds(props.getLease().getTtlSeconds());
        int updated = jdbc.sql("""
                UPDATE attempts
                SET state = 'prelude', lease_expires_at = :leaseExpires
                WHERE id = :id AND state = 'dispatching' AND lease_owner = :owner
                """)
                .param("id", attemptId)
                .param("leaseExpires", Timestamp.from(nextLease))
                .param("owner", props.getLease().getOwnerId())
                .update();
        return updated == 1;
    }

    public boolean markStreaming(UUID attemptId) {
        Instant nextLease = Instant.now().plusSeconds(props.getLease().getTtlSeconds());
        int updated = jdbc.sql("""
                UPDATE attempts
                SET state = 'streaming',
                    first_semantic_at = COALESCE(first_semantic_at, now()),
                    lease_expires_at = :leaseExpires
                WHERE id = :id AND state IN ('dispatching', 'prelude') AND lease_owner = :owner
                """)
                .param("id", attemptId)
                .param("leaseExpires", Timestamp.from(nextLease))
                .param("owner", props.getLease().getOwnerId())
                .update();
        return updated == 1;
    }

    public boolean renewLease(UUID attemptId) {
        Instant nextLease = Instant.now().plusSeconds(props.getLease().getTtlSeconds());
        int updated = jdbc.sql("""
                UPDATE attempts
                SET lease_expires_at = :leaseExpires
                WHERE id = :id
                  AND state IN ('reserved', 'dispatching', 'prelude', 'streaming')
                  AND lease_owner = :owner
                """)
                .param("id", attemptId)
                .param("leaseExpires", Timestamp.from(nextLease))
                .param("owner", props.getLease().getOwnerId())
                .update();
        return updated == 1;
    }

    // -----------------------------------------------------------------------
    // 5. Settlement & unknown lifecycle (ADR-0001, ADR-0005, ADR-0008)
    // -----------------------------------------------------------------------

    public SettlementResult settleSuccess(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            CanonicalUsage usage,
            Map<String, Object> rawUsage,
            List<AssembledToolCall> toolCalls) {
        return settleSuccess(runId, stepId, attemptId, usage, rawUsage, toolCalls, null, null);
    }

    /**
     * Atomically settles a succeeded Attempt, evaluates Loop Guard, and (for non-streaming
     * fallback routes when {@code fallbackRoute != null}) conditionally switches
     * {@code runs.pinned_route_id} in the SAME transaction ONLY after complete usage is confirmed (P2-1).
     */
    public SettlementResult settleSuccess(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            CanonicalUsage usage,
            Map<String, Object> rawUsage,
            List<AssembledToolCall> toolCalls,
            UUID expectedOldPinRouteId,
            RouteSnapshot fallbackRoute) {
        return executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            AttemptRow attempt = lockAttemptForUpdate(attemptId);
            if (!isActiveAttemptState(attempt.state())) {
                return new SettlementResult(false, 0, 0, 0,
                        run.loopSuspectedAt() != null, run.loopBlockedAt() != null);
            }

            if (fallbackRoute != null) {
                applyConditionalPinSwitchInTx(run, stepId, attemptId, expectedOldPinRouteId, fallbackRoute);
            }

            RouteSnapshot route = controlPlane.getRouteSnapshot(attempt.routeId());
            CostBreakdown cost = PricingEngine.calculateActualCost(usage, route.priceBook());
            long actual = cost.totalCostMicros();
            long reserved = attempt.reservedMicros();
            long overshoot = Math.max(0L, actual - reserved);

            for (UUID accountId : boundAccountIdsInOrder(run)) {
                jdbc.sql("""
                        UPDATE budget_accounts
                        SET reserved_micros = reserved_micros - :reserved,
                            spent_micros = spent_micros + :actual,
                            version = version + 1
                        WHERE id = :accountId
                        """)
                        .param("reserved", reserved)
                        .param("actual", actual)
                        .param("accountId", accountId)
                        .update();

                insertLedgerEntry(accountId, runId, stepId, attemptId,
                        "release", reserved, "release:" + attemptId, Map.of("reason", "actual_usage"));
                insertLedgerEntry(accountId, runId, stepId, attemptId,
                        "charge", actual, "charge:" + attemptId,
                        overshoot > 0 ? Map.of("overshoot_micros", overshoot) : Map.of());
            }

            String usageJson = rawUsage != null ? CanonicalJson.write(rawUsage) : CanonicalJson.write(usage);
            jdbc.sql("""
                    UPDATE attempts
                    SET state = 'succeeded',
                        usage = CAST(:usage AS jsonb),
                        cost_micros = :cost,
                        overshoot_micros = :overshoot,
                        estimated = false,
                        settlement_reason = 'actual_usage',
                        lease_expires_at = NULL,
                        finished_at = now()
                    WHERE id = :attemptId
                    """)
                    .param("usage", usageJson)
                    .param("cost", actual)
                    .param("overshoot", overshoot)
                    .param("attemptId", attemptId)
                    .update();

            jdbc.sql("""
                    UPDATE steps
                    SET state = 'succeeded', updated_at = now(), completed_at = now()
                    WHERE id = :stepId
                    """)
                    .param("stepId", stepId)
                    .update();

            if (overshoot > 0) {
                insertRunEvent(runId, stepId, attemptId, "budget_overshoot",
                        Map.of("reserved_micros", reserved, "actual_micros", actual, "overshoot_micros", overshoot));
                long overshootVal = overshoot;
                afterCommit(() -> metrics.recordOvershoot(overshootVal));
            }

            // FR-18 Loop Guard evaluation inside settlement TX while holding Run row lock (ADR-0008).
            LoopEvalResult loop = evaluateLoopGuard(run, stepId, toolCalls);
            boolean newlyBlocked = loop.blocked() && run.loopBlockedAt() == null;
            boolean newlySuspected = loop.suspected() && run.loopSuspectedAt() == null;
            afterCommit(() -> {
                metrics.recordSettlement("actual_usage");
                if (newlyBlocked) {
                    metrics.recordLoopGuard("block");
                } else if (newlySuspected) {
                    metrics.recordLoopGuard("warn");
                }
            });

            return new SettlementResult(true, actual, overshoot, cost.cacheSavedMicros(),
                    loop.suspected(), loop.blocked());
        }));
    }

    public boolean settlePreCommitRelease(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            boolean retryable,
            String errorClass,
            Integer upstreamStatus) {
        return settlePreCommitRelease(runId, stepId, attemptId, retryable, errorClass, upstreamStatus, true);
    }

    /**
     * Releases full reservation for definite-not-billed pre-commit failure (429 / connection refused / 4xx).
     * When {@code finalizeStep} is {@code false}, keeps {@code steps.state = 'in_progress'} so the
     * failover loop can immediately admit the next candidate Attempt.
     */
    public boolean settlePreCommitRelease(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            boolean retryable,
            String errorClass,
            Integer upstreamStatus,
            boolean finalizeStep) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            AttemptRow attempt = lockAttemptForUpdate(attemptId);
            if (!isActiveAttemptState(attempt.state())) {
                return false;
            }
            releaseAttemptReservationInTx(run, stepId, attempt, errorClass, upstreamStatus);
            if (finalizeStep) {
                finalizeStepStateInTx(stepId, retryable);
            }
            return true;
        })));
    }

    private void releaseAttemptReservationInTx(
            RunRow run, UUID stepId, AttemptRow attempt, String errorClass, Integer upstreamStatus) {
        long reserved = attempt.reservedMicros();
        for (UUID accountId : boundAccountIdsInOrder(run)) {
            jdbc.sql("""
                    UPDATE budget_accounts
                    SET reserved_micros = reserved_micros - :reserved,
                        version = version + 1
                    WHERE id = :accountId
                    """)
                    .param("reserved", reserved)
                    .param("accountId", accountId)
                    .update();
            insertLedgerEntry(accountId, run.id(), stepId, attempt.id(),
                    "release", reserved, "release:" + attempt.id(),
                    Map.of("reason", "pre_commit_release", "error_class", errorClass));
        }

        jdbc.sql("""
                UPDATE attempts
                SET state = 'failed_pre_commit',
                    cost_micros = 0,
                    error_class = :errorClass,
                    upstream_status = :upstreamStatus,
                    lease_expires_at = NULL,
                    finished_at = now()
                WHERE id = :attemptId
                """)
                .param("errorClass", errorClass)
                .param("upstreamStatus", upstreamStatus)
                .param("attemptId", attempt.id())
                .update();
        afterCommit(() -> metrics.recordSettlement("pre_commit_release"));
    }

    private void finalizeStepStateInTx(UUID stepId, boolean retryable) {
        int priorAmbiguous = jdbc.sql("""
                SELECT COUNT(*) FROM attempts
                WHERE step_id = :stepId AND state IN ('unknown_hold', 'unknown_charged')
                """)
                .param("stepId", stepId)
                .query(Integer.class)
                .single();
        boolean canRetry = retryable && priorAmbiguous == 0;
        if (canRetry) {
            jdbc.sql("""
                    UPDATE steps
                    SET state = 'retryable_failed', updated_at = now(), completed_at = NULL
                    WHERE id = :stepId
                    """)
                    .param("stepId", stepId)
                    .update();
        } else {
            jdbc.sql("""
                    UPDATE steps
                    SET state = 'failed', updated_at = now(), completed_at = now()
                    WHERE id = :stepId
                    """)
                    .param("stepId", stepId)
                    .update();
        }
    }

    /**
     * Conservative provisional settlement when committed stream ends without a complete terminal
     * usage contract (ADR-0005): charges full reserved amount, releasing zero budget.
     */
    public SettlementResult settleIncompleteUsage(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            String attemptFinalState,
            String stepFinalState,
            String errorClass) {
        return executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            AttemptRow attempt = lockAttemptForUpdate(attemptId);
            if (!isActiveAttemptState(attempt.state())) {
                return new SettlementResult(false, 0, 0, 0,
                        run.loopSuspectedAt() != null, run.loopBlockedAt() != null);
            }
            long reserved = attempt.reservedMicros();
            for (UUID accountId : boundAccountIdsInOrder(run)) {
                jdbc.sql("""
                        UPDATE budget_accounts
                        SET reserved_micros = reserved_micros - :reserved,
                            spent_micros = spent_micros + :reserved,
                            version = version + 1
                        WHERE id = :accountId
                        """)
                        .param("reserved", reserved)
                        .param("accountId", accountId)
                        .update();
                insertLedgerEntry(accountId, runId, stepId, attemptId,
                        "release", reserved, "release:" + attemptId,
                        Map.of("reason", "incomplete_usage"));
                insertLedgerEntry(accountId, runId, stepId, attemptId,
                        "charge", reserved, "charge:" + attemptId,
                        Map.of("reason", "incomplete_usage", "estimated", true));
            }

            jdbc.sql("""
                    UPDATE attempts
                    SET state = :attemptState,
                        cost_micros = :reserved,
                        estimated = true,
                        settlement_reason = 'incomplete_usage',
                        error_class = :errorClass,
                        lease_expires_at = NULL,
                        finished_at = now()
                    WHERE id = :attemptId
                    """)
                    .param("attemptState", attemptFinalState)
                    .param("reserved", reserved)
                    .param("errorClass", errorClass)
                    .param("attemptId", attemptId)
                    .update();

            jdbc.sql("""
                    UPDATE steps
                    SET state = :stepState, updated_at = now(), completed_at = now()
                    WHERE id = :stepId
                    """)
                    .param("stepState", stepFinalState)
                    .param("stepId", stepId)
                    .update();

            afterCommit(() -> metrics.recordSettlement("incomplete_usage"));
            return new SettlementResult(true, reserved, 0, 0,
                    run.loopSuspectedAt() != null, run.loopBlockedAt() != null);
        }));
    }

    /**
     * Moves an active Attempt into {@code unknown_hold} when outcome is ambiguous or lease expired
     * (ADR-0005). Moves {@code reserved -> unknown_held} via a single {@code unknown_hold} ledger
     * entry per bound account without releasing any budget.
     */
    public boolean markUnknownHold(
            UUID runId,
            UUID stepId,
            UUID attemptId,
            Instant resolveAfter,
            String errorClass,
            boolean markStepFailedIfNoActive) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            AttemptRow attempt = lockAttemptForUpdate(attemptId);
            if (!isActiveAttemptState(attempt.state())) {
                return false;
            }
            markAttemptUnknownHoldInTx(run, stepId, attempt, resolveAfter, errorClass);
            if (markStepFailedIfNoActive) {
                finalizeStepIfNoActiveAttemptsInTx(stepId);
            }
            return true;
        })));
    }

    private void markAttemptUnknownHoldInTx(
            RunRow run, UUID stepId, AttemptRow attempt, Instant resolveAfter, String errorClass) {
        long reserved = attempt.reservedMicros();
        for (UUID accountId : boundAccountIdsInOrder(run)) {
            jdbc.sql("""
                    UPDATE budget_accounts
                    SET reserved_micros = reserved_micros - :reserved,
                        unknown_held_micros = unknown_held_micros + :reserved,
                        version = version + 1
                    WHERE id = :accountId
                    """)
                    .param("reserved", reserved)
                    .param("accountId", accountId)
                    .update();
            insertLedgerEntry(accountId, run.id(), stepId, attempt.id(),
                    "unknown_hold", reserved, "unknown_hold:" + attempt.id(),
                    Map.of("error_class", errorClass));
        }

        jdbc.sql("""
                UPDATE attempts
                SET state = 'unknown_hold',
                    resolve_after = :resolveAfter,
                    error_class = :errorClass,
                    lease_expires_at = NULL
                WHERE id = :attemptId
                """)
                .param("resolveAfter", Timestamp.from(resolveAfter))
                .param("errorClass", errorClass)
                .param("attemptId", attempt.id())
                .update();
        afterCommit(() -> metrics.recordSettlement("unknown_hold"));
    }

    private void finalizeStepIfNoActiveAttemptsInTx(UUID stepId) {
        int activeOthers = jdbc.sql("""
                SELECT COUNT(*) FROM attempts
                WHERE step_id = :stepId
                  AND state IN ('reserved', 'dispatching', 'prelude', 'streaming')
                """)
                .param("stepId", stepId)
                .query(Integer.class)
                .single();
        if (activeOthers == 0) {
            jdbc.sql("""
                    UPDATE steps
                    SET state = 'failed', updated_at = now(), completed_at = now()
                    WHERE id = :stepId AND state = 'in_progress'
                    """)
                    .param("stepId", stepId)
                    .update();
        }
    }

    /**
     * Idempotent {@code resolve_unknown} transition (ADR-0005): charges full held amount to
     * {@code spent_micros}. Mutually exclusive with normal settlement via {@code attempts.state} CAS.
     */
    public boolean resolveUnknown(UUID runId, UUID stepId, UUID attemptId) {
        return Boolean.TRUE.equals(executeWithDeadlockRetry(() -> tx.execute(status -> {
            RunRow run = lockRunForUpdate(runId);
            lockStepForUpdate(stepId);
            return resolveUnknownLockedInTx(run, stepId, attemptId);
        })));
    }

    private boolean resolveUnknownLockedInTx(RunRow run, UUID stepId, UUID attemptId) {
        Optional<Long> held = jdbc.sql("""
                UPDATE attempts
                SET state = 'unknown_charged',
                    cost_micros = reserved_micros,
                    estimated = true,
                    settlement_reason = 'unknown_outcome',
                    lease_expires_at = NULL,
                    finished_at = now()
                WHERE id = :attemptId AND state = 'unknown_hold'
                RETURNING reserved_micros
                """)
                .param("attemptId", attemptId)
                .query(Long.class)
                .optional();

        if (held.isEmpty()) {
            return false; // Already resolved or settled — strictly idempotent no-op.
        }
        long r = held.get();
        for (UUID accountId : boundAccountIdsInOrder(run)) {
            jdbc.sql("""
                    UPDATE budget_accounts
                    SET unknown_held_micros = unknown_held_micros - :r,
                        spent_micros = spent_micros + :r,
                        version = version + 1
                    WHERE id = :accountId
                    """)
                    .param("r", r)
                    .param("accountId", accountId)
                    .update();
            insertLedgerEntry(accountId, run.id(), stepId, attemptId,
                    "unknown_charge", r, "unknown_charge:" + attemptId,
                    Map.of("reason", "unknown_outcome"));
        }

        finalizeStepIfNoActiveAttemptsInTx(stepId);
        afterCommit(() -> metrics.recordSettlement("unknown_charged"));
        return true;
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    private ReservationOutcome reserveBoundAccounts(
            RunRow run,
            PolicySnapshot policy,
            RouteSnapshot route,
            int inTokensBound,
            int requestedOut) {
        List<AccountBinding> bindings = boundAccountsInOrder(run);

        if (!policy.allowOutputClamp()) {
            ReserveBreakdown reserve = PricingEngine.calculateReserve(inTokensBound, requestedOut, route.priceBook());
            long r = reserve.totalReserveMicros();
            long runRemainingAfter = 0L;

            for (AccountBinding binding : bindings) {
                Optional<Long> remaining = jdbc.sql("""
                        UPDATE budget_accounts
                        SET reserved_micros = reserved_micros + :r,
                            version = version + 1
                        WHERE id = :accountId
                          AND limit_micros IS NOT NULL
                          AND spent_micros + reserved_micros + unknown_held_micros + :r <= limit_micros
                        RETURNING limit_micros - (spent_micros + reserved_micros + unknown_held_micros)
                        """)
                        .param("r", r)
                        .param("accountId", binding.accountId())
                        .query(Long.class)
                        .optional();
                if (remaining.isEmpty()) {
                    throw budgetExceeded(binding, r, reserve);
                }
                if ("run".equals(binding.scopeType())) {
                    runRemainingAfter = remaining.get();
                }
            }
            return new ReservationOutcome(requestedOut, false, reserve, runRemainingAfter);
        }

        // Opt-in allow_output_clamp path (ADR-0010): lock bound accounts in exact order,
        // compute minimum headroom across all tiers, clamp output if needed, then update.
        long minHeadroom = Long.MAX_VALUE;
        AccountBinding limitingBinding = bindings.getLast();
        long runHeadroomBefore = 0L;

        for (AccountBinding binding : bindings) {
            AccountBalance bal = jdbc.sql("""
                    SELECT limit_micros, spent_micros, reserved_micros, unknown_held_micros
                    FROM budget_accounts
                    WHERE id = :accountId
                    FOR UPDATE
                    """)
                    .param("accountId", binding.accountId())
                    .query((rs, rowNum) -> new AccountBalance(
                            rs.getLong("limit_micros"),
                            rs.getLong("spent_micros"),
                            rs.getLong("reserved_micros"),
                            rs.getLong("unknown_held_micros")))
                    .single();
            long headroom = bal.headroom();
            if (headroom < minHeadroom) {
                minHeadroom = headroom;
                limitingBinding = binding;
            }
            if ("run".equals(binding.scopeType())) {
                runHeadroomBefore = headroom;
            }
        }

        int minOut = Math.min(policy.minOutputTokens(), requestedOut);
        int effectiveOut = PricingEngine.maxAffordableOutputTokens(
                inTokensBound, requestedOut, minOut, Math.max(0L, minHeadroom), route.priceBook());
        if (effectiveOut < 0) {
            ReserveBreakdown fullReserve = PricingEngine.calculateReserve(
                    inTokensBound, requestedOut, route.priceBook());
            throw budgetExceededWithRemaining(limitingBinding, fullReserve.totalReserveMicros(),
                    Math.max(0L, minHeadroom), fullReserve);
        }

        boolean clamped = effectiveOut < requestedOut;
        ReserveBreakdown finalReserve = PricingEngine.calculateReserve(
                inTokensBound, effectiveOut, route.priceBook());
        long r = finalReserve.totalReserveMicros();

        for (AccountBinding binding : bindings) {
            jdbc.sql("""
                    UPDATE budget_accounts
                    SET reserved_micros = reserved_micros + :r,
                        version = version + 1
                    WHERE id = :accountId
                    """)
                    .param("r", r)
                    .param("accountId", binding.accountId())
                    .update();
        }
        return new ReservationOutcome(effectiveOut, clamped, finalReserve, runHeadroomBefore - r);
    }

    private void insertAttemptAndReserveLedger(
            RunRow run,
            UUID stepId,
            UUID attemptId,
            int attemptNo,
            RouteSnapshot route,
            int inTokensBound,
            int requestedOut,
            int effectiveOut,
            long reserveMicros,
            Instant attemptDeadline,
            Instant leaseExpiresAt) {
        jdbc.sql("""
                INSERT INTO attempts (
                    id, step_id, run_id, attempt_no, route_id, cache_domain, price_book_id,
                    state, reserved_micros, in_tokens_bound, max_output_tokens,
                    requested_max_output_tokens, effective_max_output_tokens,
                    deadline_at, lease_owner, lease_expires_at
                ) VALUES (
                    :id, :stepId, :runId, :attemptNo, :routeId, :cacheDomain, :priceBookId,
                    'reserved', :reserved, :inBound, :effectiveOut,
                    :requestedOut, :effectiveOut,
                    :deadlineAt, :leaseOwner, :leaseExpiresAt
                )
                """)
                .param("id", attemptId)
                .param("stepId", stepId)
                .param("runId", run.id())
                .param("attemptNo", attemptNo)
                .param("routeId", route.id())
                .param("cacheDomain", route.cacheDomain())
                .param("priceBookId", route.priceBook().id())
                .param("reserved", reserveMicros)
                .param("inBound", inTokensBound)
                .param("requestedOut", requestedOut)
                .param("effectiveOut", effectiveOut)
                .param("deadlineAt", Timestamp.from(attemptDeadline))
                .param("leaseOwner", props.getLease().getOwnerId())
                .param("leaseExpiresAt", Timestamp.from(leaseExpiresAt))
                .update();

        for (UUID accountId : boundAccountIdsInOrder(run)) {
            insertLedgerEntry(accountId, run.id(), stepId, attemptId,
                    "reserve", reserveMicros, "reserve:" + attemptId,
                    Map.of("in_tokens_bound", inTokensBound, "effective_max_output_tokens", effectiveOut));
        }
    }

    private LoopEvalResult evaluateLoopGuard(RunRow run, UUID stepId, List<AssembledToolCall> toolCalls) {
        if (toolCalls == null || toolCalls.isEmpty()) {
            return new LoopEvalResult(run.loopSuspectedAt() != null, run.loopBlockedAt() != null);
        }
        List<byte[]> newFingerprints = new ArrayList<>(toolCalls.size());
        for (int i = 0; i < toolCalls.size(); i++) {
            AssembledToolCall tc = toolCalls.get(i);
            byte[] fp = crypto.toolCallFingerprint(tc.name(), tc.arguments());
            newFingerprints.add(fp);
            jdbc.sql("""
                    INSERT INTO run_tool_fingerprints (run_id, step_id, call_index, fingerprint)
                    VALUES (:runId, :stepId, :callIndex, :fp)
                    ON CONFLICT (step_id, call_index) DO NOTHING
                    """)
                    .param("runId", run.id())
                    .param("stepId", stepId)
                    .param("callIndex", i)
                    .param("fp", fp)
                    .update();
        }

        if ("off".equals(run.loopGuardMode())) {
            return new LoopEvalResult(run.loopSuspectedAt() != null, run.loopBlockedAt() != null);
        }

        List<byte[]> recent = jdbc.sql("""
                SELECT fingerprint
                FROM run_tool_fingerprints
                WHERE run_id = :runId
                ORDER BY id DESC
                LIMIT :window
                """)
                .param("runId", run.id())
                .param("window", run.loopGuardWindow())
                .query((rs, rowNum) -> rs.getBytes("fingerprint"))
                .list();

        int maxRepeat = 0;
        String triggeredToolName = null;
        for (int i = 0; i < newFingerprints.size(); i++) {
            byte[] candidate = newFingerprints.get(i);
            int count = 0;
            for (byte[] seen : recent) {
                if (Arrays.equals(candidate, seen)) {
                    count++;
                }
            }
            if (count > maxRepeat) {
                maxRepeat = count;
                triggeredToolName = toolCalls.get(i).name();
            }
        }

        boolean suspected = run.loopSuspectedAt() != null;
        boolean blocked = run.loopBlockedAt() != null;
        if (maxRepeat >= run.loopGuardThreshold()) {
            suspected = true;
            if ("block".equals(run.loopGuardMode())) {
                blocked = true;
                jdbc.sql("""
                        UPDATE runs
                        SET loop_suspected_at = COALESCE(loop_suspected_at, now()),
                            loop_blocked_at = COALESCE(loop_blocked_at, now())
                        WHERE id = :runId
                        """)
                        .param("runId", run.id())
                        .update();
                insertRunEvent(run.id(), stepId, null, "loop_suspected",
                        Map.of("count", maxRepeat, "window", run.loopGuardWindow(),
                                "tool_name", triggeredToolName == null ? "" : triggeredToolName));
                insertRunEvent(run.id(), stepId, null, "loop_blocked",
                        Map.of("count", maxRepeat, "window", run.loopGuardWindow(),
                                "tool_name", triggeredToolName == null ? "" : triggeredToolName));
            } else {
                jdbc.sql("""
                        UPDATE runs
                        SET loop_suspected_at = COALESCE(loop_suspected_at, now())
                        WHERE id = :runId
                        """)
                        .param("runId", run.id())
                        .update();
                insertRunEvent(run.id(), stepId, null, "loop_suspected",
                        Map.of("count", maxRepeat, "window", run.loopGuardWindow(),
                                "tool_name", triggeredToolName == null ? "" : triggeredToolName));
            }
        }
        return new LoopEvalResult(suspected, blocked);
    }

    private String buildLoopWarnSignal(RunRow run) {
        if (!"warn".equals(run.loopGuardMode()) || run.loopSuspectedAt() == null) {
            return null;
        }
        List<byte[]> recent = jdbc.sql("""
                SELECT fingerprint
                FROM run_tool_fingerprints
                WHERE run_id = :runId
                ORDER BY id DESC
                LIMIT :window
                """)
                .param("runId", run.id())
                .param("window", run.loopGuardWindow())
                .query((rs, rowNum) -> rs.getBytes("fingerprint"))
                .list();
        if (recent.isEmpty()) {
            return null;
        }
        byte[] latest = recent.getFirst();
        int count = 0;
        for (byte[] seen : recent) {
            if (Arrays.equals(latest, seen)) {
                count++;
            }
        }
        return "repeated_tool_call; count=" + count + "; window=" + run.loopGuardWindow();
    }

    private void checkRunAdmissible(RunRow run, Instant now, boolean checkStepCap) {
        if (!"active".equals(run.state())) {
            throw new LedgerException(ApiError.terminalConflict(
                    "run_not_active", "Run is not active (state=" + run.state() + ")"));
        }
        if (!run.deadlineAt().isAfter(now)) {
            throw new LedgerException(ApiError.terminalConflict(
                    "run_expired", "Run deadline has passed"));
        }
        if (run.idleExpiresAt() != null && !run.idleExpiresAt().isAfter(now)) {
            int activeOrUnknown = jdbc.sql("""
                    SELECT COUNT(*) FROM attempts
                    WHERE run_id = :runId
                      AND state IN ('reserved', 'dispatching', 'prelude', 'streaming', 'unknown_hold')
                    """)
                    .param("runId", run.id())
                    .query(Integer.class)
                    .single();
            if (activeOrUnknown == 0) {
                throw new LedgerException(ApiError.terminalConflict(
                        "run_expired", "Run idle TTL has passed"));
            }
        }
        if (run.loopBlockedAt() != null) {
            throw new LedgerException(ApiError.terminalConflict(
                    "run_loop_detected",
                    "Run blocked by Loop Guard after repeated identical tool calls (window="
                            + run.loopGuardWindow() + ", threshold=" + run.loopGuardThreshold() + ")"));
        }
        if (checkStepCap && run.stepsAdmitted() >= run.maxSteps()) {
            throw new LedgerException(ApiError.terminalConflict(
                    "max_steps_exceeded",
                    "Run reached max_steps (" + run.maxSteps() + ")"));
        }
    }

    private LedgerException budgetExceeded(AccountBinding binding, long needed, ReserveBreakdown reserve) {
        long remaining = jdbc.sql("""
                SELECT GREATEST(0, limit_micros - (spent_micros + reserved_micros + unknown_held_micros))
                FROM budget_accounts WHERE id = :id
                """)
                .param("id", binding.accountId())
                .query(Long.class)
                .single();
        return budgetExceededWithRemaining(binding, needed, remaining, reserve);
    }

    private LedgerException budgetExceededWithRemaining(
            AccountBinding binding, long needed, long remaining, ReserveBreakdown reserve) {
        String code = binding.scopeType() + "_budget_exceeded";
        String msg = binding.scopeType() + " budget exceeded: need " + needed
                + " micros (in=" + reserve.inputReserveMicros()
                + ", out=" + reserve.outputReserveMicros()
                + "), remaining " + remaining + " micros";
        return new LedgerException(new ApiError(
                402, code, msg, "runledger_error", null, false, null));
    }

    private static void validateAliasMatchesRun(String requestedAlias, String runAlias) {
        if (requestedAlias != null && !requestedAlias.equals(runAlias)) {
            throw new LedgerException(ApiError.terminalConflict(
                    "run_route_pinned",
                    "Run is bound to model alias '" + runAlias + "', cannot request '" + requestedAlias + "'"));
        }
    }

    private static int resolveRequestedOutputTokens(Integer clientMaxOut, PolicySnapshot policy) {
        int out = clientMaxOut != null ? clientMaxOut : policy.defaultMaxOutputTokens();
        if (out > policy.maxOutputTokensCap()) {
            throw new LedgerException(ApiError.invalidRequest(
                    "max_output_tokens_exceeds_policy",
                    "max_tokens",
                    "Requested max output tokens (" + out + ") exceeds policy cap (" + policy.maxOutputTokensCap() + ")"));
        }
        return out;
    }

    private RunHeader loadRunHeader(UUID runId) {
        return jdbc.sql("""
                SELECT id, policy_id, model_alias, pinned_route_id
                FROM runs WHERE id = :runId
                """)
                .param("runId", runId)
                .query((rs, rowNum) -> new RunHeader(
                        rs.getObject("id", UUID.class),
                        rs.getObject("policy_id", UUID.class),
                        rs.getString("model_alias"),
                        rs.getObject("pinned_route_id", UUID.class)))
                .optional()
                .orElseThrow(() -> new LedgerException(new ApiError(
                        404, "run_not_found", "Run not found: " + runId,
                        "invalid_request_error", "X-Run-Id", false, null)));
    }

    private RunRow lockRunForUpdate(UUID runId) {
        return jdbc.sql("""
                SELECT id, tenant_id, project_id, state, policy_id, model_alias,
                       run_account_id, project_account_id, tenant_account_id,
                       pinned_route_id, cache_domain, max_steps, steps_admitted,
                       capture_response, loop_guard_mode, loop_guard_window, loop_guard_threshold,
                       loop_suspected_at, loop_blocked_at, deadline_at, idle_ttl_seconds, idle_expires_at,
                       metadata::text AS metadata_text
                FROM runs
                WHERE id = :runId
                FOR UPDATE
                """)
                .param("runId", runId)
                .query((rs, rowNum) -> new RunRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("tenant_id", UUID.class),
                        rs.getObject("project_id", UUID.class),
                        rs.getString("state"),
                        rs.getObject("policy_id", UUID.class),
                        rs.getString("model_alias"),
                        rs.getObject("run_account_id", UUID.class),
                        rs.getObject("project_account_id", UUID.class),
                        rs.getObject("tenant_account_id", UUID.class),
                        rs.getObject("pinned_route_id", UUID.class),
                        rs.getString("cache_domain"),
                        rs.getInt("max_steps"),
                        rs.getInt("steps_admitted"),
                        rs.getBoolean("capture_response"),
                        rs.getString("loop_guard_mode"),
                        rs.getInt("loop_guard_window"),
                        rs.getInt("loop_guard_threshold"),
                        toInstant(rs.getTimestamp("loop_suspected_at")),
                        toInstant(rs.getTimestamp("loop_blocked_at")),
                        rs.getTimestamp("deadline_at").toInstant(),
                        (Integer) rs.getObject("idle_ttl_seconds"),
                        toInstant(rs.getTimestamp("idle_expires_at")),
                        rs.getString("metadata_text")))
                .optional()
                .orElseThrow(() -> new LedgerException(new ApiError(
                        404, "run_not_found", "Run not found: " + runId,
                        "invalid_request_error", "X-Run-Id", false, null)));
    }

    private void lockStepForUpdate(UUID stepId) {
        jdbc.sql("SELECT id FROM steps WHERE id = :stepId FOR UPDATE")
                .param("stepId", stepId)
                .query(UUID.class)
                .single();
    }

    private AttemptRow lockAttemptForUpdate(UUID attemptId) {
        return jdbc.sql("""
                SELECT id, route_id, state, reserved_micros
                FROM attempts
                WHERE id = :attemptId
                FOR UPDATE
                """)
                .param("attemptId", attemptId)
                .query((rs, rowNum) -> new AttemptRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("route_id", UUID.class),
                        rs.getString("state"),
                        rs.getLong("reserved_micros")))
                .single();
    }

    private Optional<AttemptLeaseRow> lockAttemptForUpdateSkipLocked(UUID attemptId) {
        return jdbc.sql("""
                SELECT id, route_id, state, reserved_micros, lease_expires_at, deadline_at
                FROM attempts
                WHERE id = :attemptId
                FOR UPDATE SKIP LOCKED
                """)
                .param("attemptId", attemptId)
                .query((rs, rowNum) -> new AttemptLeaseRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("route_id", UUID.class),
                        rs.getString("state"),
                        rs.getLong("reserved_micros"),
                        toInstant(rs.getTimestamp("lease_expires_at")),
                        rs.getTimestamp("deadline_at").toInstant()))
                .optional();
    }

    private void insertLedgerEntry(
            UUID accountId,
            UUID runId,
            UUID stepId,
            UUID attemptId,
            String entryType,
            long amountMicros,
            String idempotencyKey,
            Map<String, Object> metadata) {
        jdbc.sql("""
                INSERT INTO ledger_entries (
                    account_id, run_id, step_id, attempt_id,
                    entry_type, amount_micros, idempotency_key, metadata
                ) VALUES (
                    :accountId, :runId, :stepId, :attemptId,
                    :entryType, :amount, :key, CAST(:metadata AS jsonb)
                )
                """)
                .param("accountId", accountId)
                .param("runId", runId)
                .param("stepId", stepId)
                .param("attemptId", attemptId)
                .param("entryType", entryType)
                .param("amount", amountMicros)
                .param("key", idempotencyKey)
                .param("metadata", CanonicalJson.write(metadata))
                .update();
    }

    private void insertRunEvent(UUID runId, UUID stepId, UUID attemptId, String type, Map<String, Object> payload) {
        jdbc.sql("""
                INSERT INTO run_events (run_id, step_id, attempt_id, type, payload)
                VALUES (:runId, :stepId, :attemptId, :type, CAST(:payload AS jsonb))
                """)
                .param("runId", runId)
                .param("stepId", stepId)
                .param("attemptId", attemptId)
                .param("type", type)
                .param("payload", CanonicalJson.write(payload))
                .update();
    }

    private static List<AccountBinding> boundAccountsInOrder(RunRow run) {
        List<AccountBinding> list = new ArrayList<>(3);
        if (run.tenantAccountId() != null) {
            list.add(new AccountBinding("tenant", run.tenantAccountId()));
        }
        if (run.projectAccountId() != null) {
            list.add(new AccountBinding("project", run.projectAccountId()));
        }
        list.add(new AccountBinding("run", run.runAccountId()));
        return list;
    }

    private static List<UUID> boundAccountIdsInOrder(RunRow run) {
        List<UUID> list = new ArrayList<>(3);
        if (run.tenantAccountId() != null) {
            list.add(run.tenantAccountId());
        }
        if (run.projectAccountId() != null) {
            list.add(run.projectAccountId());
        }
        list.add(run.runAccountId());
        return list;
    }

    private static boolean isActiveAttemptState(String state) {
        return "reserved".equals(state)
                || "dispatching".equals(state)
                || "prelude".equals(state)
                || "streaming".equals(state);
    }

    private static boolean detectToolsHashChanged(String metadataJson, String currentHash) {
        if (currentHash == null) {
            return false;
        }
        Map<String, Object> meta = parseMeta(metadataJson);
        String previous = CanonicalJson.string(meta.get("_last_tools_hash"));
        return previous != null && !previous.equals(currentHash);
    }

    private static String updateToolsHashMetadata(String metadataJson, String currentHash) {
        if (currentHash == null) {
            return metadataJson == null ? "{}" : metadataJson;
        }
        Map<String, Object> meta = new LinkedHashMap<>(parseMeta(metadataJson));
        meta.put("_last_tools_hash", currentHash);
        return CanonicalJson.write(meta);
    }

    private static Map<String, Object> parseMeta(String metadataJson) {
        if (metadataJson == null || metadataJson.isBlank()) {
            return Map.of();
        }
        return CanonicalJson.parseObject(metadataJson);
    }

    private static Instant computeRefreshedIdleExpiry(RunRow run, Instant now) {
        Integer ttlSeconds = run.idleTtlSeconds();
        if (ttlSeconds == null || ttlSeconds <= 0) {
            return null;
        }
        return minInstant(now.plusSeconds(ttlSeconds), run.deadlineAt());
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    private static Instant minInstant(Instant a, Instant b) {
        return a.isBefore(b) ? a : b;
    }

    private static void afterCommit(Runnable action) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }

    private <T> T executeWithDeadlockRetry(Supplier<T> action) {
        for (int attempt = 0; ; attempt++) {
            try {
                return action.get();
            } catch (DataAccessException e) {
                if ((isSqlState(e, "40P01") || isSqlState(e, "40001")) && attempt < MAX_DEADLOCK_RETRIES) {
                    continue;
                }
                throw e;
            }
        }
    }

    private static boolean isSqlState(Throwable t, String sqlState) {
        Throwable curr = t;
        while (curr != null) {
            if (curr instanceof SQLException sqlEx && sqlState.equals(sqlEx.getSQLState())) {
                return true;
            }
            curr = curr.getCause();
        }
        return false;
    }

    private record StepRow(UUID id, byte[] requestHmac, String state) {
    }

    private record RunHeader(UUID id, UUID policyId, String modelAlias, UUID pinnedRouteId) {
    }

    private record RunRow(
            UUID id,
            UUID tenantId,
            UUID projectId,
            String state,
            UUID policyId,
            String modelAlias,
            UUID runAccountId,
            UUID projectAccountId,
            UUID tenantAccountId,
            UUID pinnedRouteId,
            String cacheDomain,
            int maxSteps,
            int stepsAdmitted,
            boolean captureResponse,
            String loopGuardMode,
            int loopGuardWindow,
            int loopGuardThreshold,
            Instant loopSuspectedAt,
            Instant loopBlockedAt,
            Instant deadlineAt,
            Integer idleTtlSeconds,
            Instant idleExpiresAt,
            String metadataJson) {
    }

    private record AttemptRow(UUID id, UUID routeId, String state, long reservedMicros) {
    }

    private record AttemptLeaseRow(
            UUID id,
            UUID routeId,
            String state,
            long reservedMicros,
            Instant leaseExpiresAt,
            Instant deadlineAt) {
        AttemptRow toAttemptRow() {
            return new AttemptRow(id, routeId, state, reservedMicros);
        }
    }

    private record AccountBinding(String scopeType, UUID accountId) {
    }

    private record AccountBalance(long limit, long spent, long reserved, long unknownHeld) {
        long headroom() {
            return limit - (spent + reserved + unknownHeld);
        }
    }

    private record ReservationOutcome(
            int effectiveMaxOutputTokens,
            boolean clamped,
            ReserveBreakdown reserve,
            long runRemainingAfterReserveMicros) {
    }

    private record LoopEvalResult(boolean suspected, boolean blocked) {
    }

    private static final class DuplicateStepSignal extends RuntimeException {
    }

    private static final class PinCacheMissSignal extends RuntimeException {
        private final UUID routeId;

        PinCacheMissSignal(UUID routeId) {
            this.routeId = routeId;
        }

        UUID routeId() {
            return routeId;
        }
    }
}
