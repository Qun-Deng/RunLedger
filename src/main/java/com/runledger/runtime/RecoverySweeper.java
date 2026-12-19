package com.runledger.runtime;

import com.runledger.config.RunLedgerProperties;
import com.runledger.ledger.LedgerService;
import com.runledger.observability.RunLedgerMetrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Leader-elected background Recovery Worker / Sweeper (ADR-0005 & ADR-0011, C2).
 *
 * <p>Uses a PostgreSQL session-scoped advisory lock ({@code pg_try_advisory_lock}) held across
 * the entire sweep pass so only one replica sweeps at a time and failover to another replica is
 * automatic if the leader crashes or disconnects. Handles:</p>
 * <ol>
 *   <li>Expired leases on active Attempts: {@code reserved -> failed_pre_commit (release)};
 *       {@code dispatching/prelude/streaming -> unknown_hold}.</li>
 *   <li>Due {@code unknown_hold} Attempts ({@code resolve_after <= now()}) -> {@code resolve_unknown}.</li>
 *   <li>Expired Runs (hard deadline or idle TTL with no active/unknown attempts).</li>
 *   <li>Expired capture payloads in {@code step_responses} (on the isolated capture pool).</li>
 * </ol>
 */
@Component
public class RecoverySweeper {

    private static final Logger log = LoggerFactory.getLogger(RecoverySweeper.class);
    /** Deterministic 64-bit advisory lock key for RunLedger RecoverySweeper. */
    private static final long SWEEPER_LOCK_KEY = 0x524C5F5357454550L; // "RL_SWEEP"

    private final DataSource ledgerDataSource;
    private final JdbcClient ledgerJdbc;
    private final JdbcClient captureJdbc;
    private final LedgerService ledgerService;
    private final RunLedgerProperties props;
    private final RunLedgerMetrics metrics;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "runledger-sweeper");
        t.setDaemon(true);
        return t;
    });

    public RecoverySweeper(
            @Qualifier("dataSource") DataSource ledgerDataSource,
            @Qualifier("jdbcClient") JdbcClient ledgerJdbc,
            @Qualifier("captureJdbcClient") JdbcClient captureJdbc,
            LedgerService ledgerService,
            RunLedgerProperties props,
            RunLedgerMetrics metrics) {
        this.ledgerDataSource = ledgerDataSource;
        this.ledgerJdbc = ledgerJdbc;
        this.captureJdbc = captureJdbc;
        this.ledgerService = ledgerService;
        this.props = props;
        this.metrics = metrics;
    }

    public record SweepStats(
            boolean leaderAcquired,
            int reservedReleased,
            int activeMovedToUnknownHold,
            int unknownResolved,
            int runsExpired,
            int orphanStepsReconciled,
            int capturesDeleted) {
    }

    @PostConstruct
    public void start() {
        if (!props.getSweeper().isEnabled()) {
            return;
        }
        running.set(true);
        long intervalMs = Math.max(200L, props.getSweeper().getIntervalMs());
        scheduler.scheduleWithFixedDelay(this::runSweepSafe, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    public void stop() {
        running.set(false);
        scheduler.shutdownNow();
    }

    private void runSweepSafe() {
        if (!running.get()) {
            return;
        }
        try {
            SweepStats stats = runSweepOnce();
            if (stats.leaderAcquired() && (stats.reservedReleased() > 0 || stats.activeMovedToUnknownHold() > 0
                    || stats.unknownResolved() > 0 || stats.runsExpired() > 0
                    || stats.orphanStepsReconciled() > 0 || stats.capturesDeleted() > 0)) {
                log.info("Sweep completed: {}", stats);
            }
        } catch (Exception e) {
            if (running.get()) {
                log.warn("Recovery sweep failed: {}", e.getMessage());
            }
        }
    }

    /** Executes one full sweep pass while holding the PostgreSQL session advisory lock. */
    public SweepStats runSweepOnce() {
        Connection lockConn;
        boolean acquired;
        try {
            lockConn = ledgerDataSource.getConnection();
            try {
                acquired = tryAcquireSessionLock(lockConn);
            } catch (Exception e) {
                closeQuietly(lockConn);
                throw e;
            }
        } catch (Exception e) {
            throw new IllegalStateException("Sweeper advisory lock acquisition error", e);
        }

        if (!acquired) {
            closeQuietly(lockConn);
            return new SweepStats(false, 0, 0, 0, 0, 0, 0);
        }

        try {
            return executeSweepBatches();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Sweeper batch execution error", e);
        } finally {
            releaseSessionLockQuietly(lockConn);
            closeQuietly(lockConn);
        }
    }

    private static void closeQuietly(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            conn.close();
        } catch (Exception ignored) {
        }
    }

    private static boolean tryAcquireSessionLock(Connection conn) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            ps.setLong(1, SWEEPER_LOCK_KEY);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private static void releaseSessionLockQuietly(Connection conn) {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_advisory_unlock(?)")) {
            ps.setLong(1, SWEEPER_LOCK_KEY);
            ps.executeQuery();
        } catch (Exception ignored) {
        }
    }

    private SweepStats executeSweepBatches() {

        int batch = props.getSweeper().getBatchSize();
        long graceSec = props.getSweeper().getLeaseGraceSeconds();
        Instant leaseCutoff = Instant.now().minusSeconds(graceSec);

        // (a) Expired leases on active Attempts
        List<ExpiredAttemptCandidate> expiredActive = ledgerJdbc.sql("""
                SELECT id, run_id, step_id, state, deadline_at
                FROM attempts
                WHERE state IN ('reserved', 'dispatching', 'prelude', 'streaming')
                  AND lease_expires_at < :cutoff
                ORDER BY lease_expires_at ASC
                LIMIT :batch
                """)
                .param("cutoff", Timestamp.from(leaseCutoff))
                .param("batch", batch)
                .query((rs, rowNum) -> new ExpiredAttemptCandidate(
                        rs.getObject("id", UUID.class),
                        rs.getObject("run_id", UUID.class),
                        rs.getObject("step_id", UUID.class),
                        rs.getString("state"),
                        rs.getTimestamp("deadline_at").toInstant()))
                .list();

        int reservedReleased = 0;
        int movedToUnknown = 0;
        for (ExpiredAttemptCandidate cand : expiredActive) {
            if ("reserved".equals(cand.state())) {
                if (ledgerService.sweepReleaseExpiredReservedAttempt(
                        cand.runId(), cand.stepId(), cand.attemptId(), leaseCutoff)) {
                    reservedReleased++;
                }
            } else {
                if (ledgerService.sweepMarkExpiredActiveAttemptUnknown(
                        cand.runId(), cand.stepId(), cand.attemptId(),
                        leaseCutoff, props.getLease().getResolveGraceSeconds())) {
                    movedToUnknown++;
                }
            }
        }

        // (b) Due unknown_hold Attempts -> idempotent CAS resolve_unknown (FOR UPDATE SKIP LOCKED)
        List<UnknownAttemptCandidate> dueUnknown = ledgerJdbc.sql("""
                SELECT id, run_id, step_id
                FROM attempts
                WHERE state = 'unknown_hold'
                  AND resolve_after <= now()
                ORDER BY resolve_after ASC
                LIMIT :batch
                """)
                .param("batch", batch)
                .query((rs, rowNum) -> new UnknownAttemptCandidate(
                        rs.getObject("id", UUID.class),
                        rs.getObject("run_id", UUID.class),
                        rs.getObject("step_id", UUID.class)))
                .list();

        int unknownResolved = 0;
        for (UnknownAttemptCandidate cand : dueUnknown) {
            if (ledgerService.sweepResolveDueUnknown(cand.runId(), cand.stepId(), cand.attemptId())) {
                unknownResolved++;
            }
        }

        // (c) Orphan in_progress Steps (zero active attempts -> never stuck in_progress forever, P1-2)
        List<OrphanStepCandidate> orphanSteps = ledgerJdbc.sql("""
                SELECT s.id, s.run_id
                FROM steps s
                WHERE s.state = 'in_progress'
                  AND NOT EXISTS (
                      SELECT 1 FROM attempts a
                      WHERE a.step_id = s.id
                        AND a.state IN ('reserved', 'dispatching', 'prelude', 'streaming')
                  )
                ORDER BY s.updated_at ASC
                LIMIT :batch
                """)
                .param("batch", batch)
                .query((rs, rowNum) -> new OrphanStepCandidate(
                        rs.getObject("id", UUID.class),
                        rs.getObject("run_id", UUID.class)))
                .list();
        int orphanStepsReconciled = 0;
        for (OrphanStepCandidate cand : orphanSteps) {
            if (ledgerService.reconcileOrphanInProgressStep(cand.runId(), cand.stepId())) {
                orphanStepsReconciled++;
            }
        }

        // (d) Expired Runs: hard deadline first, then idle TTL (only if no active/unknown_hold attempts)
        int runsExpired = 0;
        List<UUID> deadlineExpiredRuns = ledgerJdbc.sql("""
                SELECT id FROM runs
                WHERE state = 'active' AND deadline_at <= now()
                ORDER BY deadline_at ASC
                LIMIT :batch
                """)
                .param("batch", batch)
                .query(UUID.class)
                .list();
        for (UUID runId : deadlineExpiredRuns) {
            if (ledgerService.markRunExpired(runId, "deadline_expired")) {
                runsExpired++;
            }
        }

        List<UUID> idleExpiredRuns = ledgerJdbc.sql("""
                SELECT r.id FROM runs r
                WHERE r.state = 'active'
                  AND r.idle_expires_at IS NOT NULL
                  AND r.idle_expires_at <= now()
                  AND NOT EXISTS (
                      SELECT 1 FROM attempts a
                      WHERE a.run_id = r.id
                        AND a.state IN ('reserved', 'dispatching', 'prelude', 'streaming', 'unknown_hold')
                  )
                ORDER BY r.idle_expires_at ASC
                LIMIT :batch
                """)
                .param("batch", batch)
                .query(UUID.class)
                .list();
        for (UUID runId : idleExpiredRuns) {
            if (ledgerService.markRunExpired(runId, "idle_expired")) {
                runsExpired++;
            }
        }

        // (e) Expired Capture Payloads (on the isolated capture pool!)
        int capturesDeleted = captureJdbc.sql("""
                DELETE FROM step_responses
                WHERE step_id IN (
                    SELECT step_id FROM step_responses
                    WHERE expires_at <= now()
                    LIMIT :batch
                )
                """)
                .param("batch", batch)
                .update();

        metrics.recordSweeperItems("reserved_released", reservedReleased);
        metrics.recordSweeperItems("active_unknown", movedToUnknown);
        metrics.recordSweeperItems("unknown_resolved", unknownResolved);
        metrics.recordSweeperItems("runs_expired", runsExpired);
        metrics.recordSweeperItems("orphan_steps", orphanStepsReconciled);
        metrics.recordSweeperItems("captures_deleted", capturesDeleted);

        return new SweepStats(true, reservedReleased, movedToUnknown, unknownResolved,
                runsExpired, orphanStepsReconciled, capturesDeleted);
    }

    private record ExpiredAttemptCandidate(
            UUID attemptId, UUID runId, UUID stepId, String state, Instant deadlineAt) {
    }

    private record UnknownAttemptCandidate(UUID attemptId, UUID runId, UUID stepId) {
    }

    private record OrphanStepCandidate(UUID stepId, UUID runId) {
    }
}
