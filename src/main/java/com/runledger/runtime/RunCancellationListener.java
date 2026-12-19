package com.runledger.runtime;

import com.runledger.observability.RunLedgerMetrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Cross-replica Run cancellation listener (ADR-0011 §4, C7):
 * <ul>
 *   <li>Dedicated platform thread holding a non-pooled {@link PGConnection} executing
 *       {@code LISTEN run_events} and consuming {@code cancel:<run_id>} notifications.</li>
 *   <li>Automatic reconnect + 1-second fallback poll over locally active Run IDs so cancellations
 *       always propagate within &lt;= 2s even if a notification is missed during reconnect.</li>
 * </ul>
 */
@Component
public class RunCancellationListener {

    private static final Logger log = LoggerFactory.getLogger(RunCancellationListener.class);
    private static final String CANCEL_PREFIX = "cancel:";

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final JdbcClient jdbc;
    private final InFlightAttemptRegistry registry;
    private final RunLedgerMetrics metrics;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Thread listenThread;
    private volatile Connection activeListenConn;
    private final ScheduledExecutorService fallbackPoller = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "runledger-cancel-poll");
        t.setDaemon(true);
        return t;
    });

    public RunCancellationListener(
            String jdbcUrl,
            String username,
            String password,
            JdbcClient jdbc,
            InFlightAttemptRegistry registry) {
        this(jdbcUrl, username, password, jdbc, registry, null);
    }

    @Autowired
    public RunCancellationListener(
            @Value("${spring.datasource.url}") String jdbcUrl,
            @Value("${spring.datasource.username}") String username,
            @Value("${spring.datasource.password}") String password,
            @Qualifier("jdbcClient") JdbcClient jdbc,
            InFlightAttemptRegistry registry,
            RunLedgerMetrics metrics) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.jdbc = jdbc;
        this.registry = registry;
        this.metrics = metrics;
    }

    @PostConstruct
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        listenThread = new Thread(this::listenLoop, "runledger-pg-listen");
        listenThread.setDaemon(true);
        listenThread.start();

        fallbackPoller.scheduleWithFixedDelay(this::pollActiveRunsSafe, 1000, 1000, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    public void stop() {
        running.set(false);
        fallbackPoller.shutdownNow();
        Connection conn = activeListenConn;
        if (conn != null) {
            try {
                conn.close();
            } catch (Exception ignored) {
            }
        }
        Thread t = listenThread;
        if (t != null) {
            t.interrupt();
        }
    }

    private void listenLoop() {
        long backoffMs = 500L;
        while (running.get()) {
            try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password)) {
                activeListenConn = conn;
                backoffMs = 500L;
                conn.setAutoCommit(true);
                try (Statement st = conn.createStatement()) {
                    st.execute("LISTEN run_events");
                }
                // After (re)connecting, immediately reconcile all locally active runs.
                pollActiveRunsSafe();

                PGConnection pgConn = conn.unwrap(PGConnection.class);
                while (running.get() && !conn.isClosed()) {
                    PGNotification[] notifications = pgConn.getNotifications(500);
                    if (notifications != null) {
                        for (PGNotification n : notifications) {
                            handlePayload(n.getParameter());
                        }
                    }
                }
            } catch (Exception e) {
                if (running.get()) {
                    log.warn("PG LISTEN connection interrupted, reconnecting in {}ms: {}", backoffMs, e.getMessage());
                    try {
                        Thread.sleep(backoffMs);
                        backoffMs = Math.min(2000L, backoffMs * 2);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            } finally {
                activeListenConn = null;
            }
        }
    }

    void handlePayload(String payload) {
        if (payload == null || !payload.startsWith(CANCEL_PREFIX)) {
            return;
        }
        String rawId = payload.substring(CANCEL_PREFIX.length()).trim();
        try {
            UUID runId = UUID.fromString(rawId);
            int cancelled = registry.cancelRunLocally(runId, "run_cancelled");
            if (cancelled > 0) {
                if (metrics != null) {
                    metrics.recordCancellation("listen_notify");
                }
                log.info("Cancelled {} local in-flight attempt(s) for run {} via LISTEN/NOTIFY", cancelled, runId);
            }
        } catch (IllegalArgumentException ignored) {
            // Ignore malformed notification payload.
        }
    }

    public void pollActiveRunsSafe() {
        List<UUID> activeRuns = registry.activeRunIds();
        if (activeRuns.isEmpty()) {
            return;
        }
        try {
            List<UUID> inactive = jdbc.sql("""
                    SELECT id FROM runs
                    WHERE id = ANY(:ids) AND (state <> 'active' OR deadline_at <= now())
                    """)
                    .param("ids", activeRuns.toArray(UUID[]::new))
                    .query(UUID.class)
                    .list();
            for (UUID runId : inactive) {
                int cancelled = registry.cancelRunLocally(runId, "run_cancelled");
                if (cancelled > 0 && metrics != null) {
                    metrics.recordCancellation("fallback_poll");
                }
            }
        } catch (Exception e) {
            if (running.get()) {
                log.debug("Fallback active-run poll skipped: {}", e.getMessage());
            }
        }
    }
}
