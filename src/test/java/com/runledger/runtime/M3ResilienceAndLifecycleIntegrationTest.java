package com.runledger.runtime;

import com.runledger.api.GovernedChatController;
import com.runledger.capture.CaptureService;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.harness.OpenAiMockData;
import com.runledger.harness.ScriptedUpstream;
import com.runledger.ledger.LedgerException;
import com.runledger.ledger.LedgerReconciler;
import com.runledger.ledger.LedgerService;
import com.runledger.ledger.LedgerService.AdmissionCommand;
import com.runledger.ledger.LedgerService.AdmittedAttempt;
import com.runledger.ledger.LedgerService.DispatchResult;
import com.runledger.ledger.LedgerService.FailoverTransitionResult;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.TerminalMode;
import com.runledger.routing.RouteHealthTracker;
import com.runledger.run.RunService;
import com.runledger.runtime.RecoverySweeper.SweepStats;
import com.runledger.security.AuthService;
import com.runledger.security.CryptoService;
import okhttp3.Call;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * M3 Resilience, Failover, Sweeper, Detached Continue, and Cross-Replica Cancellation tests:
 * C2 (Sweeper lease recovery, reserved release, unknown_hold -> resolve_unknown, expired runs/captures),
 * C4 + C11 (transparent pre-commit failover across candidates, unknown_hold budget accounting,
 * conditional pin switch + fallback_route_switch/cache_affinity_broken events, passive circuit breaker),
 * C5 (post-commit failure never fails over, emits error chunk without [DONE], conservative incomplete_usage),
 * C6 (client disconnect continue + capture replay + detached_stream_limit rejection),
 * C7 (cross-replica Run cancel via PG LISTEN/NOTIFY <=2s + cancel/retry/complete races).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "runledger.sweeper.enabled=false", // Tests drive runSweepOnce() deterministically
        "runledger.sweeper.lease-grace-seconds=1",
        "runledger.lease.ttl-seconds=2",
        "runledger.streaming.detached-stream-limit=1"
})
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M3ResilienceAndLifecycleIntegrationTest {

    private static final ScriptedUpstream UPSTREAM = ScriptedUpstream.start();
    private static final MediaType JSON = MediaType.parse("application/json");
    private static final OkHttpClient HTTP = new OkHttpClient.Builder()
            .followRedirects(false)
            .readTimeout(Duration.ofSeconds(15))
            .build();

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("runledger")
            .withUsername("runledger")
            .withPassword("runledger");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @LocalServerPort int port;

    @Autowired ControlPlaneService controlPlane;
    @Autowired AuthService authService;
    @Autowired RunService runService;
    @Autowired LedgerService ledgerService;
    @Autowired LedgerReconciler reconciler;
    @Autowired CaptureService captureService;
    @Autowired RouteHealthTracker routeHealth;
    @Autowired RecoverySweeper sweeper;
    @Autowired InFlightAttemptRegistry inFlightRegistry;
    @Autowired GovernedChatController governedController;
    @Autowired CryptoService crypto;
    @Autowired JdbcClient jdbc;
    @Autowired @Qualifier("dataSource") DataSource ledgerDataSource;

    @BeforeEach
    void resetCircuitBreakers() {
        routeHealth.resetAll();
    }

    @AfterAll
    static void stopUpstream() {
        UPSTREAM.close();
    }

    // -----------------------------------------------------------------------
    // C4 + C11: Transparent pre-commit failover + pin switch + budget accounting
    // -----------------------------------------------------------------------

    @Test
    void c4AndC11PreCommitFailoverIsTransparentSwitchesPinAndRespectsUnknownHoldBudget() throws Exception {
        String modelA = "m3-c4-route-a";
        String modelB = "m3-c4-route-b";
        AtomicInteger hitsA = new AtomicInteger();
        AtomicInteger hitsB = new AtomicInteger();

        // Candidate A sends role prelude then drops connection (pre-commit ambiguous failure -> unknown_hold)
        UPSTREAM.register(modelA, (exchange, body, u) -> {
            hitsA.incrementAndGet();
            ScriptedUpstream.sendSseChunks(exchange, List.of(OpenAiMockData.rolePrelude(modelA)));
        });
        // Candidate B succeeds cleanly
        UPSTREAM.register(modelB, (exchange, body, u) -> {
            hitsB.incrementAndGet();
            ScriptedUpstream.sendSseChunks(exchange, List.of(
                    OpenAiMockData.rolePrelude(modelB),
                    OpenAiMockData.contentChunk(modelB, "from-backup-B"),
                    OpenAiMockData.finishChunk(modelB, "stop"),
                    OpenAiMockData.usageChunk(30, 10, 40, null),
                    OpenAiMockData.done()));
        });

        DualRouteEnv env = setupDualRouteEnv("c4", modelA, modelB, true, 3);
        RunHandle run = createRun(env.orchToken(), env.alias(), 2_000_000L, 10, true, 600);

        String reqBody = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hello"}]}
                """.formatted(env.alias());

        HttpResult res = postChat(run.runScopedToken(), run.runId(), "failover-step-1", reqBody);

        // Client sees ONE clean HTTP 200 SSE stream from B (no prelude leaked from A!)
        assertThat(res.status()).isEqualTo(200);
        assertThat(res.body()).contains("from-backup-B").contains("[DONE]").doesNotContain(modelA);
        assertThat(res.header("X-RunLedger-Attempt")).isEqualTo("2");
        assertThat(res.header("X-RunLedger-Route")).isEqualTo(env.routeBName());
        assertThat(hitsA.get()).isEqualTo(1);
        assertThat(hitsB.get()).isEqualTo(1);

        // Verify Attempt 1 is unknown_hold, Attempt 2 is succeeded, Run pin switched to B with audit events!
        List<String> attemptStates = jdbc.sql("""
                SELECT state FROM attempts WHERE run_id = :runId ORDER BY attempt_no ASC
                """)
                .param("runId", UUID.fromString(run.runId()))
                .query(String.class)
                .list();
        assertThat(attemptStates).containsExactly("unknown_hold", "succeeded");

        UUID pinnedAfter = jdbc.sql("SELECT pinned_route_id FROM runs WHERE id = :runId")
                .param("runId", UUID.fromString(run.runId()))
                .query(UUID.class)
                .single();
        assertThat(pinnedAfter).isEqualTo(env.routeBId());

        List<String> eventTypes = jdbc.sql("SELECT type FROM run_events WHERE run_id = :runId")
                .param("runId", UUID.fromString(run.runId()))
                .query(String.class)
                .list();
        assertThat(eventTypes).contains("route_pinned", "fallback_route_switch", "cache_affinity_broken");

        // Next Step goes directly to newly pinned route B (hitsA stays 1!)
        HttpResult step2 = postChat(run.runScopedToken(), run.runId(), "failover-step-2", reqBody);
        assertThat(step2.status()).isEqualTo(200);
        assertThat(hitsA.get()).isEqualTo(1);
        assertThat(hitsB.get()).isEqualTo(2);

        // Tight budget test: Run budget fits only 1 reserve; A's unknown_hold blocks fallback B with 402!
        RunHandle tightRun = createRun(env.orchToken(), env.alias(), 15_000L, 10, false, 600);
        HttpResult tightRes = postChat(tightRun.runScopedToken(), tightRun.runId(), "tight-1", reqBody);
        assertThat(tightRes.status()).isEqualTo(402);
        assertThat(tightRes.body()).contains("run_budget_exceeded");
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C5: Post-commit failure NEVER fails over to candidate B
    // -----------------------------------------------------------------------

    @Test
    void c5PostCommitInterruptionNeverFailsOverAndSettlesConservatively() throws Exception {
        String modelA = "m3-c5-route-a";
        String modelB = "m3-c5-route-b";
        AtomicInteger hitsB = new AtomicInteger();

        UPSTREAM.register(modelA, (exchange, body, u) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(modelA),
                OpenAiMockData.contentChunk(modelA, "already-visible"))));
        UPSTREAM.register(modelB, (exchange, body, u) -> {
            hitsB.incrementAndGet();
            ScriptedUpstream.sendSseChunks(exchange, List.of(
                    OpenAiMockData.contentChunk(modelB, "must-never-run"),
                    OpenAiMockData.done()));
        });

        DualRouteEnv env = setupDualRouteEnv("c5", modelA, modelB, true, 3);
        RunHandle run = createRun(env.orchToken(), env.alias(), 2_000_000L, 10, true, 600);

        HttpResult res = postChat(run.runScopedToken(), run.runId(), "c5-step-1", """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}
                """.formatted(env.alias()));

        assertThat(res.status()).isEqualTo(200);
        assertThat(res.body()).contains("already-visible").contains("runledger_stream_error").doesNotContain("[DONE]");
        assertThat(hitsB.get()).isZero(); // MUST NOT failover after semantic commit!

        String settlementReason = jdbc.sql("SELECT settlement_reason FROM attempts WHERE run_id = :runId")
                .param("runId", UUID.fromString(run.runId()))
                .query(String.class)
                .single();
        assertThat(settlementReason).isEqualTo("incomplete_usage");
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C2: RecoverySweeper lease expiry, reserved release, unknown_hold -> resolve_unknown,
    //     expired runs & expired captures
    // -----------------------------------------------------------------------

    @Test
    void c2SweeperRecoversCrashedReservedAndDispatchedAttemptsResolvesUnknownAndExpiresRunsAndCaptures() {
        DualRouteEnv env = setupDualRouteEnv("c2sw", "m3-c2-a", "m3-c2-b", false, 2);
        var caller = authService.authenticate("Bearer " + env.orchToken());
        var run = runService.createRun(caller, new RunService.CreateRunRequest(
                "sweeper-agent", env.alias(), 5_000_000L, "USD", 10, 600, null,
                true, null, null, null, false, Map.of()));

        // 1) Attempt stuck in 'reserved' with expired lease (crashed before dispatch) -> safe release, retryable_failed
        AdmittedAttempt crashedBeforeDispatch = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "sw-reserved", crypto.requestHmac("sw-reserved"),
                env.alias(), 1_000, 100, null)).orElseThrow();
        jdbc.sql("UPDATE attempts SET lease_expires_at = now() - interval '10s' WHERE id = :id")
                .param("id", crashedBeforeDispatch.attemptId())
                .update();

        // 2) Attempt stuck in 'streaming' with expired lease (crashed mid-stream) -> unknown_hold -> then resolve_unknown
        AdmittedAttempt crashedMidStream = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "sw-streaming", crypto.requestHmac("sw-streaming"),
                env.alias(), 1_000, 100, null)).orElseThrow();
        assertThat(ledgerService.markDispatching(crashedMidStream.attemptId())).isTrue();
        assertThat(ledgerService.markStreaming(crashedMidStream.attemptId())).isTrue();
        jdbc.sql("UPDATE attempts SET lease_expires_at = now() - interval '10s' WHERE id = :id")
                .param("id", crashedMidStream.attemptId())
                .update();

        // 3) Expired capture row -> cleaned up on isolated capture pool
        captureService.saveBestEffort(run.runId(), crashedBeforeDispatch.stepId(), "application/json",
                "{\"ok\":true}".getBytes(StandardCharsets.UTF_8));
        jdbc.sql("UPDATE step_responses SET expires_at = now() - interval '5s' WHERE step_id = :stepId")
                .param("stepId", crashedBeforeDispatch.stepId())
                .update();

        // Sweep #1: releases reserved, moves crashed streaming -> unknown_hold, deletes expired capture
        SweepStats pass1 = sweeper.runSweepOnce();
        assertThat(pass1.leaderAcquired()).isTrue();
        assertThat(pass1.reservedReleased()).isGreaterThanOrEqualTo(1);
        assertThat(pass1.activeMovedToUnknownHold()).isGreaterThanOrEqualTo(1);
        assertThat(pass1.capturesDeleted()).isGreaterThanOrEqualTo(1);

        assertThat(stepState(crashedBeforeDispatch.stepId())).isEqualTo("retryable_failed");
        assertThat(attemptState(crashedBeforeDispatch.attemptId())).isEqualTo("failed_pre_commit");
        assertThat(attemptState(crashedMidStream.attemptId())).isEqualTo("unknown_hold");
        assertThat(stepState(crashedMidStream.stepId())).isEqualTo("failed");

        // Fast-forward resolve_after to past -> Sweep #2 resolves unknown_hold -> unknown_charged!
        jdbc.sql("UPDATE attempts SET resolve_after = now() - interval '1s' WHERE id = :id")
                .param("id", crashedMidStream.attemptId())
                .update();
        SweepStats pass2 = sweeper.runSweepOnce();
        assertThat(pass2.unknownResolved()).isGreaterThanOrEqualTo(1);
        assertThat(attemptState(crashedMidStream.attemptId())).isEqualTo("unknown_charged");

        // Fast-forward Run deadline -> Sweep #3 marks Run expired!
        jdbc.sql("UPDATE runs SET deadline_at = now() - interval '1s' WHERE id = :id")
                .param("id", run.runId())
                .update();
        SweepStats pass3 = sweeper.runSweepOnce();
        assertThat(pass3.runsExpired()).isGreaterThanOrEqualTo(1);
        String runState = jdbc.sql("SELECT state FROM runs WHERE id = :id")
                .param("id", run.runId())
                .query(String.class)
                .single();
        assertThat(runState).isEqualTo("expired");

        // Per-account ledger rebuild exact match!
        assertThat(reconciler.verifyAccount(run.runAccountId()).matches()).isTrue();
        assertThat(reconciler.verifyAttemptParityForRun(run.runId())).isEmpty();
    }

    // -----------------------------------------------------------------------
    // C6: Client disconnect continue + capture replay + detached_stream_limit
    // -----------------------------------------------------------------------

    @Test
    void c6ClientDisconnectContinuesToSettlementAndReplayAndEnforcesDetachedStreamLimit() throws Exception {
        String model = "m3-c6-disconnect";
        CountDownLatch firstChunkSent = new CountDownLatch(1);
        CountDownLatch clientClosed = new CountDownLatch(1);
        AtomicInteger upstreamHits = new AtomicInteger();

        UPSTREAM.register(model, (exchange, body, u) -> {
            upstreamHits.incrementAndGet();
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.contentChunk(model, "chunk-1-").getBytes(StandardCharsets.UTF_8));
            out.flush();
            firstChunkSent.countDown();

            clientClosed.await(5, TimeUnit.SECONDS);
            // Emit several chunks after client closes TCP socket so Tomcat write fails & triggers detached continue
            String pad = "x".repeat(4096);
            for (int i = 0; i < 6; i++) {
                out.write(OpenAiMockData.contentChunk(model, "c" + i + "-" + pad).getBytes(StandardCharsets.UTF_8));
                out.flush();
                Thread.sleep(40);
            }
            out.write(OpenAiMockData.contentChunk(model, "FINAL-TOKEN").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.finishChunk(model, "stop").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.usageChunk(20, 40, 60, null).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.done().getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.close();
        });

        DualRouteEnv env = setupDualRouteEnv("c6", model, model, false, 2);
        RunHandle run = createRun(env.orchToken(), env.alias(), 2_000_000L, 10, true, 600);
        String body = """
                {"model":"%s","stream":true,"max_tokens":200,"messages":[{"role":"user","content":"continue me"}]}
                """.formatted(env.alias());

        long continuedBefore = governedController.detachedStreamContinuedCount();
        // Open raw TCP socket, read until chunk-1 arrives, then abruptly close the socket!
        try (Socket sock = new Socket("127.0.0.1", port)) {
            sock.setSoTimeout(5000);
            byte[] reqBytes = rawChatHttpRequest(run.runScopedToken(), run.runId(), "c6-key-1", body);
            sock.getOutputStream().write(reqBytes);
            sock.getOutputStream().flush();

            InputStream in = sock.getInputStream();
            byte[] buf = new byte[4096];
            StringBuilder seen = new StringBuilder();
            while (!seen.toString().contains("chunk-1-")) {
                int n = in.read(buf);
                assertThat(n).isGreaterThan(0);
                seen.append(new String(buf, 0, n, StandardCharsets.UTF_8));
            }
            // Abruptly disconnect client!
        }
        clientClosed.countDown();

        // Wait for background detached stream to finish settling & capturing
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            String st = jdbc.sql("SELECT state FROM steps WHERE run_id = :runId AND idempotency_key = 'c6-key-1'")
                    .param("runId", UUID.fromString(run.runId()))
                    .query(String.class)
                    .optional()
                    .orElse("");
            if ("succeeded".equals(st)) {
                break;
            }
            Thread.sleep(50);
        }

        // Same-key retry MUST replay the full completed stream (including FINAL-TOKEN) with ZERO new upstream hits!
        HttpResult replay = postChat(run.runScopedToken(), run.runId(), "c6-key-1", body);
        assertThat(replay.status()).isEqualTo(200);
        assertThat(replay.header("Idempotency-Replayed")).isEqualTo("true");
        assertThat(replay.body()).contains("chunk-1-").contains("FINAL-TOKEN").contains("[DONE]");
        assertThat(upstreamHits.get()).isEqualTo(1);
        assertThat(governedController.detachedStreamContinuedCount()).isGreaterThanOrEqualTo(continuedBefore);
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C7: Cross-replica Run cancel via PG LISTEN/NOTIFY <= 2s + complete/cancel races
    // -----------------------------------------------------------------------

    @Test
    void c7RunCancelPropagatesViaListenNotifyWithin2SecondsAndRejectsNewSteps() throws Exception {
        String model = "m3-c7-cancel";
        CountDownLatch inFlight = new CountDownLatch(1);
        AtomicBoolean upstreamSawDisconnect = new AtomicBoolean(false);

        UPSTREAM.register(model, (exchange, body, u) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.contentChunk(model, "running...").getBytes(StandardCharsets.UTF_8));
            out.flush();
            inFlight.countDown();
            try {
                for (int i = 0; i < 40; i++) {
                    Thread.sleep(100);
                    out.write(OpenAiMockData.contentChunk(model, ".").getBytes(StandardCharsets.UTF_8));
                    out.flush();
                }
            } catch (IOException | InterruptedException e) {
                upstreamSawDisconnect.set(true);
            }
        });

        DualRouteEnv env = setupDualRouteEnv("c7", model, model, false, 2);
        RunHandle run = createRun(env.orchToken(), env.alias(), 2_000_000L, 10, false, 600);
        String body = """
                {"model":"%s","stream":true,"max_tokens":200,"messages":[{"role":"user","content":"long stream"}]}
                """.formatted(env.alias());

        long cancelStarted;
        long cancelFinished;
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<HttpResult> streamFuture = exec.submit(
                    () -> postChat(run.runScopedToken(), run.runId(), "c7-step-1", body));

            assertThat(inFlight.await(5, TimeUnit.SECONDS)).isTrue();
            // Completing while active attempt is in flight MUST be rejected with 409!
            HttpResult badComplete = postRaw("/v1/runs/" + run.runId() + "/complete", env.orchToken(), Map.of(), "{}");
            assertThat(badComplete.status()).isEqualTo(409);
            assertThat(badComplete.body()).contains("run_has_pending_attempts");

            // Now issue Run cancel -> triggers pg_notify('run_events', 'cancel:<runId>') -> aborts stream <= 2s!
            cancelStarted = System.currentTimeMillis();
            HttpResult cancelResp = postRaw("/v1/runs/" + run.runId() + "/cancel", env.orchToken(), Map.of(), "{}");
            assertThat(cancelResp.status()).isEqualTo(200);

            HttpResult streamResp = streamFuture.get(3, TimeUnit.SECONDS);
            cancelFinished = System.currentTimeMillis();

            assertThat(cancelFinished - cancelStarted).isLessThan(2000L);
            assertThat(streamResp.status()).isEqualTo(200);
            assertThat(streamResp.body()).doesNotContain("[DONE]").contains("run_cancelled");
        }

        // Subsequent step MUST be rejected immediately with 409 run_not_active + x-should-retry:false
        HttpResult afterCancel = postChat(run.runScopedToken(), run.runId(), "c7-step-2", body);
        assertThat(afterCancel.status()).isEqualTo(409);
        assertThat(afterCancel.header("x-should-retry")).isEqualTo("false");
        assertThat(afterCancel.body()).contains("run_not_active");
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C6b: detached_stream_limit exhaustion aborts 2nd disconnected stream
    // -----------------------------------------------------------------------

    @Test
    void c6bDetachedStreamLimitExhaustionAbortsSecondDisconnectedStreamConservatively() throws Exception {
        String model1 = "m3-c6b-stream-1";
        String model2 = "m3-c6b-stream-2";
        CountDownLatch stream1HoldDetached = new CountDownLatch(1);
        CountDownLatch releaseStream1 = new CountDownLatch(1);
        CountDownLatch stream2Closed = new CountDownLatch(1);
        AtomicBoolean stream2UpstreamCancelled = new AtomicBoolean(false);

        UPSTREAM.register(model1, (exchange, body, u) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model1).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.contentChunk(model1, "s1-first").getBytes(StandardCharsets.UTF_8));
            out.flush();
            // Emit padded chunks to trigger client disconnect detection on Tomcat socket
            String pad = "a".repeat(8192);
            for (int i = 0; i < 4; i++) {
                Thread.sleep(40);
                out.write(OpenAiMockData.contentChunk(model1, "s1-" + i + pad).getBytes(StandardCharsets.UTF_8));
                out.flush();
            }
            stream1HoldDetached.countDown();
            releaseStream1.await(8, TimeUnit.SECONDS);
            out.write(OpenAiMockData.finishChunk(model1, "stop").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.usageChunk(10, 20, 30, null).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.done().getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.close();
        });

        UPSTREAM.register(model2, (exchange, body, u) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model2).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.contentChunk(model2, "s2-first").getBytes(StandardCharsets.UTF_8));
            out.flush();
            stream2Closed.await(5, TimeUnit.SECONDS);
            String pad = "b".repeat(8192);
            try {
                for (int i = 0; i < 20; i++) {
                    Thread.sleep(40);
                    out.write(OpenAiMockData.contentChunk(model2, "s2-" + i + pad).getBytes(StandardCharsets.UTF_8));
                    out.flush();
                }
            } catch (IOException | InterruptedException e) {
                stream2UpstreamCancelled.set(true);
            } finally {
                try {
                    out.close();
                } catch (IOException ignored) {
                }
            }
        });

        DualRouteEnv env1 = setupDualRouteEnv("c6b1", model1, model1, false, 2);
        DualRouteEnv env2 = setupDualRouteEnv("c6b2", model2, model2, false, 2);
        RunHandle run1 = createRun(env1.orchToken(), env1.alias(), 2_000_000L, 10, true, 600);
        RunHandle run2 = createRun(env2.orchToken(), env2.alias(), 2_000_000L, 10, true, 600);

        long continuedBefore = governedController.detachedStreamContinuedCount();
        long rejectedBefore = governedController.detachedStreamRejectedCount();

        // 1) Start stream 1 and abruptly close raw client socket so it holds the ONLY detached permit (limit=1)
        String body1 = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"s1"}]}
                """.formatted(env1.alias());
        openReadFirstChunkAndDisconnect(run1, "c6b-s1", body1, "s1-first");

        // Wait until stream 1 has definitely acquired the detached permit
        long waitDeadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < waitDeadline
                && governedController.detachedStreamContinuedCount() <= continuedBefore) {
            Thread.sleep(30);
        }
        assertThat(governedController.detachedStreamContinuedCount()).isGreaterThan(continuedBefore);
        assertThat(stream1HoldDetached.await(5, TimeUnit.SECONDS)).isTrue();

        // 2) While stream 1 still holds the permit, open stream 2 and abruptly close client socket!
        String body2 = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"s2"}]}
                """.formatted(env2.alias());
        openReadFirstChunkAndDisconnect(run2, "c6b-s2", body2, "s2-first");
        stream2Closed.countDown();

        // Wait until stream 2 is rejected due to detached_stream_limit exhaustion
        long rejDeadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < rejDeadline
                && governedController.detachedStreamRejectedCount() <= rejectedBefore) {
            Thread.sleep(40);
        }
        releaseStream1.countDown();

        assertThat(governedController.detachedStreamRejectedCount()).isGreaterThan(rejectedBefore);

        // Wait for both steps to reach terminal states
        waitForStepState(UUID.fromString(run1.runId()), "c6b-s1", "succeeded", 5000);
        waitForStepState(UUID.fromString(run2.runId()), "c6b-s2", "aborted", 5000);

        Map<String, Object> s2Attempt = jdbc.sql("""
                SELECT state, settlement_reason, error_class, estimated
                FROM attempts WHERE run_id = :runId
                """)
                .param("runId", UUID.fromString(run2.runId()))
                .query()
                .singleRow();
        assertThat(s2Attempt.get("state")).isEqualTo("aborted");
        assertThat(s2Attempt.get("settlement_reason")).isEqualTo("incomplete_usage");
        assertThat(s2Attempt.get("error_class")).isEqualTo("detached_stream_rejected");
        assertThat(s2Attempt.get("estimated")).isEqualTo(true);
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C11b: Passive circuit breaker + concurrent_old_route_step & pin_race_lost
    // -----------------------------------------------------------------------

    @Test
    void c11bPassiveCircuitBreakerAndConcurrentPinSwitchEvents() throws Exception {
        // Part 1: Passive circuit breaker trips after failureThreshold (3) failures.
        String cbModelA = "m3-cb-a";
        String cbModelB = "m3-cb-b";
        AtomicInteger cbHitsA = new AtomicInteger();
        AtomicInteger cbHitsB = new AtomicInteger();

        UPSTREAM.register(cbModelA, (exchange, body, u) -> {
            int hit = cbHitsA.incrementAndGet();
            if (hit == 1) {
                ScriptedUpstream.sendSseChunks(exchange, List.of(
                        OpenAiMockData.rolePrelude(cbModelA),
                        OpenAiMockData.contentChunk(cbModelA, "pinned-ok"),
                        OpenAiMockData.finishChunk(cbModelA, "stop"),
                        OpenAiMockData.usageChunk(10, 5, 15, null),
                        OpenAiMockData.done()));
            } else {
                ScriptedUpstream.sendJson(exchange, 429, "{\"error\":{\"message\":\"rate_limit\"}}");
            }
        });
        UPSTREAM.register(cbModelB, (exchange, body, u) -> {
            cbHitsB.incrementAndGet();
            ScriptedUpstream.sendSseChunks(exchange, List.of(
                    OpenAiMockData.rolePrelude(cbModelB),
                    OpenAiMockData.contentChunk(cbModelB, "healthy-B"),
                    OpenAiMockData.finishChunk(cbModelB, "stop"),
                    OpenAiMockData.usageChunk(10, 5, 15, null),
                    OpenAiMockData.done()));
        });

        // With allowFallback=false: pin on A, trigger 3 consecutive 429s -> circuit opens -> 4th call returns 503 without hitting A!
        DualRouteEnv noFbEnv = setupDualRouteEnv("cbnofb", cbModelA, cbModelB, false, 3);
        RunHandle noFbRun = createRun(noFbEnv.orchToken(), noFbEnv.alias(), 2_000_000L, 10, false, 600);
        String noFbBody = """
                {"model":"%s","stream":true,"max_tokens":50,"messages":[{"role":"user","content":"cb"}]}
                """.formatted(noFbEnv.alias());
        assertThat(postChat(noFbRun.runScopedToken(), noFbRun.runId(), "cb-pin", noFbBody).status()).isEqualTo(200);
        for (int i = 1; i <= 3; i++) {
            assertThat(postChat(noFbRun.runScopedToken(), noFbRun.runId(), "cb-fail-" + i, noFbBody).status())
                    .isEqualTo(429);
        }
        int hitsBeforeOpen = cbHitsA.get();
        HttpResult circuitOpenResp = postChat(noFbRun.runScopedToken(), noFbRun.runId(), "cb-open", noFbBody);
        assertThat(circuitOpenResp.status()).isEqualTo(503);
        assertThat(circuitOpenResp.body()).contains("route_unavailable");
        assertThat(cbHitsA.get()).isEqualTo(hitsBeforeOpen); // Zero upstream probe sent!

        // With allowFallback=true & pinned route tripped open -> skips A directly, commits on B, switches pin to B!
        routeHealth.resetAll();
        cbHitsA.set(0);
        cbHitsB.set(0);
        DualRouteEnv fbEnv = setupDualRouteEnv("cbfb", cbModelA, cbModelB, true, 3);
        RunHandle fbRun = createRun(fbEnv.orchToken(), fbEnv.alias(), 2_000_000L, 10, false, 600);
        String fbBody = """
                {"model":"%s","stream":true,"max_tokens":50,"messages":[{"role":"user","content":"cb-fb"}]}
                """.formatted(fbEnv.alias());
        assertThat(postChat(fbRun.runScopedToken(), fbRun.runId(), "cbfb-pin", fbBody).status()).isEqualTo(200);
        assertThat(cbHitsA.get()).isEqualTo(1);
        routeHealth.tripOpen(fbEnv.routeAId());

        HttpResult skippedA = postChat(fbRun.runScopedToken(), fbRun.runId(), "cbfb-skip", fbBody);
        assertThat(skippedA.status()).isEqualTo(200);
        assertThat(skippedA.body()).contains("healthy-B");
        assertThat(cbHitsA.get()).isEqualTo(1); // Skipped open route A directly!
        assertThat(cbHitsB.get()).isEqualTo(1);
        UUID newPin = jdbc.sql("SELECT pinned_route_id FROM runs WHERE id = :id")
                .param("id", UUID.fromString(fbRun.runId()))
                .query(UUID.class)
                .single();
        assertThat(newPin).isEqualTo(fbEnv.routeBId());

        // Part 2: concurrent_old_route_step & pin_race_lost on a 3-candidate policy [A, B, C]
        routeHealth.resetAll();
        String mA = "m3-race-a";
        String mB = "m3-race-b";
        String mC = "m3-race-c";
        CountDownLatch step1StreamingOnA = new CountDownLatch(1);
        CountDownLatch releaseStep1 = new CountDownLatch(1);
        CountDownLatch step2CommittedOnB = new CountDownLatch(1);
        AtomicInteger raceHitsA = new AtomicInteger();
        AtomicInteger raceHitsB = new AtomicInteger();

        UPSTREAM.register(mA, (exchange, body, u) -> {
            int hit = raceHitsA.incrementAndGet();
            if (hit == 1) {
                exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
                exchange.sendResponseHeaders(200, 0);
                OutputStream out = exchange.getResponseBody();
                out.write(OpenAiMockData.rolePrelude(mA).getBytes(StandardCharsets.UTF_8));
                out.write(OpenAiMockData.contentChunk(mA, "step1-on-A").getBytes(StandardCharsets.UTF_8));
                out.flush();
                step1StreamingOnA.countDown();
                releaseStep1.await(8, TimeUnit.SECONDS);
                out.write(OpenAiMockData.finishChunk(mA, "stop").getBytes(StandardCharsets.UTF_8));
                out.write(OpenAiMockData.usageChunk(10, 5, 15, null).getBytes(StandardCharsets.UTF_8));
                out.write(OpenAiMockData.done().getBytes(StandardCharsets.UTF_8));
                out.flush();
                out.close();
            } else {
                ScriptedUpstream.sendJson(exchange, 429, "{\"error\":{\"message\":\"busy\"}}");
            }
        });
        UPSTREAM.register(mB, (exchange, body, u) -> {
            int hit = raceHitsB.incrementAndGet();
            if (hit == 1) {
                ScriptedUpstream.sendSseChunks(exchange, List.of(
                        OpenAiMockData.rolePrelude(mB),
                        OpenAiMockData.contentChunk(mB, "step2-on-B"),
                        OpenAiMockData.finishChunk(mB, "stop"),
                        OpenAiMockData.usageChunk(10, 5, 15, null),
                        OpenAiMockData.done()));
                step2CommittedOnB.countDown();
            } else {
                ScriptedUpstream.sendJson(exchange, 429, "{\"error\":{\"message\":\"busy-b\"}}");
            }
        });
        UPSTREAM.register(mC, (exchange, body, u) -> {
            step2CommittedOnB.await(5, TimeUnit.SECONDS);
            ScriptedUpstream.sendSseChunks(exchange, List.of(
                    OpenAiMockData.rolePrelude(mC),
                    OpenAiMockData.contentChunk(mC, "step3-on-C"),
                    OpenAiMockData.finishChunk(mC, "stop"),
                    OpenAiMockData.usageChunk(10, 5, 15, null),
                    OpenAiMockData.done()));
        });

        UUID tenantId = controlPlane.createTenant("race-t-" + UUID.randomUUID());
        UUID projectId = controlPlane.createProject(tenantId, "race-p");
        UUID provId = controlPlane.createProvider("race-prov-" + UUID.randomUUID(), UPSTREAM.baseUrl(), "sk", 30_000);
        UUID pbId = controlPlane.createPriceBook("race-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 100_000_000L, 1_000_000L, 10_000_000L);
        UUID rA = controlPlane.createRoute(provId, "race-a", mA, TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-a");
        UUID rB = controlPlane.createRoute(provId, "race-b", mB, TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-b");
        UUID rC = controlPlane.createRoute(provId, "race-c", mC, TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-c");
        String alias = "race-alias-" + UUID.randomUUID().toString().substring(0, 6);
        controlPlane.createRoutingPolicy(tenantId, "race-pol", alias, true, 3,
                false, 2048, 8192, 256, "off", 8, 3, List.of(rA, rB, rC));
        MintedApiKey orch = controlPlane.createApiKey(tenantId, projectId, "race-orch",
                List.of("runs:create", "chat:invoke", "runs:read", "runs:cancel"),
                null, null, null, null, null, null);
        RunHandle raceRun = createRun(orch.rawToken(), alias, 5_000_000L, 10, false, 600);
        String raceBody = """
                {"model":"%s","stream":true,"max_tokens":50,"messages":[{"role":"user","content":"race"}]}
                """.formatted(alias);

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<HttpResult> s1 = exec.submit(() -> postChat(raceRun.runScopedToken(), raceRun.runId(), "race-s1", raceBody));
            assertThat(step1StreamingOnA.await(5, TimeUnit.SECONDS)).isTrue();

            // Step 2 fails on A -> commits on B while Step 1 is STILL streaming on A!
            HttpResult r2 = postChat(raceRun.runScopedToken(), raceRun.runId(), "race-s2", raceBody);
            releaseStep1.countDown();
            HttpResult r1 = s1.get(8, TimeUnit.SECONDS);

            assertThat(r1.status()).isEqualTo(200);
            assertThat(r2.status()).isEqualTo(200);
            assertThat(r2.body()).contains("step2-on-B");
        }

        // Also directly test pin_race_lost determinism: commit on C expecting old pin A when pin is already B!
        var raceRunId = UUID.fromString(raceRun.runId());
        UUID pinnedFinal = jdbc.sql("SELECT pinned_route_id FROM runs WHERE id = :id")
                .param("id", raceRunId).query(UUID.class).single();
        assertThat(pinnedFinal).isEqualTo(rB);

        // Verify concurrent_old_route_step event was recorded when B committed while Step 1 was active on A!
        List<String> events = jdbc.sql("SELECT type FROM run_events WHERE run_id = :id")
                .param("id", raceRunId).query(String.class).list();
        assertThat(events).contains("fallback_route_switch", "cache_affinity_broken", "concurrent_old_route_step");

        // Deterministically exercise pin_race_lost via commitWithOptionalPinSwitch expecting stale pin rA
        AdmittedAttempt raceStep = ledgerService.admitNewStep(new AdmissionCommand(
                raceRunId, "race-pin-lost-check", crypto.requestHmac("race-pin-lost-check"),
                alias, 100, 50, null)).orElseThrow();
        assertThat(ledgerService.markDispatching(raceStep.attemptId())).isTrue();
        boolean committedRace = ledgerService.commitWithOptionalPinSwitch(
                raceRunId, raceStep.stepId(), raceStep.attemptId(),
                rA, controlPlane.getRouteSnapshot(rC), true);
        assertThat(committedRace).isTrue();
        ledgerService.settlePreCommitRelease(raceRunId, raceStep.stepId(), raceStep.attemptId(),
                false, "test_cleanup", null, true);

        List<String> eventsAfter = jdbc.sql("SELECT type FROM run_events WHERE run_id = :id")
                .param("id", raceRunId).query(String.class).list();
        assertThat(eventsAfter).contains("pin_race_lost");
        assertThat(jdbc.sql("SELECT pinned_route_id FROM runs WHERE id = :id")
                .param("id", raceRunId).query(UUID.class).single()).isEqualTo(rB);
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C2b: Sweeper advisory lock contention + idle TTL expiry
    // -----------------------------------------------------------------------

    @Test
    void c2bSweeperEnforcesSingleLeaderAdvisoryLockAndIdleTtlExpiry() throws Exception {
        // 1) Advisory lock contention: hold session lock externally -> sweeper must yield leaderAcquired=false
        long lockKey = 0x524C5F5357454550L;
        try (Connection holder = ledgerDataSource.getConnection()) {
            try (PreparedStatement ps = holder.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
                ps.setLong(1, lockKey);
                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next() && rs.getBoolean(1)).isTrue();
                }
            }
            SweepStats skipped = sweeper.runSweepOnce();
            assertThat(skipped.leaderAcquired()).isFalse();

            try (PreparedStatement ps = holder.prepareStatement("SELECT pg_advisory_unlock(?)")) {
                ps.setLong(1, lockKey);
                ps.executeQuery();
            }
        }
        assertThat(sweeper.runSweepOnce().leaderAcquired()).isTrue();

        // 2) Idle TTL expiry: blocked while active attempt exists, expires once idle; admission also enforces idle TTL
        DualRouteEnv env = setupDualRouteEnv("c2idle", "m3-idle-a", "m3-idle-a", false, 2);
        var caller = authService.authenticate("Bearer " + env.orchToken());
        var run = runService.createRun(caller, new RunService.CreateRunRequest(
                "idle-agent", env.alias(), 2_000_000L, "USD", 10, 600, 60,
                false, null, null, null, false, Map.of()));

        AdmittedAttempt active = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "idle-step-1", crypto.requestHmac("idle-step-1"),
                env.alias(), 500, 100, null)).orElseThrow();
        // Force idle_expires_at into the past while an active attempt still exists
        jdbc.sql("UPDATE runs SET idle_expires_at = now() - interval '5s' WHERE id = :id")
                .param("id", run.runId())
                .update();

        // Sweeper MUST NOT expire the Run while active attempt exists!
        sweeper.runSweepOnce();
        assertThat(jdbc.sql("SELECT state FROM runs WHERE id = :id")
                .param("id", run.runId()).query(String.class).single()).isEqualTo("active");

        // Complete the active attempt (release), keep idle_expires_at in the past -> admission rejects with 409 run_expired!
        ledgerService.settlePreCommitRelease(run.runId(), active.stepId(), active.attemptId(),
                false, "done", null, true);
        try {
            ledgerService.admitNewStep(new AdmissionCommand(
                    run.runId(), "idle-step-2", crypto.requestHmac("idle-step-2"),
                    env.alias(), 500, 100, null));
            throw new AssertionError("Expected 409 run_expired on idle-expired Run");
        } catch (LedgerException ex) {
            assertThat(ex.apiError().httpStatus()).isEqualTo(409);
            assertThat(ex.apiError().code()).isEqualTo("run_expired");
        }

        // Now Sweeper expires the idle Run and records 'idle_expired' event!
        SweepStats expiredSweep = sweeper.runSweepOnce();
        assertThat(expiredSweep.runsExpired()).isGreaterThanOrEqualTo(1);
        assertThat(jdbc.sql("SELECT state FROM runs WHERE id = :id")
                .param("id", run.runId()).query(String.class).single()).isEqualTo("expired");
        assertThat(jdbc.sql("SELECT type FROM run_events WHERE run_id = :id")
                .param("id", run.runId()).query(String.class).list()).contains("idle_expired");
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C7b: Concurrent cancel vs retry claim & complete vs admit races
    // -----------------------------------------------------------------------

    @Test
    void c7bConcurrentCancelVsRetryClaimAndCompleteVsAdmitAreStrictlySerialized() throws Exception {
        DualRouteEnv env = setupDualRouteEnv("c7race", "m3-c7r-a", "m3-c7r-a", false, 3);
        var caller = authService.authenticate("Bearer " + env.orchToken());

        // Race 1: cancelRun vs claimRetryAttempt on a retryable_failed Step
        var run1 = runService.createRun(caller, new RunService.CreateRunRequest(
                "race-cancel-agent", env.alias(), 2_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));
        AdmittedAttempt first = ledgerService.admitNewStep(new AdmissionCommand(
                run1.runId(), "r-key-1", crypto.requestHmac("r-key-1"),
                env.alias(), 500, 100, null)).orElseThrow();
        assertThat(ledgerService.settlePreCommitRelease(
                run1.runId(), first.stepId(), first.attemptId(), true, "upstream_429", 429, true)).isTrue();

        CountDownLatch go1 = new CountDownLatch(1);
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<String> cancelF = exec.submit(() -> {
                go1.await();
                runService.cancelRun(caller, run1.runId());
                return "cancelled";
            });
            Future<String> retryF = exec.submit(() -> {
                go1.await();
                try {
                    AdmittedAttempt claimed = ledgerService.claimRetryAttempt(
                            run1.runId(), first.stepId(), env.alias(), 500, 100);
                    ledgerService.settlePreCommitRelease(
                            run1.runId(), claimed.stepId(), claimed.attemptId(), false, "aborted_after_cancel", null, true);
                    return "claimed";
                } catch (LedgerException e) {
                    assertThat(e.apiError().httpStatus()).isEqualTo(409);
                    return "rejected:" + e.apiError().code();
                }
            });
            go1.countDown();
            assertThat(cancelF.get(5, TimeUnit.SECONDS)).isEqualTo("cancelled");
            String retryOutcome = retryF.get(5, TimeUnit.SECONDS);
            assertThat(retryOutcome).isIn("claimed", "rejected:run_not_active");
        }
        assertThat(jdbc.sql("SELECT state FROM runs WHERE id = :id")
                .param("id", run1.runId()).query(String.class).single()).isEqualTo("cancelled");

        // Race 2: completeRun vs admitNewStep — NEVER both succeed!
        for (int round = 0; round < 5; round++) {
            var run2 = runService.createRun(caller, new RunService.CreateRunRequest(
                    "race-complete-" + round, env.alias(), 2_000_000L, "USD", 10, 600, null,
                    false, null, null, null, false, Map.of()));
            CountDownLatch go2 = new CountDownLatch(1);
            try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<Boolean> completeWon = exec.submit(() -> {
                    go2.await();
                    try {
                        runService.completeRun(caller, run2.runId());
                        return true;
                    } catch (LedgerException e) {
                        assertThat(e.apiError().code()).isEqualTo("run_has_pending_attempts");
                        return false;
                    }
                });
                Future<Boolean> admitWon = exec.submit(() -> {
                    go2.await();
                    try {
                        ledgerService.admitNewStep(new AdmissionCommand(
                                run2.runId(), "comp-step", crypto.requestHmac("comp-step"),
                                env.alias(), 500, 100, null));
                        return true;
                    } catch (LedgerException e) {
                        assertThat(e.apiError().code()).isEqualTo("run_not_active");
                        return false;
                    }
                });
                go2.countDown();
                boolean cWon = completeWon.get(5, TimeUnit.SECONDS);
                boolean aWon = admitWon.get(5, TimeUnit.SECONDS);
                // Strictly mutually exclusive: exactly one wins!
                assertThat(cWon ^ aWon).as("round %d: completeWon=%s admitWon=%s", round, cWon, aWon).isTrue();
            }
        }
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // P1-1: Sweeper CAS & FOR UPDATE SKIP LOCKED protects live/renewed/advanced Attempts
    // -----------------------------------------------------------------------

    @Test
    void p1SweeperCasDoesNotStealRenewedOrAdvancedOrRowLockedAttempts() throws Exception {
        DualRouteEnv env = setupDualRouteEnv("p1cas", "m3-cas-a", "m3-cas-a", false, 2);
        var caller = authService.authenticate("Bearer " + env.orchToken());
        var run = runService.createRun(caller, new RunService.CreateRunRequest(
                "cas-agent", env.alias(), 5_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));

        // (a) reserved -> expired -> controller advances to dispatching BEFORE Sweeper runs CAS release!
        AdmittedAttempt adv = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "cas-adv", crypto.requestHmac("cas-adv"),
                env.alias(), 500, 100, null)).orElseThrow();
        jdbc.sql("UPDATE attempts SET lease_expires_at = now() - interval '10s' WHERE id = :id")
                .param("id", adv.attemptId()).update();
        Instant cutoff = Instant.now().minusSeconds(1);
        // Controller advances reserved -> dispatching (which also refreshes lease!)
        assertThat(ledgerService.markDispatching(adv.attemptId())).isTrue();
        // Sweeper tries to release the stale 'reserved' candidate -> MUST return false and NOT touch it!
        assertThat(ledgerService.sweepReleaseExpiredReservedAttempt(
                run.runId(), adv.stepId(), adv.attemptId(), cutoff)).isFalse();
        assertThat(attemptState(adv.attemptId())).isEqualTo("dispatching");
        assertThat(stepState(adv.stepId())).isEqualTo("in_progress");

        // (b) streaming -> expired -> controller renews lease BEFORE Sweeper runs CAS unknown_hold!
        AdmittedAttempt ren = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "cas-ren", crypto.requestHmac("cas-ren"),
                env.alias(), 500, 100, null)).orElseThrow();
        assertThat(ledgerService.markDispatching(ren.attemptId())).isTrue();
        assertThat(ledgerService.markStreaming(ren.attemptId())).isTrue();
        jdbc.sql("UPDATE attempts SET lease_expires_at = now() - interval '10s' WHERE id = :id")
                .param("id", ren.attemptId()).update();
        assertThat(ledgerService.renewLease(ren.attemptId())).isTrue();
        assertThat(ledgerService.sweepMarkExpiredActiveAttemptUnknown(
                run.runId(), ren.stepId(), ren.attemptId(), cutoff, 30)).isFalse();
        assertThat(attemptState(ren.attemptId())).isEqualTo("streaming");

        // (c) Row locked concurrently -> FOR UPDATE SKIP LOCKED skips cleanly without blocking!
        AdmittedAttempt locked = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "cas-lock", crypto.requestHmac("cas-lock"),
                env.alias(), 500, 100, null)).orElseThrow();
        assertThat(ledgerService.markDispatching(locked.attemptId())).isTrue();
        jdbc.sql("UPDATE attempts SET lease_expires_at = now() - interval '10s' WHERE id = :id")
                .param("id", locked.attemptId()).update();
        try (Connection conn = ledgerDataSource.getConnection()) {
            conn.setAutoCommit(false);
            try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM attempts WHERE id = ? FOR UPDATE")) {
                ps.setObject(1, locked.attemptId());
                ps.executeQuery();
            }
            assertThat(ledgerService.sweepMarkExpiredActiveAttemptUnknown(
                    run.runId(), locked.stepId(), locked.attemptId(), Instant.now().minusSeconds(1), 30))
                    .isFalse();
            conn.rollback();
        }
        assertThat(attemptState(locked.attemptId())).isEqualTo("dispatching");

        // Cleanup active attempts so account reconciliation confirms exact parity
        ledgerService.settlePreCommitRelease(run.runId(), adv.stepId(), adv.attemptId(), false, "cleanup", null, true);
        ledgerService.settlePreCommitRelease(run.runId(), ren.stepId(), ren.attemptId(), false, "cleanup", null, true);
        ledgerService.settlePreCommitRelease(run.runId(), locked.stepId(), locked.attemptId(), false, "cleanup", null, true);
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // P1-2: Orphan in_progress Step recovery, completeRun guard & single-TX savepoint failover
    // -----------------------------------------------------------------------

    @Test
    void p1OrphanInProgressStepBlocksCompleteAndIsReconciledAndSingleTxFailoverHasNoLeak() {
        DualRouteEnv env = setupDualRouteEnv("p1orph", "m3-orph-a", "m3-orph-b", true, 3);
        // Add a tracked tenant account too so savepoint rollback is verified across multiple tiers!
        UUID tenantId = jdbc.sql("SELECT tenant_id FROM routing_policies WHERE alias = :alias")
                .param("alias", env.alias()).query(UUID.class).single();
        UUID tenantAccId = controlPlane.rotateAccountEpoch("tenant", tenantId, "USD", 50_000_000L);

        var caller = authService.authenticate("Bearer " + env.orchToken());
        var run = runService.createRun(caller, new RunService.CreateRunRequest(
                "orphan-agent", env.alias(), 2_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));

        // Simulate crash leaving Step 1 in_progress after definite retryable pre-commit release (finalizeStep=false)
        AdmittedAttempt orphanRetryable = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "orph-retry", crypto.requestHmac("orph-retry"),
                env.alias(), 500, 100, null)).orElseThrow();
        assertThat(ledgerService.settlePreCommitRelease(
                run.runId(), orphanRetryable.stepId(), orphanRetryable.attemptId(),
                true, "upstream_429", 429, false)).isTrue();
        assertThat(stepState(orphanRetryable.stepId())).isEqualTo("in_progress");

        // completeRun MUST reject while an orphan in_progress Step exists!
        try {
            runService.completeRun(caller, run.runId());
            throw new AssertionError("Expected 409 run_has_pending_attempts for orphan in_progress step");
        } catch (LedgerException e) {
            assertThat(e.apiError().httpStatus()).isEqualTo(409);
            assertThat(e.apiError().code()).isEqualTo("run_has_pending_attempts");
        }

        // Simulate crash leaving Step 2 in_progress after unknown_hold (markStepFailedIfNoActive=false)
        AdmittedAttempt orphanUnknown = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "orph-unk", crypto.requestHmac("orph-unk"),
                env.alias(), 500, 100, null)).orElseThrow();
        assertThat(ledgerService.markUnknownHold(
                run.runId(), orphanUnknown.stepId(), orphanUnknown.attemptId(),
                Instant.now().plusSeconds(60), "crash_between_tx", false)).isTrue();
        assertThat(stepState(orphanUnknown.stepId())).isEqualTo("in_progress");

        // Sweeper reconciles BOTH orphan steps: Step 1 -> retryable_failed, Step 2 -> failed!
        SweepStats sweep = sweeper.runSweepOnce();
        assertThat(sweep.orphanStepsReconciled()).isGreaterThanOrEqualTo(2);
        assertThat(stepState(orphanRetryable.stepId())).isEqualTo("retryable_failed");
        assertThat(stepState(orphanUnknown.stepId())).isEqualTo("failed");

        // Single-TX failover savepoint test: tight Run budget fits only 1 reserve; unknown_hold blocks
        // fallback B -> Tenant account MUST NOT leak reservation AND Step MUST finalize atomically!
        var tightRun = runService.createRun(caller, new RunService.CreateRunRequest(
                "tight-sp", env.alias(), 15_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));
        AdmittedAttempt first = ledgerService.admitNewStep(new AdmissionCommand(
                tightRun.runId(), "sp-key", crypto.requestHmac("sp-key"),
                env.alias(), 500, 100, null)).orElseThrow();
        FailoverTransitionResult denied = ledgerService.transitionToFallbackAttempt(
                tightRun.runId(), first.stepId(), first.attemptId(),
                false, "upstream_502", 502, Instant.now().plusSeconds(60),
                env.routeBId(), 500, 100);
        assertThat(denied).isInstanceOf(FailoverTransitionResult.Denied.class);
        assertThat(((FailoverTransitionResult.Denied) denied).error().httpStatus()).isEqualTo(402);
        assertThat(attemptState(first.attemptId())).isEqualTo("unknown_hold");
        assertThat(stepState(first.stepId())).isEqualTo("failed"); // Never stuck in_progress!
        assertThat(reconciler.verifyAccount(tenantAccId).matches()).isTrue();
        assertThat(reconciler.verifyAccount(tightRun.runAccountId()).matches()).isTrue();
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // P2-1: Non-streaming fallback incomplete usage MUST NOT switch Run pin
    // -----------------------------------------------------------------------

    @Test
    void p2NonStreamingFallbackIncompleteUsageDoesNotSwitchRunPin() throws Exception {
        String modelA = "m3-ns-pin-a";
        String modelB = "m3-ns-pin-b";
        AtomicInteger hitsA = new AtomicInteger();
        AtomicInteger hitsB = new AtomicInteger();

        UPSTREAM.register(modelA, (exchange, body, u) -> {
            if (hitsA.incrementAndGet() == 1) {
                ScriptedUpstream.sendJson(exchange, 200, """
                        {"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok-A"},"finish_reason":"stop"}],
                         "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}
                        """);
            } else {
                ScriptedUpstream.sendJson(exchange, 429, "{\"error\":{\"message\":\"busy\"}}");
            }
        });
        UPSTREAM.register(modelB, (exchange, body, u) -> {
            if (hitsB.incrementAndGet() == 1) {
                // First hit to B returns 200 WITHOUT usage -> incomplete_usage 502!
                ScriptedUpstream.sendJson(exchange, 200, """
                        {"id":"c2","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"missing-usage"},"finish_reason":"stop"}]}
                        """);
            } else {
                // Second hit to B returns complete usage -> switches pin to B!
                ScriptedUpstream.sendJson(exchange, 200, """
                        {"id":"c3","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok-B"},"finish_reason":"stop"}],
                         "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}
                        """);
            }
        });

        DualRouteEnv env = setupDualRouteEnv("p2nspin", modelA, modelB, true, 3);
        RunHandle run = createRun(env.orchToken(), env.alias(), 2_000_000L, 10, false, 600);
        String body = """
                {"model":"%s","stream":false,"max_tokens":50,"messages":[{"role":"user","content":"non-stream"}]}
                """.formatted(env.alias());

        // Step 1 pins to A
        assertThat(postChat(run.runScopedToken(), run.runId(), "ns-1", body).status()).isEqualTo(200);
        UUID runUuid = UUID.fromString(run.runId());
        assertThat(jdbc.sql("SELECT pinned_route_id FROM runs WHERE id = :id").param("id", runUuid).query(UUID.class).single())
                .isEqualTo(env.routeAId());

        // Step 2: A returns 429 -> fails over to B -> B returns 200 without usage -> 502!
        // Pin MUST remain on A, and ZERO fallback_route_switch events may be recorded!
        HttpResult badFallback = postChat(run.runScopedToken(), run.runId(), "ns-2", body);
        assertThat(badFallback.status()).isEqualTo(502);
        assertThat(jdbc.sql("SELECT pinned_route_id FROM runs WHERE id = :id").param("id", runUuid).query(UUID.class).single())
                .isEqualTo(env.routeAId());
        List<String> eventsAfterBad = jdbc.sql("SELECT type FROM run_events WHERE run_id = :id")
                .param("id", runUuid).query(String.class).list();
        assertThat(eventsAfterBad).doesNotContain("fallback_route_switch", "cache_affinity_broken");

        // Step 3: A returns 429 -> B returns complete usage -> 200 AND pin now switches to B!
        HttpResult goodFallback = postChat(run.runScopedToken(), run.runId(), "ns-3", body);
        assertThat(goodFallback.status()).isEqualTo(200);
        assertThat(goodFallback.body()).contains("ok-B");
        assertThat(jdbc.sql("SELECT pinned_route_id FROM runs WHERE id = :id").param("id", runUuid).query(UUID.class).single())
                .isEqualTo(env.routeBId());
        List<String> eventsAfterGood = jdbc.sql("SELECT type FROM run_events WHERE run_id = :id")
                .param("id", runUuid).query(String.class).list();
        assertThat(eventsAfterGood).contains("fallback_route_switch", "cache_affinity_broken");
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // P2-2: Cancel between admission and dispatch releases reserved Attempt cleanly
    // -----------------------------------------------------------------------

    @Test
    void p2CancelBeforeDispatchReleasesReservedAttemptWithoutHittingUpstream() {
        DualRouteEnv env = setupDualRouteEnv("p2canc", "m3-p2c-a", "m3-p2c-a", false, 2);
        var caller = authService.authenticate("Bearer " + env.orchToken());
        var run = runService.createRun(caller, new RunService.CreateRunRequest(
                "pre-disp-agent", env.alias(), 2_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));

        AdmittedAttempt admitted = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "pre-disp-1", crypto.requestHmac("pre-disp-1"),
                env.alias(), 500, 100, null)).orElseThrow();
        runService.cancelRun(caller, run.runId());

        DispatchResult res = ledgerService.markDispatchingChecked(
                run.runId(), admitted.stepId(), admitted.attemptId());
        assertThat(res).isEqualTo(DispatchResult.RUN_CANCELLED);
        assertThat(attemptState(admitted.attemptId())).isEqualTo("failed_pre_commit");
        assertThat(stepState(admitted.stepId())).isEqualTo("failed");
        Long reservedMicros = jdbc.sql("SELECT reserved_micros FROM budget_accounts WHERE id = :id")
                .param("id", run.runAccountId()).query(Long.class).single();
        assertThat(reservedMicros).isZero();
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // P2-3: Idle TTL stored in dedicated column, clamped to deadline_at, refreshed on fallback
    // -----------------------------------------------------------------------

    @Test
    void p2IdleTtlClampedToDeadlineStoredInColumnAndRefreshedOnFallback() {
        DualRouteEnv env = setupDualRouteEnv("p2idle", "m3-p2i-a", "m3-p2i-b", true, 3);
        var caller = authService.authenticate("Bearer " + env.orchToken());
        var run = runService.createRun(caller, new RunService.CreateRunRequest(
                "idle-clamp", env.alias(), 2_000_000L, "USD", 10, 30, 120,
                false, null, null, null, false, Map.of("user_tag", "clean")));

        Map<String, Object> row = jdbc.sql("""
                SELECT idle_ttl_seconds, idle_expires_at, deadline_at, metadata::text AS meta
                FROM runs WHERE id = :id
                """)
                .param("id", run.runId())
                .query().singleRow();
        assertThat(row.get("idle_ttl_seconds")).isEqualTo(120);
        Instant idleExp = ((Timestamp) row.get("idle_expires_at")).toInstant();
        Instant deadline = ((Timestamp) row.get("deadline_at")).toInstant();
        assertThat(idleExp).isBeforeOrEqualTo(deadline);
        assertThat(String.valueOf(row.get("meta"))).doesNotContain("_idle_ttl_seconds").contains("user_tag");

        // Push idle_expires_at back, admit Step 1, failover to Route B -> idle_expires_at refreshes & clamps to deadline!
        AdmittedAttempt first = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "idle-fb-1", crypto.requestHmac("idle-fb-1"),
                env.alias(), 500, 100, null)).orElseThrow();
        jdbc.sql("UPDATE runs SET idle_expires_at = now() + interval '5s' WHERE id = :id")
                .param("id", run.runId()).update();
        FailoverTransitionResult fb = ledgerService.transitionToFallbackAttempt(
                run.runId(), first.stepId(), first.attemptId(),
                true, "upstream_429", 429, Instant.now().plusSeconds(60),
                env.routeBId(), 500, 100);
        assertThat(fb).isInstanceOf(FailoverTransitionResult.Admitted.class);
        Instant refreshed = jdbc.sql("SELECT idle_expires_at FROM runs WHERE id = :id")
                .param("id", run.runId()).query(Timestamp.class).single().toInstant();
        assertThat(refreshed).isAfter(Instant.now().plusSeconds(10)).isBeforeOrEqualTo(deadline);

        AdmittedAttempt second = ((FailoverTransitionResult.Admitted) fb).attempt();
        ledgerService.settlePreCommitRelease(run.runId(), second.stepId(), second.attemptId(), false, "cleanup", null, true);
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    // -----------------------------------------------------------------------
    // C7c: Multi-replica LISTEN/NOTIFY cancel propagation to an independent replica listener
    // -----------------------------------------------------------------------

    @Test
    void c7cCrossReplicaListenNotifyPropagatesToSecondIndependentListener() throws Exception {
        DualRouteEnv env = setupDualRouteEnv("c7rep", "m3-rep-a", "m3-rep-a", false, 2);
        var caller = authService.authenticate("Bearer " + env.orchToken());
        var run = runService.createRun(caller, new RunService.CreateRunRequest(
                "replica-agent", env.alias(), 2_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));

        InFlightAttemptRegistry replica2Registry = new InFlightAttemptRegistry();
        RunCancellationListener replica2Listener = new RunCancellationListener(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), jdbc, replica2Registry);
        replica2Listener.start();
        try {
            // Give Replica 2's LISTEN thread a moment to establish its PGConnection
            Thread.sleep(300);

            Call dummyCall = HTTP.newCall(new Request.Builder().url(UPSTREAM.baseUrl() + "/never").build());
            AtomicReference<String> replica2CancelReason = new AtomicReference<>();
            replica2Registry.register(run.runId(), UUID.randomUUID(), dummyCall, replica2CancelReason);

            long t0 = System.currentTimeMillis();
            runService.cancelRun(caller, run.runId());

            long deadline = t0 + 2000;
            while (System.currentTimeMillis() < deadline && replica2CancelReason.get() == null) {
                Thread.sleep(20);
            }
            assertThat(replica2CancelReason.get()).isEqualTo("run_cancelled");
            assertThat(dummyCall.isCanceled()).isTrue();
            assertThat(System.currentTimeMillis() - t0).isLessThan(2000L);
        } finally {
            replica2Listener.stop();
        }
    }

    // -----------------------------------------------------------------------
    // C2c: Long-thinking silent stream stays alive past lease TTL via periodic renewal
    // -----------------------------------------------------------------------

    @Test
    void c2cLongThinkingSilentStreamRenewedAcrossLeaseTtlSurvivesSweeper() throws Exception {
        String model = "m3-long-think";
        CountDownLatch preludeSent = new CountDownLatch(1);
        CountDownLatch sweepsDone = new CountDownLatch(1);

        UPSTREAM.register(model, (exchange, body, u) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model).getBytes(StandardCharsets.UTF_8));
            out.flush();
            preludeSent.countDown();
            // Stay completely silent for > lease.ttl (2s) + grace (1s) while test runs Sweeper!
            sweepsDone.await(8, TimeUnit.SECONDS);
            out.write(OpenAiMockData.contentChunk(model, "thought-complete").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.finishChunk(model, "stop").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.usageChunk(15, 25, 40, null).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.done().getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.close();
        });

        DualRouteEnv env = setupDualRouteEnv("c2think", model, model, false, 2);
        RunHandle run = createRun(env.orchToken(), env.alias(), 2_000_000L, 10, false, 600);
        String body = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"think slowly"}]}
                """.formatted(env.alias());

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<HttpResult> resF = exec.submit(() -> postChat(run.runScopedToken(), run.runId(), "think-1", body));
            assertThat(preludeSent.await(5, TimeUnit.SECONDS)).isTrue();

            // Wait past lease.ttl (2s) + grace (1s) = 3.3s while invoking Sweeper repeatedly!
            Thread.sleep(2400);
            SweepStats midSweep1 = sweeper.runSweepOnce();
            assertThat(midSweep1.activeMovedToUnknownHold()).isZero();
            Thread.sleep(1000);
            SweepStats midSweep2 = sweeper.runSweepOnce();
            assertThat(midSweep2.activeMovedToUnknownHold()).isZero();

            sweepsDone.countDown();
            HttpResult res = resF.get(5, TimeUnit.SECONDS);
            assertThat(res.status()).isEqualTo(200);
            assertThat(res.body()).contains("thought-complete").contains("[DONE]");
        }
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    private void openReadFirstChunkAndDisconnect(RunHandle run, String idempKey, String body, String marker)
            throws IOException {
        try (Socket sock = new Socket("127.0.0.1", port)) {
            sock.setSoTimeout(5000);
            sock.getOutputStream().write(rawChatHttpRequest(run.runScopedToken(), run.runId(), idempKey, body));
            sock.getOutputStream().flush();
            InputStream in = sock.getInputStream();
            byte[] buf = new byte[4096];
            StringBuilder seen = new StringBuilder();
            while (!seen.toString().contains(marker)) {
                int n = in.read(buf);
                assertThat(n).isGreaterThan(0);
                seen.append(new String(buf, 0, n, StandardCharsets.UTF_8));
            }
        }
    }

    private void waitForStepState(UUID runId, String idempKey, String expected, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        String last = "";
        while (System.currentTimeMillis() < deadline) {
            last = jdbc.sql("SELECT state FROM steps WHERE run_id = :runId AND idempotency_key = :key")
                    .param("runId", runId)
                    .param("key", idempKey)
                    .query(String.class)
                    .optional()
                    .orElse("");
            if (expected.equals(last)) {
                return;
            }
            Thread.sleep(40);
        }
        assertThat(last).as("step %s state", idempKey).isEqualTo(expected);
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private String stepState(UUID stepId) {
        return jdbc.sql("SELECT state FROM steps WHERE id = :id").param("id", stepId).query(String.class).single();
    }

    private String attemptState(UUID attemptId) {
        return jdbc.sql("SELECT state FROM attempts WHERE id = :id").param("id", attemptId).query(String.class).single();
    }

    private DualRouteEnv setupDualRouteEnv(
            String prefix, String modelA, String modelB, boolean allowFallback, int maxAttempts) {
        UUID tenantId = controlPlane.createTenant(prefix + "-t-" + UUID.randomUUID());
        UUID projectId = controlPlane.createProject(tenantId, prefix + "-p");
        UUID providerId = controlPlane.createProvider(prefix + "-prov-" + UUID.randomUUID(),
                UPSTREAM.baseUrl(), "sk-up", 30_000);
        UUID pbId = controlPlane.createPriceBook(prefix + "-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 100_000_000L, 1_000_000L, 10_000_000L);
        String routeAName = prefix + "-route-a";
        String routeBName = prefix + "-route-b";
        UUID routeAId = controlPlane.createRoute(providerId, routeAName, modelA,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "domain-a");
        UUID routeBId = modelA.equals(modelB)
                ? routeAId
                : controlPlane.createRoute(providerId, routeBName, modelB,
                        TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "domain-b");
        String alias = prefix + "-alias-" + UUID.randomUUID().toString().substring(0, 6);
        List<UUID> candidates = routeAId.equals(routeBId) ? List.of(routeAId) : List.of(routeAId, routeBId);
        controlPlane.createRoutingPolicy(tenantId, prefix + "-pol", alias, allowFallback, maxAttempts,
                false, 2048, 8192, 256, "off", 8, 3, candidates);
        MintedApiKey orch = controlPlane.createApiKey(tenantId, projectId, prefix + "-orch",
                List.of("runs:create", "chat:invoke", "runs:read", "runs:cancel"),
                null, null, null, null, null, null);
        return new DualRouteEnv(alias, orch.rawToken(), routeAId, routeBId, routeAName, routeBName);
    }

    private RunHandle createRun(
            String orchToken, String alias, long limitMicros, int maxSteps, boolean capture, int deadlineSec)
            throws IOException {
        String req = """
                {"agent":"m3-agent","budget":{"limit_micros":%d,"currency":"USD"},
                 "limits":{"max_steps":%d,"deadline_seconds":%d},
                 "routing":{"alias":"%s","mode":"pin"},
                 "capture":{"response":%s},
                 "mint_run_scoped_key":true}
                """.formatted(limitMicros, maxSteps, deadlineSec, alias, capture);
        HttpResult res = postRaw("/v1/runs", orchToken, Map.of(), req);
        assertThat(res.status()).as("createRun body=%s", res.body()).isEqualTo(201);
        Map<String, Object> parsed = CanonicalJson.parseObject(res.body());
        return new RunHandle(
                CanonicalJson.string(parsed.get("id")),
                CanonicalJson.string(parsed.get("run_scoped_key")));
    }

    private HttpResult postChat(String token, String runId, String idempotencyKey, String body) throws IOException {
        return postRaw("/v1/chat/completions", token,
                Map.of("X-Run-Id", runId, "Idempotency-Key", idempotencyKey), body);
    }

    private HttpResult postRaw(String path, String token, Map<String, String> extraHeaders, String body)
            throws IOException {
        Request.Builder b = new Request.Builder()
                .url("http://127.0.0.1:" + port + path)
                .header("Authorization", "Bearer " + token)
                .post(okhttp3.RequestBody.create(body, JSON));
        extraHeaders.forEach(b::header);
        try (Response resp = HTTP.newCall(b.build()).execute()) {
            String respBody = resp.body() == null ? "" : resp.body().string();
            return new HttpResult(resp.code(), resp.headers(), respBody);
        }
    }

    private static byte[] rawChatHttpRequest(String token, String runId, String idempKey, String jsonBody) {
        byte[] body = jsonBody.getBytes(StandardCharsets.UTF_8);
        String head = "POST /v1/chat/completions HTTP/1.1\r\n"
                + "Host: 127.0.0.1\r\n"
                + "Authorization: Bearer " + token + "\r\n"
                + "X-Run-Id: " + runId + "\r\n"
                + "Idempotency-Key: " + idempKey + "\r\n"
                + "Content-Type: application/json\r\n"
                + "Content-Length: " + body.length + "\r\n"
                + "Connection: close\r\n\r\n";
        byte[] headBytes = head.getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[headBytes.length + body.length];
        System.arraycopy(headBytes, 0, out, 0, headBytes.length);
        System.arraycopy(body, 0, out, headBytes.length, body.length);
        return out;
    }

    private record DualRouteEnv(
            String alias, String orchToken, UUID routeAId, UUID routeBId, String routeAName, String routeBName) {
    }

    private record RunHandle(String runId, String runScopedToken) {
    }

    private record HttpResult(int status, okhttp3.Headers headers, String body) {
        String header(String name) {
            return headers.get(name);
        }
    }
}
