package com.runledger.gateway;

import com.openai.client.OpenAIClient;
import com.openai.client.okhttp.OpenAIOkHttpClient;
import com.openai.models.chat.completions.ChatCompletionCreateParams;
import com.runledger.capture.CaptureService;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.harness.OpenAiMockData;
import com.runledger.harness.ScriptedUpstream;
import com.runledger.ledger.LedgerReconciler;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.TerminalMode;
import com.runledger.security.CryptoService;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Full end-to-end M2 governed gateway tests on real Tomcat + PostgreSQL 16 + ScriptedUpstream +
 * real OpenAI Java SDK: C3 (concurrent idempotency, retryable_failed claim, encrypted capture),
 * C6b (capture encryption/AAD/pool isolation), C11 (concurrent first-step pin + tools hash),
 * C11b (Loop Guard warn/block + SDK no-retry), C12 (run-scoped key & multi-run Project cap).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class GovernedGatewayIntegrationTest {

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
        registry.add("runledger.capture.max-bytes", () -> "4096");
    }

    @LocalServerPort
    int port;

    @Autowired ControlPlaneService controlPlane;
    @Autowired LedgerReconciler reconciler;
    @Autowired CaptureService captureService;
    @Autowired CryptoService crypto;
    @Autowired JdbcClient jdbc;

    @AfterAll
    static void stopUpstream() {
        UPSTREAM.close();
    }

    @Test
    void c3AndC6bConcurrentIdempotencyEncryptedCaptureReplayAndDisabledCapture409() throws Exception {
        String upstreamModel = "m2-c3-model";
        AtomicInteger upstreamHits = new AtomicInteger();
        UPSTREAM.register(upstreamModel, (exchange, body, u) -> {
            upstreamHits.incrementAndGet();
            Thread.sleep(150);
            ScriptedUpstream.sendJson(exchange, 200,
                    OpenAiMockData.nonStreamingResponse(upstreamModel, "secret-answer-42"));
        });

        Env env = setupEnv("c3", upstreamModel, null, null, "warn");
        RunHandle run = createRun(env.orchToken(), env.alias(), 500_000L, 1, true, null, true);

        String reqBody = """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"ping"}]}
                """.formatted(env.alias());

        // 25 concurrent same-key requests -> exactly 1 upstream hit!
        CountDownLatch gate = new CountDownLatch(1);
        List<HttpResult> results = java.util.Collections.synchronizedList(new ArrayList<>());
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 25; i++) {
                futures.add(pool.submit(() -> {
                    try {
                        gate.await();
                        results.add(postChat(run.runScopedToken(), run.runId(), "same-key-1", reqBody));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            gate.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        }

        assertThat(upstreamHits.get()).isEqualTo(1);
        assertThat(results).anyMatch(r -> r.status() == 200 && r.body().contains("secret-answer-42"));
        assertThat(results).allSatisfy(r -> {
            assertThat(r.status()).isIn(200, 409);
            if (r.status() == 409) {
                assertThat(r.header("x-should-retry")).isEqualTo("true");
                assertThat(r.body()).contains("step_in_progress");
            }
        });

        // Verify capture ciphertext is encrypted in Postgres & AAD tamper fails
        byte[] ciphertext = jdbc.sql("""
                SELECT sr.ciphertext FROM step_responses sr
                JOIN steps s ON s.id = sr.step_id
                WHERE s.run_id = :runId AND s.idempotency_key = 'same-key-1'
                """)
                .param("runId", UUID.fromString(run.runId()))
                .query((rs, n) -> rs.getBytes("ciphertext"))
                .single();
        assertThat(new String(ciphertext, StandardCharsets.UTF_8)).doesNotContain("secret-answer-42");
        assertThatThrownBy(() -> crypto.decrypt(ciphertext, "wrong-aad".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalStateException.class);

        // max_steps=1 is now exhausted! Same-key retry MUST replay 200 (not 409 max_steps_exceeded) with 0 new hits!
        HttpResult replayed = postChat(run.runScopedToken(), run.runId(), "same-key-1", reqBody);
        assertThat(replayed.status()).isEqualTo(200);
        assertThat(replayed.header("Idempotency-Replayed")).isEqualTo("true");
        assertThat(replayed.body()).contains("secret-answer-42");
        assertThat(upstreamHits.get()).isEqualTo(1);

        // Same key with DIFFERENT payload -> 409 idempotency_key_reuse + x-should-retry: false
        HttpResult reuse = postChat(run.runScopedToken(), run.runId(), "same-key-1",
                """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"different"}]}
                """.formatted(env.alias()));
        assertThat(reuse.status()).isEqualTo(409);
        assertThat(reuse.header("x-should-retry")).isEqualTo("false");
        assertThat(reuse.body()).contains("idempotency_key_reuse");

        // Run with capture=false -> retrying succeeded key returns 409 step_already_succeeded + false
        RunHandle noCapRun = createRun(env.orchToken(), env.alias(), 500_000L, 5, false, null, true);
        HttpResult ok = postChat(noCapRun.runScopedToken(), noCapRun.runId(), "nc-1", reqBody);
        assertThat(ok.status()).isEqualTo(200);
        HttpResult dup = postChat(noCapRun.runScopedToken(), noCapRun.runId(), "nc-1", reqBody);
        assertThat(dup.status()).isEqualTo(409);
        assertThat(dup.header("x-should-retry")).isEqualTo("false");
        assertThat(dup.body()).contains("step_already_succeeded");

        // C6b: oversize response (> 4096 configured in test) skips capture without breaking 200/settlement!
        String bigModel = "m2-c6b-big";
        String bigText = "X".repeat(6000);
        UPSTREAM.register(bigModel, (exchange, body, u) -> ScriptedUpstream.sendJson(
                exchange, 200, OpenAiMockData.nonStreamingResponse(bigModel, bigText)));
        Env bigEnv = setupEnv("c6b", bigModel, null, null, "off");
        RunHandle bigRun = createRun(bigEnv.orchToken(), bigEnv.alias(), 500_000L, 5, true, null, true);
        long skippedBefore = captureService.skippedCount();
        HttpResult bigResp = postChat(bigRun.runScopedToken(), bigRun.runId(), "big-1",
                """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"big"}]}
                """.formatted(bigEnv.alias()));
        assertThat(bigResp.status()).isEqualTo(200);
        assertThat(bigResp.body()).contains(bigText);
        assertThat(captureService.skippedCount()).isGreaterThan(skippedBefore);
        HttpResult bigRetry = postChat(bigRun.runScopedToken(), bigRun.runId(), "big-1",
                """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"big"}]}
                """.formatted(bigEnv.alias()));
        assertThat(bigRetry.status()).isEqualTo(409);
        assertThat(bigRetry.body()).contains("step_already_succeeded");
    }

    @Test
    void c3RetryableFailedAllowsSingleAtomicConcurrentClaim() throws Exception {
        String upstreamModel = "m2-c3-retry";
        AtomicInteger callSeq = new AtomicInteger();
        UPSTREAM.register(upstreamModel, (exchange, body, u) -> {
            int n = callSeq.incrementAndGet();
            if (n == 1) {
                ScriptedUpstream.sendJson(exchange, 429, "{\"error\":{\"message\":\"rate limited\"}}");
            } else {
                Thread.sleep(100);
                ScriptedUpstream.sendJson(exchange, 200,
                        OpenAiMockData.nonStreamingResponse(upstreamModel, "recovered-ok"));
            }
        });

        Env env = setupEnv("c3retry", upstreamModel, null, null, "off");
        RunHandle run = createRun(env.orchToken(), env.alias(), 500_000L, 5, true, null, true);
        String body = """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"retry me"}]}
                """.formatted(env.alias());

        // Attempt 1 gets 429 -> full release & Step = retryable_failed
        HttpResult first = postChat(run.runScopedToken(), run.runId(), "r-key", body);
        assertThat(first.status()).isEqualTo(429);
        assertThat(first.header("x-should-retry")).isEqualTo("true");

        // 15 concurrent retries -> only 1 wins atomic claim and hits upstream!
        CountDownLatch gate = new CountDownLatch(1);
        List<HttpResult> retries = java.util.Collections.synchronizedList(new ArrayList<>());
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 15; i++) {
                futures.add(pool.submit(() -> {
                    try {
                        gate.await();
                        retries.add(postChat(run.runScopedToken(), run.runId(), "r-key", body));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            gate.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        }

        assertThat(callSeq.get()).isEqualTo(2); // 1 initial 429 + 1 winning retry!
        assertThat(retries).anyMatch(r -> r.status() == 200 && r.body().contains("recovered-ok"));
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    @Test
    void c11ConcurrentFirstStepSharesSinglePinAndReorderedToolsRecordEvent() throws Exception {
        String upstreamModel = "m2-c11-pin";
        UPSTREAM.register(upstreamModel, (exchange, body, u) -> ScriptedUpstream.sendJson(
                exchange, 200, OpenAiMockData.nonStreamingResponse(upstreamModel, "ok")));

        Env env = setupEnv("c11", upstreamModel, null, null, "off");
        RunHandle run = createRun(env.orchToken(), env.alias(), 5_000_000L, 20, true, null, true);

        String toolsAB = """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"hi"}],
                 "tools":[{"type":"function","function":{"name":"a"}},{"type":"function","function":{"name":"b"}}]}
                """.formatted(env.alias());

        CountDownLatch gate = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<HttpResult>> futures = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    gate.await();
                    return postChat(run.runScopedToken(), run.runId(), "fan-" + idx, toolsAB);
                }));
            }
            gate.countDown();
            for (Future<HttpResult> f : futures) {
                assertThat(f.get().status()).isEqualTo(200);
            }
        }

        Integer pinEvents = jdbc.sql("""
                SELECT COUNT(*) FROM run_events WHERE run_id = :runId AND type = 'route_pinned'
                """)
                .param("runId", UUID.fromString(run.runId()))
                .query(Integer.class)
                .single();
        assertThat(pinEvents).isEqualTo(1);

        // Reorder tools [b, a] -> must record tool_schema_changed!
        String toolsBA = """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"hi"}],
                 "tools":[{"type":"function","function":{"name":"b"}},{"type":"function","function":{"name":"a"}}]}
                """.formatted(env.alias());
        HttpResult reordered = postChat(run.runScopedToken(), run.runId(), "fan-reorder", toolsBA);
        assertThat(reordered.status()).isEqualTo(200);

        Integer schemaEvents = jdbc.sql("""
                SELECT COUNT(*) FROM run_events WHERE run_id = :runId AND type = 'tool_schema_changed'
                """)
                .param("runId", UUID.fromString(run.runId()))
                .query(Integer.class)
                .single();
        assertThat(schemaEvents).isEqualTo(1);
    }

    @Test
    void c11bRunawayLoopGuardWarnAndBlockWithRealOpenAiJavaSdk() throws Exception {
        String upstreamModel = "m2-c11b-loop";
        AtomicInteger upstreamCalls = new AtomicInteger();
        UPSTREAM.register(upstreamModel, (exchange, body, u) -> {
            int n = upstreamCalls.incrementAndGet();
            // Alternate JSON key order across steps to prove canonical JSON fingerprinting
            String args = (n % 2 == 0) ? "{\"b\":2,\"a\":1}" : "{\"a\":1,\"b\":2}";
            ScriptedUpstream.sendSseChunks(exchange, List.of(
                    OpenAiMockData.rolePrelude(upstreamModel),
                    OpenAiMockData.toolCallStartChunk(upstreamModel, 0, "call_" + n, "search", args),
                    OpenAiMockData.finishChunk(upstreamModel, "tool_calls"),
                    OpenAiMockData.usageChunk(20, 10, 30, null),
                    OpenAiMockData.done()));
        });

        Env env = setupEnv("c11b", upstreamModel, null, null, "warn");
        String streamReq = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"loop"}]}
                """.formatted(env.alias());

        // 1) WARN mode: steps 1..3 trigger loop_suspected; step 4 succeeds with X-RunLedger-Loop-Signal header
        RunHandle warnRun = createRun(env.orchToken(), env.alias(), 5_000_000L, 10, true, "warn", true);
        for (int i = 1; i <= 3; i++) {
            HttpResult r = postChat(warnRun.runScopedToken(), warnRun.runId(), "w-" + i, streamReq);
            assertThat(r.status()).isEqualTo(200);
        }
        HttpResult warnStep4 = postChat(warnRun.runScopedToken(), warnRun.runId(), "w-4", streamReq);
        assertThat(warnStep4.status()).isEqualTo(200);
        assertThat(warnStep4.header("X-RunLedger-Loop-Signal")).contains("repeated_tool_call");

        // 2) BLOCK mode: steps 1..3 set loop_blocked_at; step 4 via real OpenAI Java SDK (maxRetries=2)
        //    gets 409 run_loop_detected + x-should-retry:false -> SDK sends ONLY ONCE, 0 new upstream hits!
        RunHandle blockRun = createRun(env.orchToken(), env.alias(), 5_000_000L, 10, true, "block", true);
        for (int i = 1; i <= 3; i++) {
            HttpResult r = postChat(blockRun.runScopedToken(), blockRun.runId(), "b-" + i, streamReq);
            assertThat(r.status()).isEqualTo(200);
        }
        int hitsBeforeBlock = upstreamCalls.get();

        OpenAIClient sdk = OpenAIOkHttpClient.builder()
                .apiKey(blockRun.runScopedToken())
                .baseUrl("http://127.0.0.1:" + port + "/v1")
                .maxRetries(2)
                .timeout(Duration.ofSeconds(10))
                .build();

        assertThatThrownBy(() -> sdk.chat().completions().create(ChatCompletionCreateParams.builder()
                .model(env.alias())
                .maxTokens(100L)
                .addUserMessage("loop")
                .putAdditionalHeader("X-Run-Id", blockRun.runId())
                .putAdditionalHeader("Idempotency-Key", "b-4")
                .build()))
                .isInstanceOf(com.openai.errors.OpenAIServiceException.class)
                .satisfies(ex -> {
                    com.openai.errors.OpenAIServiceException svcEx = (com.openai.errors.OpenAIServiceException) ex;
                    assertThat(svcEx.statusCode()).isEqualTo(409);
                    assertThat(svcEx.code()).contains("run_loop_detected");
                });

        assertThat(upstreamCalls.get()).isEqualTo(hitsBeforeBlock); // Zero upstream calls on blocked Step 4!

        // Same-key capture replay of Step 1 MUST still work even while loop_blocked_at is set (ADR-0004/0008)!
        HttpResult replayedWhileBlocked = postChat(blockRun.runScopedToken(), blockRun.runId(), "b-1", streamReq);
        assertThat(replayedWhileBlocked.status()).isEqualTo(200);
        assertThat(replayedWhileBlocked.header("Idempotency-Replayed")).isEqualTo("true");
        assertThat(upstreamCalls.get()).isEqualTo(hitsBeforeBlock);
    }

    @Test
    void c12TrustBoundaryRunScopedKeyCannotCreateOrCrossRunsAndProjectCapBoundsMultipleRuns() throws Exception {
        String upstreamModel = "m2-c12-trust";
        UPSTREAM.register(upstreamModel, (exchange, body, u) -> ScriptedUpstream.sendJson(
                exchange, 200, OpenAiMockData.nonStreamingResponse(upstreamModel, "ok")));

        // Shared Project cap = 300_000 micros; each step reserves ~200_000 micros
        Env env = setupEnv("c12", upstreamModel, null, 300_000L, "off");
        RunHandle run1 = createRun(env.orchToken(), env.alias(), 1_000_000L, 10, true, null, true);
        RunHandle run2 = createRun(env.orchToken(), env.alias(), 1_000_000L, 10, true, null, true);

        // Run-scoped key CANNOT create a new Run -> 403
        HttpResult createAttempt = postRaw("/v1/runs", run1.runScopedToken(), Map.of(), """
                {"agent":"rogue","budget":{"limit_micros":100000},"limits":{"max_steps":5,"deadline_seconds":60},
                 "routing":{"alias":"%s"}}
                """.formatted(env.alias()));
        assertThat(createAttempt.status()).isEqualTo(403);

        // Run-scoped key for run1 CANNOT invoke run2 -> 403
        String chatBody = """
                {"model":"%s","max_tokens":1500,"messages":[{"role":"user","content":"hi"}]}
                """.formatted(env.alias());
        HttpResult crossRun = postChat(run1.runScopedToken(), run2.runId(), "cross-1", chatBody);
        assertThat(crossRun.status()).isEqualTo(403);

        // Run1 and Run2 share Project cap (300_000): reserve > 150_000 on run1 then large reserve on run2 -> 402 project_budget_exceeded!
        // With $10/M input and $100/M output, max_tokens=2000 reserves > 200_000 micros -> 2nd run hits project cap if 1st spent enough,
        // or test directly with reserve=250_000 exceeding remaining project cap after run1 settles:
        HttpResult r1 = postChat(run1.runScopedToken(), run1.runId(), "p-1", chatBody);
        assertThat(r1.status()).isEqualTo(200);

        // Now ask for max_tokens=3000 (output reserve 300_000 > remaining project cap < 300_000) on run2 -> 402 project_budget_exceeded!
        String bigReserveBody = """
                {"model":"%s","max_tokens":3000,"messages":[{"role":"user","content":"hi"}]}
                """.formatted(env.alias());
        HttpResult r2 = postChat(run2.runScopedToken(), run2.runId(), "p-2", bigReserveBody);
        assertThat(r2.status()).isEqualTo(402);
        assertThat(r2.body()).contains("project_budget_exceeded");
    }

    @Test
    void p0CrossTenantAndCrossProjectIsolationRunsBeforeIdempotencyAndCaptureAndEnforcesScopes() throws Exception {
        String upstreamModel = "m2-p0-iso";
        UPSTREAM.register(upstreamModel, (exchange, body, u) -> ScriptedUpstream.sendJson(
                exchange, 200, OpenAiMockData.nonStreamingResponse(upstreamModel, "tenant-a-secret")));

        UUID tenantA = controlPlane.createTenant("iso-ta-" + UUID.randomUUID());
        UUID projectA1 = controlPlane.createProject(tenantA, "p-a1");
        UUID projectA2 = controlPlane.createProject(tenantA, "p-a2");
        UUID tenantB = controlPlane.createTenant("iso-tb-" + UUID.randomUUID());
        UUID projectB1 = controlPlane.createProject(tenantB, "p-b1");

        UUID providerId = controlPlane.createProvider("iso-prov-" + UUID.randomUUID(),
                UPSTREAM.baseUrl(), "sk-up", 30_000);
        UUID pbId = controlPlane.createPriceBook("iso-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 100_000_000L, 1_000_000L, 10_000_000L);
        UUID routeId = controlPlane.createRoute(providerId, "iso-route", upstreamModel,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "mock:domain");
        String alias = "iso-alias-" + UUID.randomUUID().toString().substring(0, 6);
        controlPlane.createRoutingPolicy(tenantA, "iso-pol", alias, false, 2,
                false, 2048, 8192, 256, "off", 8, 3, List.of(routeId));

        MintedApiKey keyA1 = controlPlane.createApiKey(tenantA, projectA1, "a1-full",
                List.of("runs:create", "chat:invoke", "runs:read", "runs:cancel"),
                null, null, null, null, null, null);
        MintedApiKey keyA2 = controlPlane.createApiKey(tenantA, projectA2, "a2-full",
                List.of("runs:create", "chat:invoke", "runs:read", "runs:cancel"),
                null, null, null, null, null, null);
        MintedApiKey keyA1NoReadOrCancel = controlPlane.createApiKey(tenantA, projectA1, "a1-create-only",
                List.of("runs:create", "chat:invoke"),
                null, null, null, null, null, null);
        MintedApiKey keyB1 = controlPlane.createApiKey(tenantB, projectB1, "b1-full",
                List.of("runs:create", "chat:invoke", "runs:read", "runs:cancel"),
                null, null, null, null, null, null);

        RunHandle runA1 = createRun(keyA1.rawToken(), alias, 500_000L, 10, true, null, false);
        String chatBody = """
                {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"secret"}]}
                """.formatted(alias);
        HttpResult ok = postChat(keyA1.rawToken(), runA1.runId(), "shared-idemp-key", chatBody);
        assertThat(ok.status()).isEqualTo(200);

        // 1) Tenant B key with exact same X-Run-Id + Idempotency-Key + body MUST get 403 (NO capture replay!)
        HttpResult crossTenantReplay = postChat(keyB1.rawToken(), runA1.runId(), "shared-idemp-key", chatBody);
        assertThat(crossTenantReplay.status()).isEqualTo(403);
        assertThat(crossTenantReplay.body()).doesNotContain("tenant-a-secret");

        // 2) Tenant B key with new key MUST get 403 (cannot debit Tenant A's run!)
        HttpResult crossTenantNew = postChat(keyB1.rawToken(), runA1.runId(), "evil-step", chatBody);
        assertThat(crossTenantNew.status()).isEqualTo(403);

        // 3) Same tenant, DIFFERENT project key (Project A2) MUST get 403 on chat, getRun, complete, cancel!
        assertThat(postChat(keyA2.rawToken(), runA1.runId(), "shared-idemp-key", chatBody).status()).isEqualTo(403);
        assertThat(getRaw("/v1/runs/" + runA1.runId(), keyA2.rawToken()).status()).isEqualTo(403);
        assertThat(postRaw("/v1/runs/" + runA1.runId() + "/complete", keyA2.rawToken(), Map.of(), "{}").status())
                .isEqualTo(403);
        assertThat(postRaw("/v1/runs/" + runA1.runId() + "/cancel", keyA2.rawToken(), Map.of(), "{}").status())
                .isEqualTo(403);

        // 4) Scope enforcement: key without runs:read cannot GET run; key without runs:cancel cannot cancel!
        assertThat(getRaw("/v1/runs/" + runA1.runId(), keyA1NoReadOrCancel.rawToken()).status()).isEqualTo(403);
        assertThat(postRaw("/v1/runs/" + runA1.runId() + "/cancel", keyA1NoReadOrCancel.rawToken(), Map.of(), "{}").status())
                .isEqualTo(403);
        assertThat(getRaw("/v1/runs/" + runA1.runId(), keyA1.rawToken()).status()).isEqualTo(200);
    }

    @Test
    void p1DualMaxTokensStrippedToSingleControlledFieldAndIncompleteUsageIsChargedConservatively() throws Exception {
        String upstreamModel = "m2-p1-dual-max";
        java.util.concurrent.atomic.AtomicReference<String> seenBody = new java.util.concurrent.atomic.AtomicReference<>();
        UPSTREAM.register(upstreamModel, (exchange, body, u) -> {
            seenBody.set(body);
            ScriptedUpstream.sendJson(exchange, 200,
                    OpenAiMockData.nonStreamingResponse(upstreamModel, "ok"));
        });

        Env env = setupEnv("p1dual", upstreamModel, null, null, "off");
        RunHandle run = createRun(env.orchToken(), env.alias(), 5_000_000L, 10, true, null, true);

        // Send BOTH max_tokens (large) and max_completion_tokens (120) -> upstream must ONLY receive max_completion_tokens=120!
        String dualBody = """
                {"model":"%s","max_tokens":7000,"max_completion_tokens":120,"messages":[{"role":"user","content":"hi"}]}
                """.formatted(env.alias());
        HttpResult ok = postChat(run.runScopedToken(), run.runId(), "dual-1", dualBody);
        assertThat(ok.status()).isEqualTo(200);
        Map<String, Object> sent = CanonicalJson.parseObject(seenBody.get());
        assertThat(sent).containsKey("max_completion_tokens").doesNotContainKey("max_tokens");
        assertThat(((Number) sent.get("max_completion_tokens")).intValue()).isEqualTo(120);

        // Missing total_tokens in streaming usage chunk -> NOT actual_usage, settled conservatively as incomplete_usage!
        String partialUsageModel = "m2-p1-partial-usage";
        UPSTREAM.register(partialUsageModel, (exchange, body, u) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(partialUsageModel),
                OpenAiMockData.contentChunk(partialUsageModel, "hello"),
                OpenAiMockData.finishChunk(partialUsageModel, "stop"),
                OpenAiMockData.sse("{\"id\":\"u\",\"object\":\"chat.completion.chunk\",\"created\":1,"
                        + "\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":10}}"),
                OpenAiMockData.done())));
        Env env2 = setupEnv("p1part", partialUsageModel, null, null, "off");
        RunHandle run2 = createRun(env2.orchToken(), env2.alias(), 5_000_000L, 10, true, null, true);
        String streamReq = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}
                """.formatted(env2.alias());
        HttpResult partialResp = postChat(run2.runScopedToken(), run2.runId(), "part-1", streamReq);
        assertThat(partialResp.status()).isEqualTo(200);
        assertThat(partialResp.body()).doesNotContain("[DONE]").contains("runledger_stream_error");

        String settlementReason = jdbc.sql("""
                SELECT settlement_reason FROM attempts WHERE run_id = :runId
                """)
                .param("runId", UUID.fromString(run2.runId()))
                .query(String.class)
                .single();
        assertThat(settlementReason).isEqualTo("incomplete_usage");
        assertThat(reconciler.verifyAllAccounts()).allMatch(LedgerReconciler.AccountRebuildResult::matches);
    }

    @Test
    void p1FirstSemanticTimeoutAndP2CreateRunValidation() throws Exception {
        // Test strict P2 CreateRun validation (no 500 NPE / DB CHECK violations!)
        Env env = setupEnv("p2val", "unused-model", null, null, "off");
        assertThat(postRaw("/v1/runs", env.orchToken(), Map.of(), """
                {"agent":"a","budget":{"limit_micros":"not-a-number"},"limits":{"max_steps":5,"deadline_seconds":60},
                 "routing":{"alias":"%s"}}
                """.formatted(env.alias())).status()).isEqualTo(400);
        assertThat(postRaw("/v1/runs", env.orchToken(), Map.of(), """
                {"agent":"a","budget":{"limit_micros":100},"limits":{"max_steps":5,"deadline_seconds":60,"idle_ttl_seconds":-5},
                 "routing":{"alias":"%s"}}
                """.formatted(env.alias())).status()).isEqualTo(400);
        assertThat(postRaw("/v1/runs", env.orchToken(), Map.of(), """
                {"agent":"a","budget":{"limit_micros":100},"limits":{"max_steps":5,"deadline_seconds":60},
                 "routing":{"alias":"%s"},"loop_guard":{"mode":"invalid_mode"}}
                """.formatted(env.alias())).status()).isEqualTo(400);
        assertThat(postRaw("/v1/runs", env.orchToken(), Map.of(), """
                {"agent":"a","budget":{"limit_micros":100},"limits":{"max_steps":5,"deadline_seconds":60},
                 "routing":{"alias":"%s"},"capture":{"response":null}}
                """.formatted(env.alias())).status()).isEqualTo(400);
        assertThat(postRaw("/v1/runs", env.orchToken(), Map.of(), """
                {"agent":"a","budget":{"limit_micros":100},"limits":{"max_steps":5,"deadline_seconds":60},
                 "routing":{"alias":"%s"},"metadata":"not-an-object"}
                """.formatted(env.alias())).status()).isEqualTo(400);

        // Test P1 first_semantic_timeout wiring: policy sets 300ms first_semantic_timeout, upstream stalls after prelude
        String slowModel = "m2-p1-slow-prelude";
        UPSTREAM.register(slowModel, (exchange, body, u) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write(OpenAiMockData.rolePrelude(slowModel).getBytes(StandardCharsets.UTF_8));
            exchange.getResponseBody().flush();
            Thread.sleep(2500);
        });
        Env slowEnv = setupEnv("p1slow", slowModel, null, null, "off");
        jdbc.sql("UPDATE routing_policies SET first_semantic_timeout_ms = 300 WHERE alias = :alias")
                .param("alias", slowEnv.alias())
                .update();
        controlPlane.invalidateCaches();

        RunHandle slowRun = createRun(slowEnv.orchToken(), slowEnv.alias(), 1_000_000L, 5, false, null, true);
        HttpResult timedOut = postChat(slowRun.runScopedToken(), slowRun.runId(), "slow-1", """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}
                """.formatted(slowEnv.alias()));
        assertThat(timedOut.status()).isEqualTo(504);
        assertThat(timedOut.header("x-should-retry")).isEqualTo("false");

        String state = jdbc.sql("SELECT state FROM attempts WHERE run_id = :runId")
                .param("runId", UUID.fromString(slowRun.runId()))
                .query(String.class)
                .single();
        assertThat(state).isEqualTo("unknown_hold");
    }

    @Test
    void p1SettlementLostAfterReclaimDoesNotSend200DoneOrWriteCapture() throws Exception {
        // 1) Non-streaming path: attempt is reclaimed into unknown_hold before upstream finishes -> 409, no capture!
        String nonStreamModel = "m2-p1-reclaim-nonstream";
        CountDownLatch inUpstream = new CountDownLatch(1);
        CountDownLatch releaseUpstream = new CountDownLatch(1);
        UPSTREAM.register(nonStreamModel, (exchange, body, u) -> {
            inUpstream.countDown();
            releaseUpstream.await();
            ScriptedUpstream.sendJson(exchange, 200,
                    OpenAiMockData.nonStreamingResponse(nonStreamModel, "should-not-commit"));
        });

        Env env = setupEnv("p1reclaim", nonStreamModel, null, null, "off");
        RunHandle run = createRun(env.orchToken(), env.alias(), 1_000_000L, 5, true, null, true);

        Future<HttpResult> nonStreamFuture;
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            nonStreamFuture = exec.submit(() -> postChat(run.runScopedToken(), run.runId(), "ns-reclaim", """
                    {"model":"%s","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}
                    """.formatted(env.alias())));

            assertThat(inUpstream.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            // Simulate concurrent Sweeper moving attempt to unknown_hold
            UUID attemptId = jdbc.sql("SELECT id FROM attempts WHERE run_id = :runId")
                    .param("runId", UUID.fromString(run.runId()))
                    .query(UUID.class)
                    .single();
            jdbc.sql("UPDATE attempts SET state = 'unknown_hold', resolve_after = now() + interval '60s', lease_expires_at = NULL WHERE id = :id")
                    .param("id", attemptId)
                    .update();
            releaseUpstream.countDown();

            HttpResult resp = nonStreamFuture.get();
            assertThat(resp.status()).isEqualTo(409);
            assertThat(resp.header("x-should-retry")).isEqualTo("false");
            assertThat(resp.body()).contains("attempt_settlement_lost");
        }
        Integer captures = jdbc.sql("""
                SELECT COUNT(*) FROM step_responses sr JOIN steps s ON s.id = sr.step_id WHERE s.run_id = :runId
                """)
                .param("runId", UUID.fromString(run.runId()))
                .query(Integer.class)
                .single();
        assertThat(captures).isZero();

        // 2) Streaming path: attempt reclaimed after semantic commit -> stream error, NO [DONE], NO capture!
        String streamModel = "m2-p1-reclaim-stream";
        CountDownLatch afterSemantic = new CountDownLatch(1);
        CountDownLatch releaseStream = new CountDownLatch(1);
        UPSTREAM.register(streamModel, (exchange, body, u) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            var out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(streamModel).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.contentChunk(streamModel, "partial").getBytes(StandardCharsets.UTF_8));
            out.flush();
            afterSemantic.countDown();
            releaseStream.await();
            out.write(OpenAiMockData.finishChunk(streamModel, "stop").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.usageChunk(10, 5, 15, null).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.done().getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.close();
        });

        Env env2 = setupEnv("p1reclaim-s", streamModel, null, null, "off");
        RunHandle run2 = createRun(env2.orchToken(), env2.alias(), 1_000_000L, 5, true, null, true);

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<HttpResult> streamFuture = exec.submit(() -> postChat(run2.runScopedToken(), run2.runId(), "st-reclaim", """
                    {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}
                    """.formatted(env2.alias())));

            assertThat(afterSemantic.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            Thread.sleep(150);
            UUID attemptId2 = jdbc.sql("SELECT id FROM attempts WHERE run_id = :runId")
                    .param("runId", UUID.fromString(run2.runId()))
                    .query(UUID.class)
                    .single();
            jdbc.sql("UPDATE attempts SET state = 'unknown_hold', resolve_after = now() + interval '60s', lease_expires_at = NULL WHERE id = :id")
                    .param("id", attemptId2)
                    .update();
            releaseStream.countDown();

            HttpResult resp2 = streamFuture.get();
            assertThat(resp2.status()).isEqualTo(200);
            assertThat(resp2.body()).doesNotContain("[DONE]").contains("attempt_settlement_lost");
        }
        Integer captures2 = jdbc.sql("""
                SELECT COUNT(*) FROM step_responses sr JOIN steps s ON s.id = sr.step_id WHERE s.run_id = :runId
                """)
                .param("runId", UUID.fromString(run2.runId()))
                .query(Integer.class)
                .single();
        assertThat(captures2).isZero();
    }

    @Test
    void p2PartialLoopGuardOverridesChunked413AndProjectTenantBindingValidation() throws Exception {
        Env env = setupEnv("p2extra", "unused", null, null, "warn");

        // Partial loop_guard overrides conflicting with policy defaults (window=8, threshold=3) -> 400 (never 500)
        HttpResult w1 = postRaw("/v1/runs", env.orchToken(), Map.of(), """
                {"agent":"a","budget":{"limit_micros":1000},"limits":{"max_steps":5,"deadline_seconds":60},
                 "routing":{"alias":"%s"},"loop_guard":{"window":1}}
                """.formatted(env.alias()));
        assertThat(w1.status()).isEqualTo(400);
        assertThat(w1.body()).contains("invalid_request");

        HttpResult t20 = postRaw("/v1/runs", env.orchToken(), Map.of(), """
                {"agent":"a","budget":{"limit_micros":1000},"limits":{"max_steps":5,"deadline_seconds":60},
                 "routing":{"alias":"%s"},"loop_guard":{"threshold":20}}
                """.formatted(env.alias()));
        assertThat(t20.status()).isEqualTo(400);
        assertThat(t20.body()).contains("invalid_request");

        // Chunked transfer-encoding (no Content-Length) exceeding 10 MiB -> exact HTTP 413 ApiError JSON!
        okhttp3.RequestBody chunkedTooBig = new okhttp3.RequestBody() {
            @Override
            public MediaType contentType() {
                return JSON;
            }

            @Override
            public long contentLength() {
                return -1L; // Forces Transfer-Encoding: chunked without Content-Length
            }

            @Override
            public void writeTo(okio.BufferedSink sink) throws IOException {
                byte[] block = new byte[64 * 1024];
                java.util.Arrays.fill(block, (byte) 'a');
                sink.writeUtf8("{\"pad\":\"");
                int target = com.runledger.api.MaxRequestSizeFilter.MAX_REQUEST_BYTES + 1024;
                int written = 0;
                while (written < target) {
                    int n = Math.min(block.length, target - written);
                    sink.write(block, 0, n);
                    written += n;
                }
                sink.writeUtf8("\"}");
            }
        };
        Request chunkedReq = new Request.Builder()
                .url("http://127.0.0.1:" + port + "/v1/runs")
                .header("Authorization", "Bearer " + env.orchToken())
                .post(chunkedTooBig)
                .build();
        try (Response resp = HTTP.newCall(chunkedReq).execute()) {
            assertThat(resp.code()).isEqualTo(413);
            assertThat(resp.header("x-should-retry")).isEqualTo("false");
            String body = resp.body() == null ? "" : resp.body().string();
            assertThat(body).contains("\"code\":\"request_too_large\"");
        }

        // ControlPlane rejects creating an API key binding Tenant A to Tenant B's project
        UUID tenantA = controlPlane.createTenant("bind-ta-" + UUID.randomUUID());
        UUID tenantB = controlPlane.createTenant("bind-tb-" + UUID.randomUUID());
        UUID projectB = controlPlane.createProject(tenantB, "bind-pb");
        assertThatThrownBy(() -> controlPlane.createApiKey(
                tenantA, projectB, "bad-cross-tenant-key",
                List.of("runs:create"), null, null, null, null, null, null))
                .isInstanceOf(com.runledger.ledger.LedgerException.class)
                .satisfies(ex -> {
                    com.runledger.ledger.LedgerException le = (com.runledger.ledger.LedgerException) ex;
                    assertThat(le.apiError().httpStatus()).isEqualTo(400);
                    assertThat(le.apiError().code()).isEqualTo("project_tenant_mismatch");
                });
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private Env setupEnv(String prefix, String upstreamModel, Long tenantLimit, Long projectLimit, String loopMode) {
        UUID tenantId = controlPlane.createTenant(prefix + "-t-" + UUID.randomUUID());
        UUID projectId = controlPlane.createProject(tenantId, prefix + "-p");
        controlPlane.rotateAccountEpoch("tenant", tenantId, "USD", tenantLimit);
        controlPlane.rotateAccountEpoch("project", projectId, "USD", projectLimit);
        UUID providerId = controlPlane.createProvider(prefix + "-prov-" + UUID.randomUUID(),
                UPSTREAM.baseUrl(), "sk-upstream", 30_000);
        UUID pbId = controlPlane.createPriceBook(prefix + "-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 100_000_000L, 1_000_000L, 10_000_000L);
        UUID routeId = controlPlane.createRoute(providerId, prefix + "-route", upstreamModel,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "mock:domain");
        String alias = prefix + "-alias-" + UUID.randomUUID().toString().substring(0, 6);
        controlPlane.createRoutingPolicy(tenantId, prefix + "-pol", alias, false, 3,
                false, 2048, 8192, 256, loopMode, 8, 3, List.of(routeId));
        MintedApiKey orch = controlPlane.createApiKey(tenantId, projectId, prefix + "-orch",
                List.of("runs:create", "chat:invoke", "runs:read", "runs:cancel"),
                null, null, null, null, null, null);
        return new Env(alias, orch.rawToken());
    }

    private RunHandle createRun(
            String orchToken, String alias, long limitMicros, int maxSteps,
            boolean capture, String loopMode, boolean mintKey) throws IOException {
        String loopJson = loopMode == null ? "" : ",\"loop_guard\":{\"mode\":\"" + loopMode + "\",\"window\":8,\"threshold\":3}";
        String req = """
                {"agent":"test-agent","budget":{"limit_micros":%d,"currency":"USD"},
                 "limits":{"max_steps":%d,"deadline_seconds":600},
                 "routing":{"alias":"%s","mode":"pin"},
                 "capture":{"response":%s},
                 "mint_run_scoped_key":%s%s}
                """.formatted(limitMicros, maxSteps, alias, capture, mintKey, loopJson);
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

    private HttpResult getRaw(String path, String token) throws IOException {
        Request req = new Request.Builder()
                .url("http://127.0.0.1:" + port + path)
                .header("Authorization", "Bearer " + token)
                .get()
                .build();
        try (Response resp = HTTP.newCall(req).execute()) {
            String respBody = resp.body() == null ? "" : resp.body().string();
            return new HttpResult(resp.code(), resp.headers(), respBody);
        }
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

    private record Env(String alias, String orchToken) {
    }

    private record RunHandle(String runId, String runScopedToken) {
    }

    private record HttpResult(int status, okhttp3.Headers headers, String body) {
        String header(String name) {
            return headers.get(name);
        }
    }
}
