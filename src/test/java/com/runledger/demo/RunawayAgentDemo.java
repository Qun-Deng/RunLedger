package com.runledger.demo;

import com.runledger.RunLedgerApplication;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.harness.OpenAiMockData;
import com.runledger.harness.ScriptedUpstream;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.TerminalMode;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * End-to-end Runaway-Loop Agent Demo (M4).
 *
 * <p>Boots real RunLedger (Spring Boot 4.2 + Tomcat + PostgreSQL 16) + local Mock LLM Upstream
 * and walks through 5 live scenarios demonstrating RunLedger's core invariants:
 * Loop Guard (FR-18), concurrent hard budget cliff (I1), transparent pre-commit failover & pin
 * switch (I4/C4/C11), client disconnect continue + encrypted capture replay (I5/C6), and
 * LISTEN/NOTIFY live cancellation + audit & zero-discrepancy ledger reconciliation (C7/I2).</p>
 */
public final class RunawayAgentDemo {

    private static final MediaType JSON = MediaType.parse("application/json");
    private static final OkHttpClient HTTP = new OkHttpClient.Builder()
            .followRedirects(false)
            .readTimeout(Duration.ofSeconds(15))
            .build();

    public static void main(String[] args) throws Exception {
        String dbUrl = envOr("SPRING_DATASOURCE_URL", "jdbc:postgresql://localhost:55432/runledger");
        String dbUser = envOr("SPRING_DATASOURCE_USERNAME", "runledger");
        String dbPass = envOr("SPRING_DATASOURCE_PASSWORD", "runledger");

        System.out.println("========================================================================");
        System.out.println("  RunLedger End-to-End Runaway-Loop Agent Demo (Java 25 + PG16)");
        System.out.println("========================================================================");

        try (ScriptedUpstream upstream = ScriptedUpstream.start()) {
            SpringApplication app = new SpringApplication(RunLedgerApplication.class);
            try (ConfigurableApplicationContext ctx = app.run(
                    "--server.port=0",
                    "--spring.datasource.url=" + dbUrl,
                    "--spring.datasource.username=" + dbUser,
                    "--spring.datasource.password=" + dbPass,
                    "--runledger.sweeper.enabled=false",
                    "--runledger.security.allowed-private-hosts=127.0.0.1,localhost",
                    "--logging.level.root=WARN",
                    "--logging.level.com.runledger=WARN")) {
                int port = Integer.parseInt(ctx.getEnvironment().getRequiredProperty("local.server.port"));
                ControlPlaneService cp = ctx.getBean(ControlPlaneService.class);

                String suffix = UUID.randomUUID().toString().substring(0, 6);
                UUID tenantId = cp.createTenant("demo-tenant-" + suffix);
                UUID projectId = cp.createProject(tenantId, "demo-project");
                cp.rotateAccountEpoch("tenant", tenantId, "USD", 500_000_000L);
                cp.rotateAccountEpoch("project", projectId, "USD", 100_000_000L);

                UUID providerId = cp.createProvider("demo-prov-" + suffix, upstream.baseUrl(), "sk-demo", 30_000);
                UUID pbId = cp.createPriceBook("demo-pb-" + suffix, 1, "USD",
                        10_000_000L, 100_000_000L, 1_000_000L, 10_000_000L);

                MintedApiKey admin = cp.createApiKey(tenantId, projectId, "demo-admin",
                        List.of("admin:write", "admin:read", "runs:read"), null, null, null, null, null, null);
                MintedApiKey orch = cp.createApiKey(tenantId, projectId, "demo-orch",
                        List.of("runs:create", "runs:read", "runs:cancel", "chat:invoke"),
                        null, null, null, null, null, null);

                // Act 1: Runaway Loop Guard
                runAct1LoopGuard(port, cp, upstream, tenantId, providerId, pbId, orch.rawToken(), suffix);

                // Act 2: Concurrent Hard Budget Cap
                runAct2ConcurrentBudget(port, cp, upstream, tenantId, providerId, pbId, orch.rawToken(), suffix);

                // Act 3: Pre-commit Transparent Failover + Pin Switch
                runAct3FailoverAndPinSwitch(port, cp, upstream, tenantId, providerId, pbId, orch.rawToken(), suffix);

                // Act 4: Client Disconnect Continue + Encrypted Capture Replay
                runAct4DisconnectContinueAndReplay(port, cp, upstream, tenantId, providerId, pbId, orch.rawToken(), suffix);

                // Act 5: Live LISTEN/NOTIFY Cancel + Audit + Prometheus + Reconciliation
                runAct5LiveCancelAndAudit(port, cp, upstream, tenantId, providerId, pbId, orch.rawToken(), admin.rawToken(), suffix);

                System.out.println("\n========================================================================");
                System.out.println("  ALL 5 ACTS PASSED WITH ZERO LEDGER DISCREPANCIES");
                System.out.println("========================================================================");
            }
        }
    }

    private static void runAct1LoopGuard(
            int port, ControlPlaneService cp, ScriptedUpstream upstream,
            UUID tenantId, UUID providerId, UUID pbId, String orchToken, String suffix) throws Exception {
        System.out.println("\n[Act 1] Runaway Loop Guard (FR-18: canonical JSON tool_call fingerprint)");
        String model = "demo-loop-" + suffix;
        AtomicInteger callNo = new AtomicInteger();
        upstream.register(model, (exchange, body, u) -> {
            int n = callNo.incrementAndGet();
            // Even when argument keys are shuffled across steps, canonical HMAC treats them identically!
            String argsJson = (n % 2 == 0)
                    ? "{\"limit\":5,\"q\":\"retry\"}"
                    : "{\"q\":\"retry\",\"limit\":5}";
            ScriptedUpstream.sendSseChunks(exchange, List.of(
                    OpenAiMockData.rolePrelude(model),
                    OpenAiMockData.toolCallStartChunk(model, 0, "call_" + n, "search_docs", argsJson),
                    OpenAiMockData.finishChunk(model, "tool_calls"),
                    OpenAiMockData.usageChunk(30, 15, 45, null),
                    OpenAiMockData.done()));
        });

        UUID routeId = cp.createRoute(providerId, "demo-loop-r-" + suffix, model,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-loop");
        String alias = "demo-loop-alias-" + suffix;
        cp.createRoutingPolicy(tenantId, "demo-loop-pol", alias, false, 2,
                false, 2048, 8192, 256, "block", 8, 3, List.of(routeId));

        RunHandle run = createRun(port, orchToken, alias, 5_000_000L, 10, false, "block");
        String reqBody = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"find retry docs"}]}
                """.formatted(alias);

        for (int step = 1; step <= 4; step++) {
            HttpResult res = postChat(port, run.runScopedKey(), run.runId(), "loop-step-" + step, reqBody);
            System.out.printf("  Step %d -> HTTP %d | x-should-retry=%s | upstream_hits=%d%n",
                    step, res.status(), res.header("x-should-retry"), callNo.get());
            if (step == 4) {
                require(res.status() == 409 && res.body().contains("run_loop_detected")
                        && "false".equals(res.header("x-should-retry")) && callNo.get() == 3,
                        "Expected Step 4 blocked by Loop Guard with 409 x-should-retry:false and 3 upstream hits");
            }
        }
    }

    private static void runAct2ConcurrentBudget(
            int port, ControlPlaneService cp, ScriptedUpstream upstream,
            UUID tenantId, UUID providerId, UUID pbId, String orchToken, String suffix) throws Exception {
        System.out.println("\n[Act 2] Concurrent Hard Budget Cap (I1: 12 concurrent steps vs budget for 3)");
        String model = "demo-budget-" + suffix;
        upstream.register(model, (exchange, body, u) -> {
            Thread.sleep(60); // Hold concurrent reservations in flight simultaneously!
            ScriptedUpstream.sendJson(exchange, 200, """
                    {"id":"b1","object":"chat.completion",
                     "choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
                     "usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}}
                    """);
        });

        UUID routeId = cp.createRoute(providerId, "demo-budget-r-" + suffix, model,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-budget");
        String alias = "demo-budget-alias-" + suffix;
        cp.createRoutingPolicy(tenantId, "demo-budget-pol", alias, false, 2,
                false, 2048, 8192, 256, "off", 8, 3, List.of(routeId));

        // Each max_tokens=100 call reserves ~10,800 micros; 35,000 micros fits at most 3 concurrent calls!
        RunHandle run = createRun(port, orchToken, alias, 35_000L, 20, false, "off");
        String reqBody = """
                {"model":"%s","stream":false,"max_tokens":100,"messages":[{"role":"user","content":"fan out"}]}
                """.formatted(alias);

        int ok = 0;
        int rejected402 = 0;
        CountDownLatch go = new CountDownLatch(1);
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<HttpResult>> futures = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                int idx = i;
                futures.add(exec.submit(() -> {
                    go.await();
                    return postChat(port, run.runScopedKey(), run.runId(), "budget-step-" + idx, reqBody);
                }));
            }
            go.countDown();
            for (Future<HttpResult> f : futures) {
                HttpResult r = f.get(10, TimeUnit.SECONDS);
                if (r.status() == 200) ok++;
                else if (r.status() == 402) rejected402++;
            }
        }
        System.out.printf("  12 concurrent requests -> admitted(200)=%d, budget_rejected(402)=%d%n", ok, rejected402);
        require(ok == 3 && rejected402 == 9, "Expected exactly 3 admitted and 9 rejected 402, got " + ok + "/" + rejected402);
    }

    private static void runAct3FailoverAndPinSwitch(
            int port, ControlPlaneService cp, ScriptedUpstream upstream,
            UUID tenantId, UUID providerId, UUID pbId, String orchToken, String suffix) throws Exception {
        System.out.println("\n[Act 3] Pre-Commit Transparent Failover & Run Pin Switch (I4/C4/C11)");
        String mA = "demo-fo-a-" + suffix;
        String mB = "demo-fo-b-" + suffix;
        upstream.register(mA, (exchange, body, u) ->
                ScriptedUpstream.sendSseChunks(exchange, List.of(OpenAiMockData.rolePrelude(mA))));
        upstream.register(mB, (exchange, body, u) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(mB),
                OpenAiMockData.contentChunk(mB, "transparently-recovered-on-B"),
                OpenAiMockData.finishChunk(mB, "stop"),
                OpenAiMockData.usageChunk(20, 10, 30, null),
                OpenAiMockData.done())));

        UUID rA = cp.createRoute(providerId, "demo-fo-ra-" + suffix, mA, TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-fo-a");
        UUID rB = cp.createRoute(providerId, "demo-fo-rb-" + suffix, mB, TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-fo-b");
        String alias = "demo-fo-alias-" + suffix;
        cp.createRoutingPolicy(tenantId, "demo-fo-pol", alias, true, 3,
                false, 2048, 8192, 256, "off", 8, 3, List.of(rA, rB));

        RunHandle run = createRun(port, orchToken, alias, 5_000_000L, 10, false, "off");
        HttpResult res = postChat(port, run.runScopedKey(), run.runId(), "fo-step-1", """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"failover"}]}
                """.formatted(alias));
        HttpResult events = getRaw(port, "/v1/runs/" + run.runId() + "/events", orchToken);
        System.out.printf("  Client saw HTTP %d | Attempt=%s | Route=%s | Events contain fallback_route_switch=%s%n",
                res.status(), res.header("X-RunLedger-Attempt"), res.header("X-RunLedger-Route"),
                events.body().contains("fallback_route_switch"));
        require(res.status() == 200 && res.body().contains("transparently-recovered-on-B")
                && events.body().contains("fallback_route_switch") && events.body().contains("cache_affinity_broken"),
                "Failover/pin-switch verification failed");
    }

    private static void runAct4DisconnectContinueAndReplay(
            int port, ControlPlaneService cp, ScriptedUpstream upstream,
            UUID tenantId, UUID providerId, UUID pbId, String orchToken, String suffix) throws Exception {
        System.out.println("\n[Act 4] Client Disconnect Continue + Encrypted Capture Replay (I5/C6)");
        String model = "demo-disc-" + suffix;
        AtomicInteger hits = new AtomicInteger();
        CountDownLatch clientClosed = new CountDownLatch(1);
        upstream.register(model, (exchange, body, u) -> {
            hits.incrementAndGet();
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.contentChunk(model, "part-1-").getBytes(StandardCharsets.UTF_8));
            out.flush();
            clientClosed.await(5, TimeUnit.SECONDS);
            String pad = "p".repeat(4096);
            for (int i = 0; i < 4; i++) {
                out.write(OpenAiMockData.contentChunk(model, "chunk-" + i + pad).getBytes(StandardCharsets.UTF_8));
                out.flush();
                Thread.sleep(30);
            }
            out.write(OpenAiMockData.contentChunk(model, "COMPLETE-AFTER-DISCONNECT").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.finishChunk(model, "stop").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.usageChunk(15, 25, 40, null).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.done().getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.close();
        });

        UUID rId = cp.createRoute(providerId, "demo-disc-r-" + suffix, model,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-disc");
        String alias = "demo-disc-alias-" + suffix;
        cp.createRoutingPolicy(tenantId, "demo-disc-pol", alias, false, 2,
                false, 2048, 8192, 256, "off", 8, 3, List.of(rId));

        RunHandle run = createRun(port, orchToken, alias, 5_000_000L, 10, true, "off");
        String body = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"disconnect"}]}
                """.formatted(alias);

        // Abrupt TCP disconnect right after first chunk
        try (Socket sock = new Socket("127.0.0.1", port)) {
            sock.setSoTimeout(5000);
            byte[] reqBytes = rawChatHttp(run.runScopedKey(), run.runId(), "disc-k1", body);
            sock.getOutputStream().write(reqBytes);
            sock.getOutputStream().flush();
            InputStream in = sock.getInputStream();
            byte[] buf = new byte[4096];
            StringBuilder seen = new StringBuilder();
            while (!seen.toString().contains("part-1-")) {
                int n = in.read(buf);
                seen.append(new String(buf, 0, n, StandardCharsets.UTF_8));
            }
        }
        clientClosed.countDown();

        // Retry with same Idempotency-Key until replay is ready
        HttpResult replay = null;
        for (int i = 0; i < 40; i++) {
            replay = postChat(port, run.runScopedKey(), run.runId(), "disc-k1", body);
            if (replay.status() == 200) break;
            Thread.sleep(50);
        }
        System.out.printf("  Replay HTTP %d | Idempotency-Replayed=%s | upstream_hits=%d | has_final_token=%s%n",
                replay.status(), replay.header("Idempotency-Replayed"), hits.get(),
                replay.body().contains("COMPLETE-AFTER-DISCONNECT"));
        require(replay.status() == 200 && "true".equals(replay.header("Idempotency-Replayed"))
                && hits.get() == 1 && replay.body().contains("COMPLETE-AFTER-DISCONNECT"),
                "Disconnect continue + capture replay verification failed");
    }

    private static void runAct5LiveCancelAndAudit(
            int port, ControlPlaneService cp, ScriptedUpstream upstream,
            UUID tenantId, UUID providerId, UUID pbId, String orchToken, String adminToken, String suffix) throws Exception {
        System.out.println("\n[Act 5] Live LISTEN/NOTIFY Cancel + Audit API + Prometheus + Zero-Discrepancy Reconcile");
        String model = "demo-cancel-" + suffix;
        CountDownLatch inFlight = new CountDownLatch(1);
        upstream.register(model, (exchange, body, u) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.contentChunk(model, "streaming...").getBytes(StandardCharsets.UTF_8));
            out.flush();
            inFlight.countDown();
            try {
                for (int i = 0; i < 50; i++) {
                    Thread.sleep(80);
                    out.write(OpenAiMockData.contentChunk(model, ".").getBytes(StandardCharsets.UTF_8));
                    out.flush();
                }
            } catch (IOException | InterruptedException ignored) {
            }
        });

        UUID rId = cp.createRoute(providerId, "demo-canc-r-" + suffix, model,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-canc");
        String alias = "demo-canc-alias-" + suffix;
        cp.createRoutingPolicy(tenantId, "demo-canc-pol", alias, false, 2,
                false, 2048, 8192, 256, "off", 8, 3, List.of(rId));

        RunHandle run = createRun(port, orchToken, alias, 5_000_000L, 10, false, "off");
        String body = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"long task"}]}
                """.formatted(alias);

        long cancelLatencyMs;
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<HttpResult> streamF = exec.submit(() -> postChat(port, run.runScopedKey(), run.runId(), "canc-1", body));
            require(inFlight.await(5, TimeUnit.SECONDS), "Stream did not start");
            long t0 = System.currentTimeMillis();
            HttpResult cancelRes = postRaw(port, "/v1/runs/" + run.runId() + "/cancel", orchToken, Map.of(), "{}");
            require(cancelRes.status() == 200, "Cancel failed");
            HttpResult streamRes = streamF.get(3, TimeUnit.SECONDS);
            cancelLatencyMs = System.currentTimeMillis() - t0;
            require(streamRes.body().contains("run_cancelled") && !streamRes.body().contains("[DONE]"),
                    "Stream did not terminate with run_cancelled");
        }

        HttpResult ledgerRes = getRaw(port, "/v1/runs/" + run.runId() + "/ledger", orchToken);
        HttpResult reconRes = getRaw(port, "/v1/admin/reconcile", adminToken);
        HttpResult promRes = getRaw(port, "/actuator/prometheus", null);

        Map<String, Object> reconJson = CanonicalJson.parseObject(reconRes.body());
        System.out.printf("  LISTEN/NOTIFY cancel propagation = %d ms%n", cancelLatencyMs);
        System.out.printf("  Audit /v1/runs/{id}/ledger -> HTTP %d | entries=%d%n",
                ledgerRes.status(), ((List<?>) CanonicalJson.parseObject(ledgerRes.body()).get("entries")).size());
        System.out.printf("  Admin /v1/admin/reconcile  -> accounts_checked=%s | all_matched=%s%n",
                reconJson.get("accounts_checked"), reconJson.get("all_matched"));
        System.out.printf("  Actuator /actuator/prometheus -> HTTP %d (%d bytes)%n",
                promRes.status(), promRes.body().length());

        require(Boolean.TRUE.equals(reconJson.get("all_matched")), "Tenant reconciliation failed!");
    }

    private static RunHandle createRun(
            int port, String orchToken, String alias, long limitMicros, int maxSteps,
            boolean capture, String loopMode) throws IOException {
        HttpResult res = postRaw(port, "/v1/runs", orchToken, Map.of(), """
                {"agent":"demo-agent","budget":{"limit_micros":%d,"currency":"USD"},
                 "limits":{"max_steps":%d,"deadline_seconds":600},
                 "routing":{"alias":"%s","mode":"pin"},
                 "capture":{"response":%s},
                 "loop_guard":{"mode":"%s"},
                 "mint_run_scoped_key":true}
                """.formatted(limitMicros, maxSteps, alias, capture, loopMode));
        require(res.status() == 201, "createRun failed: " + res.body());
        Map<String, Object> parsed = CanonicalJson.parseObject(res.body());
        return new RunHandle(CanonicalJson.string(parsed.get("id")), CanonicalJson.string(parsed.get("run_scoped_key")));
    }

    private static HttpResult postChat(int port, String token, String runId, String key, String body) throws IOException {
        return postRaw(port, "/v1/chat/completions", token, Map.of("X-Run-Id", runId, "Idempotency-Key", key), body);
    }

    private static HttpResult postRaw(int port, String path, String token, Map<String, String> headers, String body)
            throws IOException {
        Request.Builder b = new Request.Builder()
                .url("http://127.0.0.1:" + port + path)
                .header("Authorization", "Bearer " + token)
                .post(okhttp3.RequestBody.create(body, JSON));
        headers.forEach(b::header);
        try (Response r = HTTP.newCall(b.build()).execute()) {
            return new HttpResult(r.code(), r.headers(), r.body() == null ? "" : r.body().string());
        }
    }

    private static HttpResult getRaw(int port, String path, String token) throws IOException {
        Request.Builder b = new Request.Builder().url("http://127.0.0.1:" + port + path).get();
        if (token != null) b.header("Authorization", "Bearer " + token);
        try (Response r = HTTP.newCall(b.build()).execute()) {
            return new HttpResult(r.code(), r.headers(), r.body() == null ? "" : r.body().string());
        }
    }

    private static byte[] rawChatHttp(String token, String runId, String key, String jsonBody) {
        byte[] b = jsonBody.getBytes(StandardCharsets.UTF_8);
        String h = "POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                + "Authorization: Bearer " + token + "\r\nX-Run-Id: " + runId
                + "\r\nIdempotency-Key: " + key + "\r\nContent-Type: application/json\r\n"
                + "Content-Length: " + b.length + "\r\nConnection: close\r\n\r\n";
        byte[] hb = h.getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[hb.length + b.length];
        System.arraycopy(hb, 0, out, 0, hb.length);
        System.arraycopy(b, 0, out, hb.length, b.length);
        return out;
    }

    private static String envOr(String key, String fallback) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? fallback : v;
    }

    private static void require(boolean cond, String msg) {
        if (!cond) throw new IllegalStateException(msg);
    }

    private record RunHandle(String runId, String runScopedKey) {}

    private record HttpResult(int status, okhttp3.Headers headers, String body) {
        String header(String name) { return headers.get(name); }
    }
}
