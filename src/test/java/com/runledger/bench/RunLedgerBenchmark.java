package com.runledger.bench;

import com.runledger.RunLedgerApplication;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.harness.OpenAiMockData;
import com.runledger.harness.ScriptedUpstream;
import com.runledger.ledger.LedgerReconciler;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.TerminalMode;
import okhttp3.ConnectionPool;
import okhttp3.Dispatcher;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okio.BufferedSource;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Reproducible Mock Benchmark Harness for RunLedger (M4).
 *
 * <p>Compares Direct Mock Upstream vs RunLedger Gateway (non-streaming, streaming SSE TTFT & total,
 * and 3-tier tracked hot-lock contention vs untracked tenant skip per ADR-0002) against real
 * PostgreSQL 16 + Spring Boot 4.2 + JDK 25 Virtual Threads + ZGC, and verifies zero ledger
 * discrepancies at the end.</p>
 */
public final class RunLedgerBenchmark {

    private static final MediaType JSON = MediaType.parse("application/json");
    private static final int WARMUP_REQUESTS = 50;
    private static final int BENCH_REQUESTS = 300;
    private static final int CONCURRENCY = 20;

    public static void main(String[] args) throws Exception {
        String dbUrl = envOr("SPRING_DATASOURCE_URL", "jdbc:postgresql://localhost:55432/runledger");
        String dbUser = envOr("SPRING_DATASOURCE_USERNAME", "runledger");
        String dbPass = envOr("SPRING_DATASOURCE_PASSWORD", "runledger");

        Dispatcher dispatcher = new Dispatcher();
        dispatcher.setMaxRequests(256);
        dispatcher.setMaxRequestsPerHost(256);
        OkHttpClient http = new OkHttpClient.Builder()
                .dispatcher(dispatcher)
                .connectionPool(new ConnectionPool(64, 1, TimeUnit.MINUTES))
                .followRedirects(false)
                .readTimeout(Duration.ofSeconds(30))
                .build();

        String nonStreamResp = """
                {"id":"bench-1","object":"chat.completion",
                 "choices":[{"index":0,"message":{"role":"assistant","content":"benchmark response ok"},"finish_reason":"stop"}],
                 "usage":{"prompt_tokens":40,"completion_tokens":12,"total_tokens":52}}
                """;

        try (ScriptedUpstream upstream = ScriptedUpstream.start()) {
            upstream.register("bench-nonstream", (ex, body, u) -> ScriptedUpstream.sendJson(ex, 200, nonStreamResp));
            upstream.register("bench-stream", (ex, body, u) -> ScriptedUpstream.sendSseChunks(ex, List.of(
                    OpenAiMockData.rolePrelude("bench-stream"),
                    OpenAiMockData.contentChunk("bench-stream", "hello "),
                    OpenAiMockData.contentChunk("bench-stream", "benchmark "),
                    OpenAiMockData.contentChunk("bench-stream", "world"),
                    OpenAiMockData.finishChunk("bench-stream", "stop"),
                    OpenAiMockData.usageChunk(40, 12, 52, null),
                    OpenAiMockData.done())));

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
                LedgerReconciler reconciler = ctx.getBean(LedgerReconciler.class);

                System.out.println("========================================================================");
                System.out.println("  RunLedger Reproducible Mock Benchmark (JDK " + System.getProperty("java.version") + ")");
                System.out.printf("  Warmup=%d | Measured=%d | Concurrency=%d | CPUs=%d | PID=%d%n",
                        WARMUP_REQUESTS, BENCH_REQUESTS, CONCURRENCY,
                        Runtime.getRuntime().availableProcessors(), ProcessHandle.current().pid());
                System.out.println("========================================================================");

                // Setup Untracked-Tenant environment (tenant/project limit_micros IS NULL -> Run-only hot path)
                BenchEnv untrackedEnv = createEnv(cp, upstream.baseUrl(), "untracked", false);
                // Setup Tracked 3-Tier environment (tenant + project + run all locked in fixed order)
                BenchEnv trackedEnv = createEnv(cp, upstream.baseUrl(), "tracked3", true);

                // S1a: Direct Mock Upstream (Non-Streaming)
                String directNonStreamBody = """
                        {"model":"bench-nonstream","stream":false,"max_tokens":100,"messages":[{"role":"user","content":"bench"}]}
                        """;
                BenchResult s1NonStream = runDirectBench(http, upstream.baseUrl() + "/chat/completions", directNonStreamBody, false);

                // S1b: Direct Mock Upstream (Streaming SSE)
                String directStreamBody = """
                        {"model":"bench-stream","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"bench"}]}
                        """;
                BenchResult s1Stream = runDirectBench(http, upstream.baseUrl() + "/chat/completions", directStreamBody, true);

                // S2: Governed RunLedger Non-Streaming (Untracked Tenant, 10 Runs)
                BenchResult s2NonStream = runGatewayBench(http, port, untrackedEnv, untrackedEnv.nonStreamAlias(),
                        false, 10, "s2-ns");

                // S3: Governed RunLedger Streaming SSE (Untracked Tenant, 10 Runs)
                BenchResult s3Stream = runGatewayBench(http, port, untrackedEnv, untrackedEnv.streamAlias(),
                        true, 10, "s3-sse");

                // S4a: Multi-Run Contention — Untracked Tenant (20 Runs, concurrency=20)
                BenchResult s4Untracked = runGatewayBench(http, port, untrackedEnv, untrackedEnv.nonStreamAlias(),
                        false, 20, "s4-untracked");

                // S4b: Multi-Run Contention — Tracked 3-Tier Tenant+Project+Run (20 Runs sharing 1 tenant/project row!)
                BenchResult s4Tracked = runGatewayBench(http, port, trackedEnv, trackedEnv.nonStreamAlias(),
                        false, 20, "s4-tracked3");

                System.out.println();
                System.out.println("| Scenario | Req/s | P50 Total (ms) | P95 Total (ms) | P99 Total (ms) | P50 TTFT (ms) | P99 TTFT (ms) | Errors |");
                System.out.println("|---|---:|---:|---:|---:|---:|---:|---:|");
                printRow("S1a Direct Mock (non-stream)", s1NonStream);
                printRow("S1b Direct Mock (SSE stream)", s1Stream);
                printRow("S2  RunLedger (non-stream, 10 runs)", s2NonStream);
                printRow("S3  RunLedger (SSE stream, 10 runs)", s3Stream);
                printRow("S4a Contention: Untracked Tenant (20 runs)", s4Untracked);
                printRow("S4b Contention: 3-Tier Tracked (20 runs)", s4Tracked);

                System.out.println();
                System.out.printf("Gateway Overhead (Non-Stream): P50=+%.2f ms, P99=+%.2f ms%n",
                        s2NonStream.p50Ms() - s1NonStream.p50Ms(), s2NonStream.p99Ms() - s1NonStream.p99Ms());
                System.out.printf("Gateway Overhead (SSE TTFT):   P50=+%.2f ms, P99=+%.2f ms%n",
                        s3Stream.p50TtftMs() - s1Stream.p50TtftMs(), s3Stream.p99TtftMs() - s1Stream.p99TtftMs());
                System.out.printf("Untracked-Tenant Skip Gain:    %.2fx throughput (%.1f vs %.1f req/s), P99 %.2f vs %.2f ms%n",
                        s4Untracked.rps() / Math.max(0.01, s4Tracked.rps()),
                        s4Untracked.rps(), s4Tracked.rps(), s4Untracked.p99Ms(), s4Tracked.p99Ms());

                // Verify exact ledger parity across ALL accounts touched by benchmark
                var uRecon = reconciler.verifyAccountsForTenant(untrackedEnv.tenantId());
                var tRecon = reconciler.verifyAccountsForTenant(trackedEnv.tenantId());
                boolean allMatched = uRecon.stream().allMatch(LedgerReconciler.AccountRebuildResult::matches)
                        && tRecon.stream().allMatch(LedgerReconciler.AccountRebuildResult::matches);
                System.out.printf("Ledger Reconciliation:         checked=%d accounts | all_matched=%s%n",
                        uRecon.size() + tRecon.size(), allMatched);

                printJvmStats();
                if (!allMatched || s2NonStream.errors() > 0 || s3Stream.errors() > 0
                        || s4Untracked.errors() > 0 || s4Tracked.errors() > 0) {
                    throw new IllegalStateException("Benchmark finished with errors or ledger mismatch!");
                }
            }
        }
    }

    private static BenchEnv createEnv(ControlPlaneService cp, String baseUrl, String prefix, boolean trackedParent) {
        String sfx = UUID.randomUUID().toString().substring(0, 6);
        UUID tenantId = cp.createTenant("bench-" + prefix + "-" + sfx);
        UUID projectId = cp.createProject(tenantId, "bench-proj");
        if (trackedParent) {
            cp.rotateAccountEpoch("tenant", tenantId, "USD", 50_000_000_000L);
            cp.rotateAccountEpoch("project", projectId, "USD", 50_000_000_000L);
        }
        UUID provId = cp.createProvider("bench-prov-" + prefix + "-" + sfx, baseUrl, "sk-bench", 30_000);
        UUID pbId = cp.createPriceBook("bench-pb-" + prefix + "-" + sfx, 1, "USD",
                10_000_000L, 40_000_000L, 2_000_000L, 10_000_000L);
        UUID rNs = cp.createRoute(provId, "r-ns-" + prefix + "-" + sfx, "bench-nonstream",
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-ns");
        UUID rSse = cp.createRoute(provId, "r-sse-" + prefix + "-" + sfx, "bench-stream",
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "dom-sse");
        String nsAlias = "alias-ns-" + prefix + "-" + sfx;
        String sseAlias = "alias-sse-" + prefix + "-" + sfx;
        cp.createRoutingPolicy(tenantId, "pol-ns", nsAlias, false, 2, false, 2048, 8192, 256, "off", 8, 3, List.of(rNs));
        cp.createRoutingPolicy(tenantId, "pol-sse", sseAlias, false, 2, false, 2048, 8192, 256, "off", 8, 3, List.of(rSse));
        MintedApiKey orch = cp.createApiKey(tenantId, projectId, "bench-orch",
                List.of("runs:create", "runs:read", "chat:invoke"), null, null, null, null, null, null);
        return new BenchEnv(tenantId, orch.rawToken(), nsAlias, sseAlias);
    }

    private static BenchResult runDirectBench(OkHttpClient http, String url, String body, boolean stream) throws Exception {
        runDirectPhase(http, url, body, stream, WARMUP_REQUESTS);
        return runDirectPhase(http, url, body, stream, BENCH_REQUESTS);
    }

    private static BenchResult runDirectPhase(OkHttpClient http, String url, String body, boolean stream, int total) throws Exception {
        long[] totals = new long[total];
        long[] ttfts = new long[total];
        AtomicInteger next = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        long wallStart = System.nanoTime();
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> fs = new ArrayList<>();
            for (int w = 0; w < CONCURRENCY; w++) {
                fs.add(exec.submit(() -> {
                    int idx;
                    while ((idx = next.getAndIncrement()) < total) {
                        long t0 = System.nanoTime();
                        Request req = new Request.Builder()
                                .url(url)
                                .post(okhttp3.RequestBody.create(body, JSON))
                                .build();
                        try (Response r = http.newCall(req).execute()) {
                            if (r.code() != 200 || r.body() == null) {
                                errors.incrementAndGet();
                            } else if (stream) {
                                long firstNano = readStreamMeasuringTtft(r.body().source(), t0);
                                ttfts[idx] = firstNano - t0;
                            } else {
                                r.body().bytes();
                                ttfts[idx] = System.nanoTime() - t0;
                            }
                        } catch (IOException e) {
                            errors.incrementAndGet();
                        }
                        totals[idx] = System.nanoTime() - t0;
                    }
                }));
            }
            for (Future<?> f : fs) f.get();
        }
        long wallNanos = System.nanoTime() - wallStart;
        return computeResult(totals, ttfts, wallNanos, errors.get());
    }

    private static BenchResult runGatewayBench(
            OkHttpClient http, int port, BenchEnv env, String alias,
            boolean stream, int runCount, String keyPrefix) throws Exception {
        List<RunCred> runs = new ArrayList<>(runCount);
        for (int i = 0; i < runCount; i++) {
            runs.add(createRun(http, port, env.orchToken(), alias));
        }
        String body = """
                {"model":"%s","stream":%s,"max_tokens":100,"messages":[{"role":"user","content":"benchmark request"}]}
                """.formatted(alias, stream);

        runGatewayPhase(http, port, runs, body, stream, keyPrefix + "-warm-", WARMUP_REQUESTS);
        return runGatewayPhase(http, port, runs, body, stream, keyPrefix + "-run-", BENCH_REQUESTS);
    }

    private static BenchResult runGatewayPhase(
            OkHttpClient http, int port, List<RunCred> runs, String body,
            boolean stream, String keyPrefix, int total) throws Exception {
        long[] totals = new long[total];
        long[] ttfts = new long[total];
        AtomicInteger next = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        String url = "http://127.0.0.1:" + port + "/v1/chat/completions";
        long wallStart = System.nanoTime();
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> fs = new ArrayList<>();
            for (int w = 0; w < CONCURRENCY; w++) {
                fs.add(exec.submit(() -> {
                    int idx;
                    while ((idx = next.getAndIncrement()) < total) {
                        RunCred cred = runs.get(idx % runs.size());
                        long t0 = System.nanoTime();
                        Request req = new Request.Builder()
                                .url(url)
                                .header("Authorization", "Bearer " + cred.runKey())
                                .header("X-Run-Id", cred.runId())
                                .header("Idempotency-Key", keyPrefix + idx)
                                .post(okhttp3.RequestBody.create(body, JSON))
                                .build();
                        try (Response r = http.newCall(req).execute()) {
                            if (r.code() != 200 || r.body() == null) {
                                errors.incrementAndGet();
                            } else if (stream) {
                                long firstNano = readStreamMeasuringTtft(r.body().source(), t0);
                                ttfts[idx] = firstNano - t0;
                            } else {
                                r.body().bytes();
                                ttfts[idx] = System.nanoTime() - t0;
                            }
                        } catch (IOException e) {
                            errors.incrementAndGet();
                        }
                        totals[idx] = System.nanoTime() - t0;
                    }
                }));
            }
            for (Future<?> f : fs) f.get();
        }
        long wallNanos = System.nanoTime() - wallStart;
        return computeResult(totals, ttfts, wallNanos, errors.get());
    }

    private static long readStreamMeasuringTtft(BufferedSource source, long startNanos) throws IOException {
        long firstSemanticNano = -1L;
        String line;
        while ((line = source.readUtf8Line()) != null) {
            if (firstSemanticNano < 0 && line.contains("\"content\":\"")) {
                firstSemanticNano = System.nanoTime();
            }
        }
        return firstSemanticNano < 0 ? System.nanoTime() : firstSemanticNano;
    }

    private static RunCred createRun(OkHttpClient http, int port, String orchToken, String alias) throws IOException {
        Request req = new Request.Builder()
                .url("http://127.0.0.1:" + port + "/v1/runs")
                .header("Authorization", "Bearer " + orchToken)
                .post(okhttp3.RequestBody.create("""
                        {"agent":"bench-agent","budget":{"limit_micros":500000000,"currency":"USD"},
                         "limits":{"max_steps":1000,"deadline_seconds":600},
                         "routing":{"alias":"%s","mode":"pin"},
                         "capture":{"response":false},"mint_run_scoped_key":true}
                        """.formatted(alias), JSON))
                .build();
        try (Response r = http.newCall(req).execute()) {
            if (r.code() != 201 || r.body() == null) {
                throw new IllegalStateException("createRun failed: " + r.code());
            }
            Map<String, Object> parsed = CanonicalJson.parseObject(r.body().string());
            return new RunCred(CanonicalJson.string(parsed.get("id")), CanonicalJson.string(parsed.get("run_scoped_key")));
        }
    }

    private static BenchResult computeResult(long[] totals, long[] ttfts, long wallNanos, int errors) {
        Arrays.sort(totals);
        Arrays.sort(ttfts);
        double wallSec = wallNanos / 1_000_000_000.0;
        return new BenchResult(
                totals.length / wallSec,
                pctMs(totals, 0.50), pctMs(totals, 0.95), pctMs(totals, 0.99),
                pctMs(ttfts, 0.50), pctMs(ttfts, 0.99),
                errors);
    }

    private static double pctMs(long[] sortedNanos, double p) {
        int idx = Math.min(sortedNanos.length - 1, Math.max(0, (int) Math.ceil(p * sortedNanos.length) - 1));
        return sortedNanos[idx] / 1_000_000.0;
    }

    private static void printRow(String name, BenchResult r) {
        System.out.printf("| %-40s | %6.1f | %14.2f | %14.2f | %14.2f | %13.2f | %13.2f | %6d |%n",
                name, r.rps(), r.p50Ms(), r.p95Ms(), r.p99Ms(), r.p50TtftMs(), r.p99TtftMs(), r.errors());
    }

    private static void printJvmStats() {
        MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        MemoryUsage nonHeap = ManagementFactory.getMemoryMXBean().getNonHeapMemoryUsage();
        System.out.printf("JVM Heap:                      used=%.1f MiB / committed=%.1f MiB / max=%.1f MiB%n",
                heap.getUsed() / (1024.0 * 1024.0),
                heap.getCommitted() / (1024.0 * 1024.0),
                heap.getMax() / (1024.0 * 1024.0));
        System.out.printf("JVM Non-Heap:                  used=%.1f MiB / committed=%.1f MiB%n",
                nonHeap.getUsed() / (1024.0 * 1024.0),
                nonHeap.getCommitted() / (1024.0 * 1024.0));
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            System.out.printf("GC [%s]: count=%d, total_time=%d ms%n",
                    gc.getName(), gc.getCollectionCount(), gc.getCollectionTime());
        }
        printProcessRss();
    }

    private static void printProcessRss() {
        long pid = ProcessHandle.current().pid();
        try {
            if (System.getProperty("os.name", "").toLowerCase().contains("win")) {
                Process p = new ProcessBuilder("powershell.exe", "-NoProfile", "-Command",
                        "(Get-Process -Id " + pid + ").WorkingSet64").start();
                String out = new String(p.getInputStream().readAllBytes()).trim();
                p.waitFor(3, TimeUnit.SECONDS);
                if (!out.isBlank()) {
                    double rssMb = Long.parseLong(out) / (1024.0 * 1024.0);
                    System.out.printf("OS Process RSS (WorkingSet):   %.1f MiB%n", rssMb);
                }
            }
        } catch (Exception ignored) {
        }
    }

    private static String envOr(String key, String fallback) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? fallback : v;
    }

    private record BenchEnv(UUID tenantId, String orchToken, String nonStreamAlias, String streamAlias) {}
    private record RunCred(String runId, String runKey) {}
    private record BenchResult(double rps, double p50Ms, double p95Ms, double p99Ms,
                               double p50TtftMs, double p99TtftMs, int errors) {}
}
