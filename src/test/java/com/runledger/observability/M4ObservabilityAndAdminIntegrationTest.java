package com.runledger.observability;

import com.runledger.config.DevBootstrapSeeder;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.harness.OpenAiMockData;
import com.runledger.harness.ScriptedUpstream;
import com.runledger.ledger.LedgerService;
import com.runledger.ledger.LedgerService.AdmissionCommand;
import com.runledger.ledger.LedgerService.AdmittedAttempt;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.TerminalMode;
import com.runledger.run.RunService;
import com.runledger.security.AuthService;
import com.runledger.security.CryptoService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * M4 integration tests: Micrometer/Prometheus endpoint, Run Audit APIs (/steps, /events, /ledger),
 * Platform Operator vs Tenant Admin HTTP control plane (/v1/admin/*), SSRF protection, Admin audit
 * log, Cache-Control: no-store on keys, transactional/concurrent DevBootstrapSeeder, and
 * afterCommit metric accuracy.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "runledger.admin.operator-token=test-platform-operator-secret"
})
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class M4ObservabilityAndAdminIntegrationTest {

    private static final String OPERATOR_TOKEN = "test-platform-operator-secret";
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
    @Autowired CryptoService crypto;
    @Autowired MeterRegistry meterRegistry;
    @Autowired JdbcClient jdbc;
    @Autowired @Qualifier("ledgerTransactionTemplate") TransactionTemplate ledgerTx;

    @AfterAll
    static void stopUpstream() {
        UPSTREAM.close();
    }

    @Test
    void prometheusEndpointExposesRunLedgerMetricsAfterTraffic() throws Exception {
        String model = "m4-prom-model";
        UPSTREAM.register(model, (exchange, body, u) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(model),
                OpenAiMockData.contentChunk(model, "metrics-ok"),
                OpenAiMockData.finishChunk(model, "stop"),
                OpenAiMockData.usageChunk(20, 10, 30, null),
                OpenAiMockData.done())));

        UUID tenantId = controlPlane.createTenant("prom-t-" + UUID.randomUUID());
        UUID projectId = controlPlane.createProject(tenantId, "prom-p");
        UUID provId = controlPlane.createProvider("prom-prov-" + UUID.randomUUID(), UPSTREAM.baseUrl(), "sk", 30_000);
        UUID pbId = controlPlane.createPriceBook("prom-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 40_000_000L, 2_000_000L, 10_000_000L);
        UUID routeId = controlPlane.createRoute(provId, "prom-route", model,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "prom-dom");
        String alias = "prom-alias-" + UUID.randomUUID().toString().substring(0, 6);
        controlPlane.createRoutingPolicy(tenantId, "prom-pol", alias, false, 2,
                false, 2048, 8192, 256, "warn", 8, 3, List.of(routeId));
        MintedApiKey orch = controlPlane.createApiKey(tenantId, projectId, "prom-orch",
                List.of("runs:create", "runs:read", "chat:invoke"), null, null, null, null, null, null);

        HttpResult created = postRaw("/v1/runs", orch.rawToken(), Map.of(), """
                {"agent":"prom-agent","budget":{"limit_micros":2000000,"currency":"USD"},
                 "limits":{"max_steps":5,"deadline_seconds":600},
                 "routing":{"alias":"%s","mode":"pin"},"capture":{"response":true},"mint_run_scoped_key":true}
                """.formatted(alias));
        assertThat(created.status()).isEqualTo(201);
        assertThat(created.header("Cache-Control")).isEqualTo("no-store");
        Map<String, Object> runJson = CanonicalJson.parseObject(created.body());
        String runId = CanonicalJson.string(runJson.get("id"));
        String runKey = CanonicalJson.string(runJson.get("run_scoped_key"));

        String chatBody = """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"metrics"}]}
                """.formatted(alias);
        assertThat(postRaw("/v1/chat/completions", runKey,
                Map.of("X-Run-Id", runId, "Idempotency-Key", "prom-k1"), chatBody).status()).isEqualTo(200);
        // Trigger idempotent capture replay too
        HttpResult replay = postRaw("/v1/chat/completions", runKey,
                Map.of("X-Run-Id", runId, "Idempotency-Key", "prom-k1"), chatBody);
        assertThat(replay.status()).isEqualTo(200);
        assertThat(replay.header("Idempotency-Replayed")).isEqualTo("true");

        HttpResult prom = getRaw("/actuator/prometheus", null);
        assertThat(prom.status()).isEqualTo(200);
        assertThat(prom.body())
                .contains("runledger_admissions_total")
                .contains("runledger_settlements_total")
                .contains("runledger_pin_events_total")
                .contains("runledger_idempotency_total")
                .contains("runledger_inflight_attempts")
                .contains("runledger_capture_memory_bytes")
                .contains("runledger_admission_duration_seconds")
                .contains("runledger_ttft_duration_seconds")
                .contains("runledger_request_duration_seconds");
    }

    @Test
    @SuppressWarnings("unchecked")
    void auditEndpointsReturnStepsEventsAndReconciledLedgerWithStrictIsolation() throws Exception {
        String modelA = "m4-audit-a";
        String modelB = "m4-audit-b";
        UPSTREAM.register(modelA, (exchange, body, u) ->
                ScriptedUpstream.sendJson(exchange, 429, "{\"error\":{\"message\":\"busy\"}}"));
        UPSTREAM.register(modelB, (exchange, body, u) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(modelB),
                OpenAiMockData.contentChunk(modelB, "audit-ok"),
                OpenAiMockData.finishChunk(modelB, "stop"),
                OpenAiMockData.usageChunk(12, 8, 20, null),
                OpenAiMockData.done())));

        UUID tenantA = controlPlane.createTenant("audit-ta-" + UUID.randomUUID());
        UUID projA = controlPlane.createProject(tenantA, "audit-pa");
        UUID provId = controlPlane.createProvider("audit-prov-" + UUID.randomUUID(), UPSTREAM.baseUrl(), "sk", 30_000);
        UUID pbId = controlPlane.createPriceBook("audit-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 40_000_000L, 2_000_000L, 10_000_000L);
        UUID rA = controlPlane.createRoute(provId, "audit-ra", modelA, TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "aud-a");
        UUID rB = controlPlane.createRoute(provId, "audit-rb", modelB, TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "aud-b");
        String alias = "audit-alias-" + UUID.randomUUID().toString().substring(0, 6);
        controlPlane.createRoutingPolicy(tenantA, "audit-pol", alias, true, 3,
                false, 2048, 8192, 256, "warn", 8, 3, List.of(rA, rB));

        MintedApiKey orchA = controlPlane.createApiKey(tenantA, projA, "audit-orch",
                List.of("runs:create", "runs:read", "chat:invoke"), null, null, null, null, null, null);
        MintedApiKey noReadKey = controlPlane.createApiKey(tenantA, projA, "audit-noread",
                List.of("chat:invoke"), null, null, null, null, null, null);
        UUID tenantB = controlPlane.createTenant("audit-tb-" + UUID.randomUUID());
        MintedApiKey otherTenantKey = controlPlane.createApiKey(tenantB, null, "audit-other",
                List.of("runs:read"), null, null, null, null, null, null);

        HttpResult created = postRaw("/v1/runs", orchA.rawToken(), Map.of(), """
                {"agent":"audit-agent","budget":{"limit_micros":2000000,"currency":"USD"},
                 "limits":{"max_steps":5,"deadline_seconds":600},
                 "routing":{"alias":"%s","mode":"pin"},"capture":{"response":false},"mint_run_scoped_key":true}
                """.formatted(alias));
        assertThat(created.status()).isEqualTo(201);
        String runId = CanonicalJson.string(CanonicalJson.parseObject(created.body()).get("id"));
        String runKey = CanonicalJson.string(CanonicalJson.parseObject(created.body()).get("run_scoped_key"));

        HttpResult chatRes = postRaw("/v1/chat/completions", runKey,
                Map.of("X-Run-Id", runId, "Idempotency-Key", "audit-step-1"),
                """
                {"model":"%s","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"audit"}]}
                """.formatted(alias));
        assertThat(chatRes.status()).isEqualTo(200);

        HttpResult stepsRes = getRaw("/v1/runs/" + runId + "/steps", orchA.rawToken());
        assertThat(stepsRes.status()).isEqualTo(200);
        List<Map<String, Object>> steps = (List<Map<String, Object>>) CanonicalJson.parseObject(stepsRes.body()).get("steps");
        assertThat(steps).hasSize(1);
        List<Map<String, Object>> attempts = (List<Map<String, Object>>) steps.getFirst().get("attempts");
        assertThat(attempts).hasSize(2);
        assertThat(attempts.get(0).get("state")).isEqualTo("failed_pre_commit");
        assertThat(attempts.get(1).get("state")).isEqualTo("succeeded");

        HttpResult eventsRes = getRaw("/v1/runs/" + runId + "/events?limit=50", runKey);
        assertThat(eventsRes.status()).isEqualTo(200);
        assertThat(eventsRes.body())
                .contains("route_pinned")
                .contains("fallback_route_switch")
                .contains("cache_affinity_broken");

        HttpResult ledgerRes = getRaw("/v1/runs/" + runId + "/ledger", orchA.rawToken());
        assertThat(ledgerRes.status()).isEqualTo(200);
        Map<String, Object> ledgerJson = CanonicalJson.parseObject(ledgerRes.body());
        Map<String, Object> recon = (Map<String, Object>) ledgerJson.get("reconciliation");
        assertThat(recon.get("matches")).isEqualTo(true);
        assertThat((List<?>) recon.get("attempt_parity_mismatches")).isEmpty();
        assertThat((List<?>) ledgerJson.get("entries")).hasSizeGreaterThanOrEqualTo(5);

        assertThat(getRaw("/v1/runs/" + runId + "/steps", noReadKey.rawToken()).status()).isEqualTo(403);
        assertThat(getRaw("/v1/runs/" + runId + "/events", otherTenantKey.rawToken()).status()).isEqualTo(403);
        assertThat(getRaw("/v1/runs/" + runId + "/ledger", otherTenantKey.rawToken()).status()).isEqualTo(403);
    }

    @Test
    @SuppressWarnings("unchecked")
    void adminControlPlaneEnforcesOperatorVsTenantBoundarySsrfAuditLogAndNoStore() throws Exception {
        String model = "m4-admin-model";
        UPSTREAM.register(model, (exchange, body, u) -> ScriptedUpstream.sendJson(exchange, 200, """
                {"id":"adm-1","object":"chat.completion",
                 "choices":[{"index":0,"message":{"role":"assistant","content":"admin-provisioned"},"finish_reason":"stop"}],
                 "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}
                """));

        // 1) Platform Operator onboards Tenant A & Tenant B purely over HTTP!
        HttpResult tenantARes = postRaw("/v1/admin/tenants", OPERATOR_TOKEN, Map.of(), """
                {"name":"adm-ta-%s"}
                """.formatted(UUID.randomUUID()));
        assertThat(tenantARes.status()).isEqualTo(201);
        String tenantAId = CanonicalJson.string(CanonicalJson.parseObject(tenantARes.body()).get("id"));

        HttpResult adminARes = postRaw("/v1/admin/tenants/" + tenantAId + "/admin-keys", OPERATOR_TOKEN, Map.of(), """
                {"name":"adm-a-key"}
                """);
        assertThat(adminARes.status()).isEqualTo(201);
        assertThat(adminARes.header("Cache-Control")).isEqualTo("no-store");
        String adminAToken = CanonicalJson.string(CanonicalJson.parseObject(adminARes.body()).get("token"));

        HttpResult tenantBRes = postRaw("/v1/admin/tenants", OPERATOR_TOKEN, Map.of(), """
                {"name":"adm-tb-%s"}
                """.formatted(UUID.randomUUID()));
        String tenantBId = CanonicalJson.string(CanonicalJson.parseObject(tenantBRes.body()).get("id"));
        String adminBToken = CanonicalJson.string(CanonicalJson.parseObject(
                postRaw("/v1/admin/tenants/" + tenantBId + "/admin-keys", OPERATOR_TOKEN, Map.of(), "{}").body()).get("token"));

        // 2) Tenant Admin CANNOT create global resources (tenants, providers, price-books, routes -> 403)!
        assertThat(postRaw("/v1/admin/tenants", adminAToken, Map.of(), "{\"name\":\"hack\"}").status()).isEqualTo(403);
        assertThat(postRaw("/v1/admin/providers", adminAToken, Map.of(), """
                {"name":"hack-p","base_url":"http://127.0.0.1:9999/v1","auth_secret":"x"}
                """).status()).isEqualTo(403);
        assertThat(postRaw("/v1/admin/price-books", adminAToken, Map.of(), """
                {"name":"hack-pb","version":1,"currency":"USD","input_micros_per_mtok":1,"output_micros_per_mtok":1}
                """).status()).isEqualTo(403);
        assertThat(postRaw("/v1/admin/routes", adminAToken, Map.of(), """
                {"provider_id":"%s","name":"hack-r","upstream_model":"m","price_book_id":"%s","cache_domain":"d"}
                """.formatted(UUID.randomUUID(), UUID.randomUUID())).status()).isEqualTo(403);

        // 3) SSRF Guard: even Platform Operator is blocked from registering cloud metadata / private IPs!
        HttpResult ssrfMeta = postRaw("/v1/admin/providers", OPERATOR_TOKEN, Map.of(), """
                {"name":"ssrf-meta","base_url":"http://169.254.169.254/latest/meta-data/","auth_secret":"x"}
                """);
        assertThat(ssrfMeta.status()).isEqualTo(400);
        assertThat(ssrfMeta.body()).contains("ssrf_blocked");
        assertThat(postRaw("/v1/admin/providers", OPERATOR_TOKEN, Map.of(), """
                {"name":"ssrf-rfc1918","base_url":"http://10.0.0.1/v1","auth_secret":"x"}
                """).status()).isEqualTo(400);
        assertThat(postRaw("/v1/admin/providers", OPERATOR_TOKEN, Map.of(), """
                {"name":"ssrf-userinfo","base_url":"http://user:pass@127.0.0.1/v1","auth_secret":"x"}
                """).status()).isEqualTo(400);

        // 4) Platform Operator provisions allowlisted local provider, price-book, and route
        String provSecret = "sk-super-secret-must-not-appear-in-audit";
        HttpResult provRes = postRaw("/v1/admin/providers", OPERATOR_TOKEN, Map.of(), """
                {"name":"adm-prov-%s","base_url":"%s","auth_secret":"%s","request_timeout_ms":30000}
                """.formatted(UUID.randomUUID(), UPSTREAM.baseUrl(), provSecret));
        assertThat(provRes.status()).isEqualTo(201);
        String providerId = CanonicalJson.string(CanonicalJson.parseObject(provRes.body()).get("id"));

        HttpResult pbRes = postRaw("/v1/admin/price-books", OPERATOR_TOKEN, Map.of(), """
                {"name":"adm-pb-%s","version":1,"currency":"USD",
                 "input_micros_per_mtok":10000000,"output_micros_per_mtok":40000000,
                 "cache_read_micros_per_mtok":2000000,"cache_write_micros_per_mtok":10000000}
                """.formatted(UUID.randomUUID()));
        assertThat(pbRes.status()).isEqualTo(201);
        String pbId = CanonicalJson.string(CanonicalJson.parseObject(pbRes.body()).get("id"));

        HttpResult routeRes = postRaw("/v1/admin/routes", OPERATOR_TOKEN, Map.of(), """
                {"provider_id":"%s","name":"adm-route","upstream_model":"%s","terminal_mode":"require_done",
                 "max_input_tokens":128000,"max_output_tokens":8192,"context_window_tokens":128000,
                 "price_book_id":"%s","cache_domain":"adm-dom"}
                """.formatted(providerId, model, pbId));
        assertThat(routeRes.status()).isEqualTo(201);
        String routeId = CanonicalJson.string(CanonicalJson.parseObject(routeRes.body()).get("id"));

        // 5) Tenant A Admin provisions project, budget epochs, routing policy, and orchestrator key
        HttpResult projRes = postRaw("/v1/admin/projects", adminAToken, Map.of(), "{\"name\":\"admin-proj-1\"}");
        assertThat(projRes.status()).isEqualTo(201);
        String projectId = CanonicalJson.string(CanonicalJson.parseObject(projRes.body()).get("id"));

        assertThat(postRaw("/v1/admin/budget-accounts/rotate", adminAToken, Map.of(), """
                {"scope_type":"tenant","currency":"USD","limit_micros":50000000}
                """).status()).isEqualTo(201);
        assertThat(postRaw("/v1/admin/budget-accounts/rotate", adminAToken, Map.of(), """
                {"scope_type":"project","scope_id":"%s","currency":"USD","limit_micros":10000000}
                """.formatted(projectId)).status()).isEqualTo(201);

        String alias = "adm-alias-" + UUID.randomUUID().toString().substring(0, 6);
        assertThat(postRaw("/v1/admin/routing-policies", adminAToken, Map.of(), """
                {"name":"adm-pol","alias":"%s","allow_fallback":false,"max_attempts":2,
                 "allow_output_clamp":false,"default_max_output_tokens":2048,"max_output_tokens_cap":8192,
                 "min_output_tokens":256,"loop_guard_mode":"warn","loop_guard_window":8,"loop_guard_threshold":3,
                 "candidate_route_ids":["%s"]}
                """.formatted(alias, routeId)).status()).isEqualTo(201);

        // expires_in_seconds <= 0 MUST be rejected 400!
        assertThat(postRaw("/v1/admin/api-keys", adminAToken, Map.of(), """
                {"name":"bad-exp","scopes":["chat:invoke"],"expires_in_seconds":0}
                """).status()).isEqualTo(400);

        HttpResult keyRes = postRaw("/v1/admin/api-keys", adminAToken, Map.of(), """
                {"name":"adm-orch","project_id":"%s","scopes":["runs:create","runs:read","chat:invoke"],"expires_in_seconds":3600}
                """.formatted(projectId));
        assertThat(keyRes.status()).isEqualTo(201);
        assertThat(keyRes.header("Cache-Control")).isEqualTo("no-store");
        String orchToken = CanonicalJson.string(CanonicalJson.parseObject(keyRes.body()).get("token"));

        // 6) Execute governed chat & verify reconcile + audit log isolation (with ZERO raw secrets!)
        HttpResult runRes = postRaw("/v1/runs", orchToken, Map.of(), """
                {"agent":"adm-agent","budget":{"limit_micros":2000000,"currency":"USD"},
                 "limits":{"max_steps":5,"deadline_seconds":600},
                 "routing":{"alias":"%s","mode":"pin"},"mint_run_scoped_key":true}
                """.formatted(alias));
        assertThat(runRes.status()).isEqualTo(201);
        assertThat(runRes.header("Cache-Control")).isEqualTo("no-store");
        String runId = CanonicalJson.string(CanonicalJson.parseObject(runRes.body()).get("id"));
        String runScopedKey = CanonicalJson.string(CanonicalJson.parseObject(runRes.body()).get("run_scoped_key"));

        HttpResult chatRes = postRaw("/v1/chat/completions", runScopedKey,
                Map.of("X-Run-Id", runId, "Idempotency-Key", "adm-chat-1"),
                """
                {"model":"%s","stream":false,"max_tokens":50,"messages":[{"role":"user","content":"hello admin"}]}
                """.formatted(alias));
        assertThat(chatRes.status()).isEqualTo(200);
        assertThat(chatRes.body()).contains("admin-provisioned");

        HttpResult reconA = getRaw("/v1/admin/reconcile", adminAToken);
        assertThat(reconA.status()).isEqualTo(200);
        Map<String, Object> reconAJson = CanonicalJson.parseObject(reconA.body());
        assertThat(reconAJson.get("all_matched")).isEqualTo(true);
        assertThat(((Number) reconAJson.get("accounts_checked")).intValue()).isEqualTo(3);

        // Audit logs: Tenant A sees its mutations (no raw tokens/secrets); Tenant B sees ZERO of Tenant A's!
        HttpResult auditA = getRaw("/v1/admin/audit-logs?limit=50", adminAToken);
        assertThat(auditA.status()).isEqualTo(200);
        assertThat(auditA.body())
                .contains("create_project")
                .contains("rotate_budget_account")
                .contains("create_routing_policy")
                .contains("create_api_key")
                .doesNotContain(orchToken)
                .doesNotContain(adminAToken)
                .doesNotContain(provSecret);

        HttpResult auditB = getRaw("/v1/admin/audit-logs?limit=50", adminBToken);
        assertThat(auditB.status()).isEqualTo(200);
        assertThat(auditB.body()).doesNotContain(tenantAId).doesNotContain("admin-proj-1");

        HttpResult auditPlatform = getRaw("/v1/admin/audit-logs?limit=50", OPERATOR_TOKEN);
        assertThat(auditPlatform.status()).isEqualTo(200);
        assertThat(auditPlatform.body()).contains("create_provider").doesNotContain(provSecret);

        // Tenant B cross-tenant rejection
        assertThat(postRaw("/v1/admin/projects", orchToken, Map.of(), "{\"name\":\"nope\"}").status()).isEqualTo(403);
        assertThat(getRaw("/v1/admin/reconcile", runScopedKey).status()).isEqualTo(403);
        assertThat(postRaw("/v1/admin/budget-accounts/rotate", adminBToken, Map.of(), """
                {"scope_type":"tenant","scope_id":"%s","currency":"USD","limit_micros":1}
                """.formatted(tenantAId)).status()).isEqualTo(403);
        assertThat(postRaw("/v1/admin/budget-accounts/rotate", adminBToken, Map.of(), """
                {"scope_type":"project","scope_id":"%s","currency":"USD","limit_micros":1}
                """.formatted(projectId)).status()).isEqualTo(403);
        HttpResult reconB = getRaw("/v1/admin/reconcile", adminBToken);
        assertThat(reconB.status()).isEqualTo(200);
        assertThat(((Number) CanonicalJson.parseObject(reconB.body()).get("accounts_checked")).intValue()).isZero();
    }

    @Test
    void devBootstrapSeederIsTransactionalConcurrentSafeAndRecoversFromPartialFailure() throws Exception {
        // 1) Partial-failure rollback test: pre-insert conflicting provider name 'dev-openai-upstream'
        //    so seeding fails mid-way -> entire TX MUST roll back leaving ZERO orphan 'dev-demo-tenant'!
        UUID conflictProvId = controlPlane.createProvider("dev-openai-upstream", UPSTREAM.baseUrl(), "sk-conflict", 30_000);
        DevBootstrapSeeder seeder = new DevBootstrapSeeder(jdbc, ledgerTx, controlPlane, UPSTREAM.baseUrl(), "sk-seed", "");

        assertThatThrownBy(seeder::seedIfMissing).isInstanceOf(DataIntegrityViolationException.class);
        Integer orphanTenants = jdbc.sql("SELECT COUNT(*) FROM tenants WHERE name = 'dev-demo-tenant'")
                .query(Integer.class).single();
        assertThat(orphanTenants).isZero();

        // Remove the conflict -> now launch 4 concurrent seedIfMissing() calls -> EXACTLY ONE creates!
        jdbc.sql("DELETE FROM providers WHERE id = :id").param("id", conflictProvId).update();

        CountDownLatch go = new CountDownLatch(1);
        List<DevBootstrapSeeder.SeedSummary> summaries = new ArrayList<>();
        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<DevBootstrapSeeder.SeedSummary>> fs = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                fs.add(exec.submit(() -> {
                    go.await();
                    return seeder.seedIfMissing();
                }));
            }
            go.countDown();
            for (Future<DevBootstrapSeeder.SeedSummary> f : fs) {
                summaries.add(f.get());
            }
        }
        long createdCount = summaries.stream().filter(DevBootstrapSeeder.SeedSummary::created).count();
        assertThat(createdCount).isEqualTo(1);
        Integer totalDemoTenants = jdbc.sql("SELECT COUNT(*) FROM tenants WHERE name = 'dev-demo-tenant'")
                .query(Integer.class).single();
        assertThat(totalDemoTenants).isEqualTo(1);
    }

    @Test
    void postCommitMetricsDoNotCountFailedRetryClaimOrRolledBackTransactions() throws Exception {
        String model = "m4-postcommit-model";
        UPSTREAM.register(model, (exchange, body, u) ->
                ScriptedUpstream.sendJson(exchange, 429, "{\"error\":{\"message\":\"rate_limit\"}}"));

        UUID tenantId = controlPlane.createTenant("pc-t-" + UUID.randomUUID());
        UUID projectId = controlPlane.createProject(tenantId, "pc-p");
        UUID provId = controlPlane.createProvider("pc-prov-" + UUID.randomUUID(), UPSTREAM.baseUrl(), "sk", 30_000);
        UUID pbId = controlPlane.createPriceBook("pc-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 40_000_000L, 2_000_000L, 10_000_000L);
        UUID routeId = controlPlane.createRoute(provId, "pc-route", model,
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "pc-dom");
        String alias = "pc-alias-" + UUID.randomUUID().toString().substring(0, 6);
        controlPlane.createRoutingPolicy(tenantId, "pc-pol", alias, false, 2,
                false, 2048, 8192, 256, "off", 8, 3, List.of(routeId));
        MintedApiKey orch = controlPlane.createApiKey(tenantId, projectId, "pc-orch",
                List.of("runs:create", "runs:read", "runs:cancel", "chat:invoke"), null, null, null, null, null, null);

        HttpResult created = postRaw("/v1/runs", orch.rawToken(), Map.of(), """
                {"agent":"pc-agent","budget":{"limit_micros":2000000,"currency":"USD"},
                 "limits":{"max_steps":5,"deadline_seconds":600},
                 "routing":{"alias":"%s","mode":"pin"},"mint_run_scoped_key":true}
                """.formatted(alias));
        String runId = CanonicalJson.string(CanonicalJson.parseObject(created.body()).get("id"));
        String runKey = CanonicalJson.string(CanonicalJson.parseObject(created.body()).get("run_scoped_key"));
        String chatBody = """
                {"model":"%s","stream":false,"max_tokens":50,"messages":[{"role":"user","content":"retry me"}]}
                """.formatted(alias);

        // Step 1 fails 429 -> retryable_failed
        assertThat(postRaw("/v1/chat/completions", runKey,
                Map.of("X-Run-Id", runId, "Idempotency-Key", "pc-k1"), chatBody).status()).isEqualTo(429);

        // Cancel the Run so retry claim MUST fail with 409 run_not_active!
        assertThat(postRaw("/v1/runs/" + runId + "/cancel", orch.rawToken(), Map.of(), "{}").status()).isEqualTo(200);

        double retryClaimedBefore = counterValue("runledger.idempotency.total", "outcome", "retry_claimed");
        HttpResult rejectedRetry = postRaw("/v1/chat/completions", runKey,
                Map.of("X-Run-Id", runId, "Idempotency-Key", "pc-k1"), chatBody);
        assertThat(rejectedRetry.status()).isEqualTo(409);
        double retryClaimedAfter = counterValue("runledger.idempotency.total", "outcome", "retry_claimed");
        assertThat(retryClaimedAfter).isEqualTo(retryClaimedBefore); // Failed retry claim did NOT increment metric!

        // Rolled-back transaction inside ledgerTx MUST NOT increment settlement metrics!
        var caller = authService.authenticate("Bearer " + orch.rawToken());
        var run2 = runService.createRun(caller, new RunService.CreateRunRequest(
                "rb-agent", alias, 2_000_000L, "USD", 5, 600, null,
                false, null, null, null, false, Map.of()));
        AdmittedAttempt att = ledgerService.admitNewStep(new AdmissionCommand(
                run2.runId(), "rb-k1", crypto.requestHmac("rb-k1"), alias, 100, 50, null)).orElseThrow();

        double preCommitRelBefore = counterValue("runledger.settlements.total", "reason", "pre_commit_release");
        ledgerTx.executeWithoutResult(status -> {
            ledgerService.settlePreCommitRelease(
                    run2.runId(), att.stepId(), att.attemptId(), false, "rolled_back", null, true);
            status.setRollbackOnly();
        });
        double preCommitRelAfter = counterValue("runledger.settlements.total", "reason", "pre_commit_release");
        assertThat(preCommitRelAfter).isEqualTo(preCommitRelBefore); // Rolled-back TX did NOT increment metric!
    }

    private double counterValue(String name, String tagKey, String tagVal) {
        Counter c = meterRegistry.find(name).tag(tagKey, tagVal).counter();
        return c == null ? 0.0 : c.count();
    }

    private HttpResult postRaw(String path, String token, Map<String, String> extraHeaders, String body)
            throws IOException {
        Request.Builder b = new Request.Builder()
                .url("http://127.0.0.1:" + port + path)
                .post(okhttp3.RequestBody.create(body, JSON));
        if (token != null) {
            b.header("Authorization", "Bearer " + token);
        }
        extraHeaders.forEach(b::header);
        try (Response resp = HTTP.newCall(b.build()).execute()) {
            return new HttpResult(resp.code(), resp.headers(), resp.body() == null ? "" : resp.body().string());
        }
    }

    private HttpResult getRaw(String path, String token) throws IOException {
        Request.Builder b = new Request.Builder()
                .url("http://127.0.0.1:" + port + path)
                .get();
        if (token != null) {
            b.header("Authorization", "Bearer " + token);
        }
        try (Response resp = HTTP.newCall(b.build()).execute()) {
            return new HttpResult(resp.code(), resp.headers(), resp.body() == null ? "" : resp.body().string());
        }
    }

    private record HttpResult(int status, okhttp3.Headers headers, String body) {
        String header(String name) {
            return headers.get(name);
        }
    }
}
