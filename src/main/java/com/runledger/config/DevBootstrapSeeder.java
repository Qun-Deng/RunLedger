package com.runledger.config;

import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.protocol.TerminalMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Strictly opt-in development/Docker bootstrap seeder ({@code runledger.dev-seed.enabled=true}).
 *
 * <p>Disabled by default. Executes atomically inside a single PostgreSQL transaction protected by
 * {@code pg_advisory_xact_lock} so concurrent replica startups or partial failures can never leave
 * a half-seeded tenant. Plaintext API keys are NEVER written to application logs; only safe key
 * prefixes are logged (and tokens can optionally be written to an explicit local dev output file).</p>
 */
@Component
@ConditionalOnProperty(prefix = "runledger.dev-seed", name = "enabled", havingValue = "true")
public class DevBootstrapSeeder implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(DevBootstrapSeeder.class);
    private static final long SEED_LOCK_KEY = 0x524C5F53454544L; // "RL_SEED"

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ControlPlaneService controlPlane;
    private final String upstreamBaseUrl;
    private final String upstreamApiKey;
    private final String outputFile;

    public DevBootstrapSeeder(
            @Qualifier("jdbcClient") JdbcClient jdbc,
            @Qualifier("ledgerTransactionTemplate") TransactionTemplate tx,
            ControlPlaneService controlPlane,
            @Value("${runledger.dev-seed.upstream-base-url:https://api.openai.com/v1}") String upstreamBaseUrl,
            @Value("${runledger.dev-seed.upstream-api-key:sk-set-real-openai-api-key}") String upstreamApiKey,
            @Value("${runledger.dev-seed.output-file:}") String outputFile) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.controlPlane = controlPlane;
        this.upstreamBaseUrl = upstreamBaseUrl;
        this.upstreamApiKey = upstreamApiKey;
        this.outputFile = outputFile == null ? "" : outputFile.trim();
    }

    public record SeedSummary(boolean created, UUID tenantId, UUID projectId, String alias,
                              String adminPrefix, String adminToken,
                              String orchestratorPrefix, String orchestratorToken) {
    }

    @Override
    public void run(ApplicationArguments args) {
        SeedSummary summary = seedIfMissing();
        if (summary.created()) {
            // Security: NEVER write plaintext API keys into container/application logs!
            log.info("Dev bootstrap seeded tenant={} project={} alias={} admin_key_prefix={} orchestrator_key_prefix={}",
                    summary.tenantId(), summary.projectId(), summary.alias(),
                    summary.adminPrefix(), summary.orchestratorPrefix());
            if (!outputFile.isEmpty()) {
                try {
                    String content = "ADMIN_API_KEY=" + summary.adminToken() + "\n"
                            + "ORCHESTRATOR_API_KEY=" + summary.orchestratorToken() + "\n";
                    Files.writeString(Path.of(outputFile), content, StandardCharsets.UTF_8);
                    log.info("Dev bootstrap keys written to {}", outputFile);
                } catch (Exception e) {
                    log.warn("Could not write dev bootstrap output file {}: {}", outputFile, e.getMessage());
                }
            }
        } else {
            log.info("Dev bootstrap already present for tenant={} (skipping duplicate seed)", summary.tenantId());
        }
    }

    /**
     * Atomically checks and seeds all demo resources inside a single PostgreSQL transaction
     * serialized by {@code pg_advisory_xact_lock}. Any failure rolls back the entire seed.
     */
    public SeedSummary seedIfMissing() {
        return tx.execute(status -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(:key)")
                    .param("key", SEED_LOCK_KEY)
                    .query(String.class)
                    .optional();

            Optional<UUID> existingTenant = jdbc.sql("""
                    SELECT t.id FROM tenants t
                    JOIN routing_policies rp ON rp.tenant_id = t.id AND rp.alias = 'demo-agent'
                    WHERE t.name = 'dev-demo-tenant'
                    LIMIT 1
                    """)
                    .query(UUID.class)
                    .optional();
            if (existingTenant.isPresent()) {
                UUID projectId = jdbc.sql("SELECT id FROM projects WHERE tenant_id = :t ORDER BY created_at LIMIT 1")
                        .param("t", existingTenant.get())
                        .query(UUID.class)
                        .optional()
                        .orElse(null);
                return new SeedSummary(false, existingTenant.get(), projectId, "demo-agent",
                        null, null, null, null);
            }

            UUID tenantId = controlPlane.createTenant("dev-demo-tenant");
            UUID projectId = controlPlane.createProject(tenantId, "dev-demo-project");
            controlPlane.rotateAccountEpoch("tenant", tenantId, "USD", 500_000_000L);
            controlPlane.rotateAccountEpoch("project", projectId, "USD", 100_000_000L);

            UUID providerId = controlPlane.createProvider("dev-openai-upstream", upstreamBaseUrl, upstreamApiKey, 60_000);
            UUID priceBookId = controlPlane.createPriceBook(
                    "dev-gpt-book", 1, "USD", 2_500_000L, 10_000_000L, 1_250_000L, 2_500_000L);
            UUID primaryRoute = controlPlane.createRoute(
                    providerId, "dev-primary", "gpt-4o-mini",
                    TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, priceBookId, "dev-domain-primary");
            UUID fallbackRoute = controlPlane.createRoute(
                    providerId, "dev-fallback", "gpt-4o-mini-backup",
                    TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, priceBookId, "dev-domain-fallback");

            controlPlane.createRoutingPolicy(
                    tenantId, "dev-demo-policy", "demo-agent",
                    true, 3, true, 2048, 8192, 256,
                    "warn", 8, 3, List.of(primaryRoute, fallbackRoute));

            MintedApiKey adminKey = controlPlane.createApiKey(
                    tenantId, projectId, "dev-admin-key",
                    List.of("admin:write", "admin:read", "runs:read"),
                    null, null, null, null, null, null);
            MintedApiKey orchKey = controlPlane.createApiKey(
                    tenantId, projectId, "dev-orchestrator-key",
                    List.of("runs:create", "runs:read", "runs:cancel", "chat:invoke"),
                    null, 20_000_000L, 50, 3600, 20, null);

            controlPlane.recordAdminAudit("dev_bootstrap_seeder", "seed_demo_environment", "tenant", tenantId.toString(),
                    Map.of("tenant_id", tenantId.toString(), "project_id", projectId.toString(),
                            "admin_prefix", adminKey.prefix(), "orchestrator_prefix", orchKey.prefix()));

            return new SeedSummary(true, tenantId, projectId, "demo-agent",
                    adminKey.prefix(), adminKey.rawToken(), orchKey.prefix(), orchKey.rawToken());
        });
    }
}
