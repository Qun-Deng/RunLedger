package com.runledger.controlplane;

import com.runledger.api.ApiError;
import com.runledger.ledger.LedgerException;
import com.runledger.pricing.PricingEngine.PriceBookSnapshot;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.TerminalMode;
import com.runledger.security.CryptoService;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Control-plane repository and in-memory snapshot cache for Tenants, Projects, Budget Account
 * Epochs (ADR-0002), Providers, PriceBooks, Routes, Policies, and API Keys (ADR-0009).
 *
 * <p>Snapshots are immutable and cached in memory so hot-path pin-race price recomputation inside
 * a Run row lock is strictly O(1) with zero DB/network I/O (ADR-0006 & ADR-0010).</p>
 */
@Service
public class ControlPlaneService {

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final CryptoService crypto;

    private final Map<UUID, RouteSnapshot> routeCache = new ConcurrentHashMap<>();
    private final Map<UUID, PolicySnapshot> policyCache = new ConcurrentHashMap<>();

    public ControlPlaneService(
            @Qualifier("jdbcClient") JdbcClient jdbc,
            @Qualifier("ledgerTransactionTemplate") TransactionTemplate tx,
            CryptoService crypto) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.crypto = crypto;
    }

    public record RouteSnapshot(
            UUID id,
            UUID providerId,
            String name,
            String providerBaseUrl,
            String providerAuthPlaintext,
            String upstreamModel,
            TerminalMode terminalMode,
            boolean supportsStreamUsage,
            int maxInputTokens,
            int maxOutputTokens,
            String cacheDomain,
            PriceBookSnapshot priceBook) {
    }

    public record PolicySnapshot(
            UUID id,
            UUID tenantId,
            String name,
            String alias,
            boolean allowFallback,
            int maxAttempts,
            int perAttemptTimeoutMs,
            int firstSemanticTimeoutMs,
            int idleChunkTimeoutMs,
            boolean allowOutputClamp,
            int defaultMaxOutputTokens,
            int maxOutputTokensCap,
            int minOutputTokens,
            String loopGuardMode,
            int loopGuardWindow,
            int loopGuardThreshold,
            List<UUID> candidateRouteIds) {
    }

    public record MintedApiKey(UUID id, String prefix, String rawToken) {
    }

    public UUID createTenant(String name) {
        UUID id = UUID.randomUUID();
        jdbc.sql("INSERT INTO tenants (id, name) VALUES (:id, :name)")
                .param("id", id)
                .param("name", name)
                .update();
        return id;
    }

    public UUID createProject(UUID tenantId, String name) {
        UUID id = UUID.randomUUID();
        jdbc.sql("INSERT INTO projects (id, tenant_id, name) VALUES (:id, :tenantId, :name)")
                .param("id", id)
                .param("tenantId", tenantId)
                .param("name", name)
                .update();
        return id;
    }

    public boolean projectBelongsToTenant(UUID tenantId, UUID projectId) {
        Integer cnt = jdbc.sql("SELECT COUNT(*) FROM projects WHERE id = :projectId AND tenant_id = :tenantId")
                .param("projectId", projectId)
                .param("tenantId", tenantId)
                .query(Integer.class)
                .single();
        return cnt != null && cnt > 0;
    }

    public boolean tenantExists(UUID tenantId) {
        Integer cnt = jdbc.sql("SELECT COUNT(*) FROM tenants WHERE id = :tenantId")
                .param("tenantId", tenantId)
                .query(Integer.class)
                .single();
        return cnt != null && cnt > 0;
    }

    public void recordAdminAudit(
            String actor, String action, String targetType, String targetId, Map<String, Object> payload) {
        jdbc.sql("""
                INSERT INTO admin_audit_log (actor, action, target_type, target_id, payload)
                VALUES (:actor, :action, :targetType, :targetId, CAST(:payload AS jsonb))
                """)
                .param("actor", actor)
                .param("action", action)
                .param("targetType", targetType)
                .param("targetId", targetId)
                .param("payload", CanonicalJson.write(payload == null ? Map.of() : payload))
                .update();
    }

    public List<Map<String, Object>> listAdminAuditLogs(UUID tenantIdOrNull, int limit) {
        int bounded = Math.max(1, Math.min(500, limit));
        String sql = tenantIdOrNull == null
                ? """
                  SELECT id, actor, action, target_type, target_id, payload::text AS payload_text, created_at
                  FROM admin_audit_log
                  ORDER BY id DESC
                  LIMIT :limit
                  """
                : """
                  SELECT id, actor, action, target_type, target_id, payload::text AS payload_text, created_at
                  FROM admin_audit_log
                  WHERE payload->>'tenant_id' = :tenantId
                  ORDER BY id DESC
                  LIMIT :limit
                  """;
        var spec = jdbc.sql(sql).param("limit", bounded);
        if (tenantIdOrNull != null) {
            spec = spec.param("tenantId", tenantIdOrNull.toString());
        }
        return spec.query((rs, rowNum) -> {
            Map<String, Object> m = new java.util.LinkedHashMap<>();
            m.put("id", rs.getLong("id"));
            m.put("actor", rs.getString("actor"));
            m.put("action", rs.getString("action"));
            m.put("target_type", rs.getString("target_type"));
            m.put("target_id", rs.getString("target_id"));
            String p = rs.getString("payload_text");
            m.put("payload", p == null ? Map.of() : CanonicalJson.parseObject(p));
            m.put("created_at", rs.getTimestamp("created_at").toInstant().toString());
            return m;
        }).list();
    }

    /**
     * Opens a new budget account epoch for a tenant or project, atomically closing any existing
     * open epoch first (ADR-0002). Existing Runs stay bound to their creation-time epoch.
     */
    public UUID rotateAccountEpoch(String scopeType, UUID scopeId, String currency, Long limitMicros) {
        if (!"tenant".equals(scopeType) && !"project".equals(scopeType)) {
            throw new IllegalArgumentException("rotateAccountEpoch only applies to tenant/project");
        }
        return tx.execute(status -> {
            jdbc.sql("""
                    UPDATE budget_accounts
                    SET closed_at = now()
                    WHERE scope_type = :scopeType AND scope_id = :scopeId
                      AND currency = :currency AND closed_at IS NULL
                    """)
                    .param("scopeType", scopeType)
                    .param("scopeId", scopeId)
                    .param("currency", currency)
                    .update();

            UUID newId = UUID.randomUUID();
            jdbc.sql("""
                    INSERT INTO budget_accounts (id, scope_type, scope_id, currency, limit_micros)
                    VALUES (:id, :scopeType, :scopeId, :currency, :limitMicros)
                    """)
                    .param("id", newId)
                    .param("scopeType", scopeType)
                    .param("scopeId", scopeId)
                    .param("currency", currency)
                    .param("limitMicros", limitMicros)
                    .update();
            return newId;
        });
    }

    public UUID createProvider(String name, String baseUrl, String authSecret, int requestTimeoutMs) {
        UUID id = UUID.randomUUID();
        byte[] aad = ("provider_auth:" + id).getBytes(StandardCharsets.UTF_8);
        byte[] encrypted = crypto.encrypt(authSecret.getBytes(StandardCharsets.UTF_8), aad);
        jdbc.sql("""
                INSERT INTO providers (id, name, kind, base_url, auth_encrypted, request_timeout_ms)
                VALUES (:id, :name, 'openai_chat_v1', :baseUrl, :authEncrypted, :timeoutMs)
                """)
                .param("id", id)
                .param("name", name)
                .param("baseUrl", baseUrl)
                .param("authEncrypted", encrypted)
                .param("timeoutMs", requestTimeoutMs)
                .update();
        return id;
    }

    public UUID createPriceBook(
            String name,
            int version,
            String currency,
            long inputMicrosPerMtok,
            long outputMicrosPerMtok,
            Long cacheReadMicrosPerMtok,
            Long cacheWriteMicrosPerMtok) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO price_books (
                    id, name, version, currency,
                    input_micros_per_mtok, output_micros_per_mtok,
                    cache_read_micros_per_mtok, cache_write_micros_per_mtok
                ) VALUES (
                    :id, :name, :version, :currency,
                    :inRate, :outRate, :cacheRead, :cacheWrite
                )
                """)
                .param("id", id)
                .param("name", name)
                .param("version", version)
                .param("currency", currency)
                .param("inRate", inputMicrosPerMtok)
                .param("outRate", outputMicrosPerMtok)
                .param("cacheRead", cacheReadMicrosPerMtok)
                .param("cacheWrite", cacheWriteMicrosPerMtok)
                .update();
        return id;
    }

    public UUID createRoute(
            UUID providerId,
            String name,
            String upstreamModel,
            TerminalMode terminalMode,
            int maxInputTokens,
            int maxOutputTokens,
            int contextWindowTokens,
            UUID priceBookId,
            String cacheDomain) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO routes (
                    id, provider_id, name, upstream_model,
                    terminal_mode, max_input_tokens, max_output_tokens, context_window_tokens,
                    price_book_id, cache_domain
                ) VALUES (
                    :id, :providerId, :name, :upstreamModel,
                    :terminalMode, :maxIn, :maxOut, :ctxWindow,
                    :priceBookId, :cacheDomain
                )
                """)
                .param("id", id)
                .param("providerId", providerId)
                .param("name", name)
                .param("upstreamModel", upstreamModel)
                .param("terminalMode", terminalMode.wireName())
                .param("maxIn", maxInputTokens)
                .param("maxOut", maxOutputTokens)
                .param("ctxWindow", contextWindowTokens)
                .param("priceBookId", priceBookId)
                .param("cacheDomain", cacheDomain)
                .update();
        routeCache.remove(id);
        return id;
    }

    public UUID createRoutingPolicy(
            UUID tenantId,
            String name,
            String alias,
            boolean allowFallback,
            int maxAttempts,
            boolean allowOutputClamp,
            int defaultMaxOutputTokens,
            int maxOutputTokensCap,
            int minOutputTokens,
            String loopGuardMode,
            int loopGuardWindow,
            int loopGuardThreshold,
            List<UUID> orderedCandidateRouteIds) {
        return tx.execute(status -> {
            UUID id = UUID.randomUUID();
            jdbc.sql("""
                    INSERT INTO routing_policies (
                        id, tenant_id, name, alias, allow_fallback, max_attempts,
                        allow_output_clamp, default_max_output_tokens, max_output_tokens_cap, min_output_tokens,
                        loop_guard_mode, loop_guard_window, loop_guard_threshold
                    ) VALUES (
                        :id, :tenantId, :name, :alias, :allowFallback, :maxAttempts,
                        :allowClamp, :defaultOut, :capOut, :minOut,
                        :loopMode, :loopWindow, :loopThreshold
                    )
                    """)
                    .param("id", id)
                    .param("tenantId", tenantId)
                    .param("name", name)
                    .param("alias", alias)
                    .param("allowFallback", allowFallback)
                    .param("maxAttempts", maxAttempts)
                    .param("allowClamp", allowOutputClamp)
                    .param("defaultOut", defaultMaxOutputTokens)
                    .param("capOut", maxOutputTokensCap)
                    .param("minOut", minOutputTokens)
                    .param("loopMode", loopGuardMode)
                    .param("loopWindow", loopGuardWindow)
                    .param("loopThreshold", loopGuardThreshold)
                    .update();
            for (int i = 0; i < orderedCandidateRouteIds.size(); i++) {
                jdbc.sql("""
                        INSERT INTO routing_policy_candidates (policy_id, route_id, priority)
                        VALUES (:policyId, :routeId, :priority)
                        """)
                        .param("policyId", id)
                        .param("routeId", orderedCandidateRouteIds.get(i))
                        .param("priority", i)
                        .update();
            }
            policyCache.remove(id);
            return id;
        });
    }

    public MintedApiKey createApiKey(
            UUID tenantId,
            UUID projectId,
            String name,
            List<String> scopes,
            UUID runId,
            Long maxRunLimitMicros,
            Integer maxRunSteps,
            Integer maxRunDeadlineSeconds,
            Integer maxActiveRuns,
            Instant expiresAt) {
        if (projectId != null) {
            Integer owns = jdbc.sql("""
                    SELECT COUNT(*) FROM projects WHERE id = :projectId AND tenant_id = :tenantId
                    """)
                    .param("projectId", projectId)
                    .param("tenantId", tenantId)
                    .query(Integer.class)
                    .single();
            if (owns == 0) {
                throw new LedgerException(ApiError.invalidRequest(
                        "project_tenant_mismatch", "project_id",
                        "Project " + projectId + " does not belong to tenant " + tenantId));
            }
        }
        UUID id = UUID.randomUUID();
        String prefix = "k" + crypto.randomTokenHex(6);
        String secret = crypto.randomTokenHex(24);
        byte[] keyHash = crypto.hashApiKeySecret(secret);
        String rawToken = "lg_" + prefix + "_" + secret;

        jdbc.sql("""
                INSERT INTO api_keys (
                    id, tenant_id, project_id, name, prefix, key_hash, scopes, run_id,
                    max_run_limit_micros, max_run_steps, max_run_deadline_seconds, max_active_runs, expires_at
                ) VALUES (
                    :id, :tenantId, :projectId, :name, :prefix, :keyHash, :scopes, :runId,
                    :maxLimit, :maxSteps, :maxDeadline, :maxActive, :expiresAt
                )
                """)
                .param("id", id)
                .param("tenantId", tenantId)
                .param("projectId", projectId)
                .param("name", name)
                .param("prefix", prefix)
                .param("keyHash", keyHash)
                .param("scopes", scopes.toArray(String[]::new))
                .param("runId", runId)
                .param("maxLimit", maxRunLimitMicros)
                .param("maxSteps", maxRunSteps)
                .param("maxDeadline", maxRunDeadlineSeconds)
                .param("maxActive", maxActiveRuns)
                .param("expiresAt", expiresAt == null ? null : java.sql.Timestamp.from(expiresAt))
                .update();

        return new MintedApiKey(id, prefix, rawToken);
    }

    public RouteSnapshot getRouteSnapshot(UUID routeId) {
        return routeCache.computeIfAbsent(routeId, this::loadRouteSnapshot);
    }

    public Optional<RouteSnapshot> getCachedRouteSnapshot(UUID routeId) {
        return Optional.ofNullable(routeCache.get(routeId));
    }

    public PolicySnapshot getPolicySnapshot(UUID policyId) {
        return policyCache.computeIfAbsent(policyId, this::loadPolicySnapshot);
    }

    public Optional<PolicySnapshot> findPolicyByAlias(UUID tenantId, String alias) {
        Optional<UUID> policyId = jdbc.sql("""
                SELECT id FROM routing_policies
                WHERE alias = :alias AND (tenant_id = :tenantId OR tenant_id IS NULL)
                ORDER BY tenant_id NULLS LAST
                LIMIT 1
                """)
                .param("alias", alias)
                .param("tenantId", tenantId)
                .query(UUID.class)
                .optional();
        return policyId.map(this::getPolicySnapshot);
    }

    public void preloadPolicyRoutes(PolicySnapshot policy) {
        for (UUID routeId : policy.candidateRouteIds()) {
            getRouteSnapshot(routeId);
        }
    }

    public void invalidateCaches() {
        routeCache.clear();
        policyCache.clear();
    }

    private RouteSnapshot loadRouteSnapshot(UUID routeId) {
        return jdbc.sql("""
                SELECT r.id, r.provider_id, r.name, p.base_url, p.auth_encrypted,
                       r.upstream_model, r.terminal_mode, r.supports_stream_usage,
                       r.max_input_tokens, r.max_output_tokens, r.cache_domain,
                       pb.id AS pb_id, pb.name AS pb_name, pb.version AS pb_version, pb.currency,
                       pb.input_micros_per_mtok, pb.output_micros_per_mtok,
                       pb.cache_read_micros_per_mtok, pb.cache_write_micros_per_mtok
                FROM routes r
                JOIN providers p ON p.id = r.provider_id
                JOIN price_books pb ON pb.id = r.price_book_id
                WHERE r.id = :routeId AND r.status = 'active' AND p.status = 'active'
                """)
                .param("routeId", routeId)
                .query((rs, rowNum) -> {
                    UUID providerId = rs.getObject("provider_id", UUID.class);
                    byte[] encrypted = rs.getBytes("auth_encrypted");
                    byte[] aad = ("provider_auth:" + providerId).getBytes(StandardCharsets.UTF_8);
                    String authPlain = new String(crypto.decrypt(encrypted, aad), StandardCharsets.UTF_8);
                    PriceBookSnapshot pb = new PriceBookSnapshot(
                            rs.getObject("pb_id", UUID.class),
                            rs.getString("pb_name"),
                            rs.getInt("pb_version"),
                            rs.getString("currency"),
                            rs.getLong("input_micros_per_mtok"),
                            rs.getLong("output_micros_per_mtok"),
                            rs.getObject("cache_read_micros_per_mtok", Long.class),
                            rs.getObject("cache_write_micros_per_mtok", Long.class));
                    return new RouteSnapshot(
                            rs.getObject("id", UUID.class),
                            providerId,
                            rs.getString("name"),
                            rs.getString("base_url"),
                            authPlain,
                            rs.getString("upstream_model"),
                            TerminalMode.fromWireName(rs.getString("terminal_mode")),
                            rs.getBoolean("supports_stream_usage"),
                            rs.getInt("max_input_tokens"),
                            rs.getInt("max_output_tokens"),
                            rs.getString("cache_domain"),
                            pb);
                })
                .optional()
                .orElseThrow(() -> new LedgerException(new ApiError(
                        503, "route_unavailable", "Route not found or inactive: " + routeId,
                        "runledger_error", null, true, null)));
    }

    private PolicySnapshot loadPolicySnapshot(UUID policyId) {
        List<UUID> candidates = jdbc.sql("""
                SELECT route_id FROM routing_policy_candidates
                WHERE policy_id = :policyId
                ORDER BY priority ASC
                """)
                .param("policyId", policyId)
                .query(UUID.class)
                .list();

        return jdbc.sql("""
                SELECT id, tenant_id, name, alias, allow_fallback, max_attempts,
                       per_attempt_timeout_ms, first_semantic_timeout_ms, idle_chunk_timeout_ms,
                       allow_output_clamp, default_max_output_tokens, max_output_tokens_cap, min_output_tokens,
                       loop_guard_mode, loop_guard_window, loop_guard_threshold
                FROM routing_policies
                WHERE id = :policyId
                """)
                .param("policyId", policyId)
                .query((rs, rowNum) -> new PolicySnapshot(
                        rs.getObject("id", UUID.class),
                        rs.getObject("tenant_id", UUID.class),
                        rs.getString("name"),
                        rs.getString("alias"),
                        rs.getBoolean("allow_fallback"),
                        rs.getInt("max_attempts"),
                        rs.getInt("per_attempt_timeout_ms"),
                        rs.getInt("first_semantic_timeout_ms"),
                        rs.getInt("idle_chunk_timeout_ms"),
                        rs.getBoolean("allow_output_clamp"),
                        rs.getInt("default_max_output_tokens"),
                        rs.getInt("max_output_tokens_cap"),
                        rs.getInt("min_output_tokens"),
                        rs.getString("loop_guard_mode"),
                        rs.getInt("loop_guard_window"),
                        rs.getInt("loop_guard_threshold"),
                        List.copyOf(candidates)))
                .optional()
                .orElseThrow(() -> new LedgerException(ApiError.invalidRequest(
                        "policy_not_found", "model", "Routing policy not found: " + policyId)));
    }
}
