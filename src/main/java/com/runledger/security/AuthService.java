package com.runledger.security;

import com.runledger.api.ApiError;
import com.runledger.ledger.LedgerException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.sql.Array;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.Set;
import java.util.UUID;

/**
 * Bearer API key authenticator enforcing ADR-0009 trust boundaries (orchestrator vs run-scoped key).
 * Token format: {@code Bearer lg_<prefix>_<secret>}.
 */
@Service
public class AuthService {

    private final JdbcClient jdbc;
    private final CryptoService crypto;

    public AuthService(@Qualifier("jdbcClient") JdbcClient jdbc, CryptoService crypto) {
        this.jdbc = jdbc;
        this.crypto = crypto;
    }

    public record AuthenticatedKey(
            UUID id,
            UUID tenantId,
            UUID projectId,
            Set<String> scopes,
            UUID runId,
            Long maxRunLimitMicros,
            Integer maxRunSteps,
            Integer maxRunDeadlineSeconds,
            Integer maxActiveRuns) {

        public boolean hasScope(String scope) {
            return scopes.contains(scope);
        }
    }

    public AuthenticatedKey authenticate(String authorizationHeader) {
        if (authorizationHeader == null || !authorizationHeader.startsWith("Bearer ")) {
            throw unauthorized("Missing or malformed Authorization header");
        }
        String token = authorizationHeader.substring("Bearer ".length()).trim();
        if (!token.startsWith("lg_")) {
            throw unauthorized("Invalid API key format");
        }
        String rest = token.substring(3);
        int sep = rest.indexOf('_');
        if (sep <= 0 || sep >= rest.length() - 1) {
            throw unauthorized("Invalid API key format");
        }
        String prefix = rest.substring(0, sep);
        String secret = rest.substring(sep + 1);

        KeyRecord record = jdbc.sql("""
                SELECT k.id, k.tenant_id, k.project_id, k.key_hash, k.scopes, k.run_id,
                       k.max_run_limit_micros, k.max_run_steps, k.max_run_deadline_seconds, k.max_active_runs,
                       k.expires_at, k.revoked_at,
                       (k.project_id IS NULL OR p.tenant_id = k.tenant_id) AS project_belongs_to_tenant
                FROM api_keys k
                LEFT JOIN projects p ON p.id = k.project_id
                WHERE k.prefix = :prefix
                """)
                .param("prefix", prefix)
                .query((rs, rowNum) -> {
                    Array scopesArr = rs.getArray("scopes");
                    String[] scopeStrings = scopesArr == null ? new String[0] : (String[]) scopesArr.getArray();
                    Timestamp exp = rs.getTimestamp("expires_at");
                    Timestamp rev = rs.getTimestamp("revoked_at");
                    return new KeyRecord(
                            rs.getObject("id", UUID.class),
                            rs.getObject("tenant_id", UUID.class),
                            rs.getObject("project_id", UUID.class),
                            rs.getBytes("key_hash"),
                            Set.copyOf(Arrays.asList(scopeStrings)),
                            rs.getObject("run_id", UUID.class),
                            rs.getObject("max_run_limit_micros", Long.class),
                            rs.getObject("max_run_steps", Integer.class),
                            rs.getObject("max_run_deadline_seconds", Integer.class),
                            rs.getObject("max_active_runs", Integer.class),
                            exp == null ? null : exp.toInstant(),
                            rev == null ? null : rev.toInstant(),
                            rs.getBoolean("project_belongs_to_tenant"));
                })
                .optional()
                .orElseThrow(() -> unauthorized("Unknown API key"));

        byte[] computed = crypto.hashApiKeySecret(secret);
        if (!crypto.constantTimeEquals(computed, record.keyHash())) {
            throw unauthorized("Invalid API key");
        }
        if (record.revokedAt() != null) {
            throw unauthorized("API key has been revoked");
        }
        if (record.expiresAt() != null && !record.expiresAt().isAfter(Instant.now())) {
            throw unauthorized("API key has expired");
        }
        if (!record.projectBelongsToTenant()) {
            throw new LedgerException(new ApiError(
                    403, "invalid_key_binding", "API key project does not belong to its tenant",
                    "auth_error", null, false, null));
        }
        return new AuthenticatedKey(
                record.id(),
                record.tenantId(),
                record.projectId(),
                record.scopes(),
                record.runId(),
                record.maxRunLimitMicros(),
                record.maxRunSteps(),
                record.maxRunDeadlineSeconds(),
                record.maxActiveRuns());
    }

    private static LedgerException unauthorized(String message) {
        return new LedgerException(new ApiError(
                401, "unauthorized", message, "auth_error", null, false, null));
    }

    private record KeyRecord(
            UUID id,
            UUID tenantId,
            UUID projectId,
            byte[] keyHash,
            Set<String> scopes,
            UUID runId,
            Long maxRunLimitMicros,
            Integer maxRunSteps,
            Integer maxRunDeadlineSeconds,
            Integer maxActiveRuns,
            Instant expiresAt,
            Instant revokedAt,
            boolean projectBelongsToTenant) {
    }
}
