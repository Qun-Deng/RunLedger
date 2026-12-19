package com.runledger.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

/**
 * Runtime configuration for RunLedger Core v1 (keys, capture bounds, pool isolation, leases).
 * Dev defaults are provided for local tests; production deployments must inject strong secrets.
 */
@ConfigurationProperties(prefix = "runledger")
public class RunLedgerProperties {

    private final Security security = new Security();
    private final Capture capture = new Capture();
    private final Lease lease = new Lease();
    private final Pools pools = new Pools();
    private final Streaming streaming = new Streaming();
    private final Sweeper sweeper = new Sweeper();
    private final CircuitBreaker circuitBreaker = new CircuitBreaker();
    private final Admin admin = new Admin();

    public Security getSecurity() {
        return security;
    }

    public Capture getCapture() {
        return capture;
    }

    public Lease getLease() {
        return lease;
    }

    public Pools getPools() {
        return pools;
    }

    public Streaming getStreaming() {
        return streaming;
    }

    public Sweeper getSweeper() {
        return sweeper;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public Admin getAdmin() {
        return admin;
    }

    public static class Security {
        public static final String DEV_ENCRYPTION_KEY = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
        public static final String DEV_HMAC_KEY = "runledger-dev-hmac-key-do-not-use-in-prod";
        public static final String DEV_PEPPER = "runledger-dev-api-key-pepper-do-not-use-in-prod";

        /** Fail-closed guard: when true (set in prod), refuses to boot with dev default secrets. */
        private boolean requireProductionSecrets = false;
        /** Base64-encoded 32-byte AES-256-GCM key for step_responses and provider secrets. */
        private String encryptionKeyBase64 = DEV_ENCRYPTION_KEY;
        /** Server-side HMAC key for request_hmac and tool_call fingerprints. */
        private String hmacKey = DEV_HMAC_KEY;
        /** Server-side pepper mixed into API key SHA-256 hashes. */
        private String apiKeyPepper = DEV_PEPPER;
        /** Explicit allowlist of private/loopback hosts permitted for self-hosted upstreams (default empty = deny all private IPs). */
        private List<String> allowedPrivateHosts = new ArrayList<>();
        /** When true, rejects plain http:// provider URLs unless host is explicitly allowlisted. */
        private boolean requireHttpsProviders = false;

        public boolean isRequireProductionSecrets() {
            return requireProductionSecrets;
        }

        public void setRequireProductionSecrets(boolean requireProductionSecrets) {
            this.requireProductionSecrets = requireProductionSecrets;
        }

        public String getEncryptionKeyBase64() {
            return encryptionKeyBase64;
        }

        public void setEncryptionKeyBase64(String encryptionKeyBase64) {
            this.encryptionKeyBase64 = encryptionKeyBase64;
        }

        public String getHmacKey() {
            return hmacKey;
        }

        public void setHmacKey(String hmacKey) {
            this.hmacKey = hmacKey;
        }

        public String getApiKeyPepper() {
            return apiKeyPepper;
        }

        public void setApiKeyPepper(String apiKeyPepper) {
            this.apiKeyPepper = apiKeyPepper;
        }

        public List<String> getAllowedPrivateHosts() {
            return allowedPrivateHosts;
        }

        public void setAllowedPrivateHosts(List<String> allowedPrivateHosts) {
            this.allowedPrivateHosts = allowedPrivateHosts == null ? new ArrayList<>() : new ArrayList<>(allowedPrivateHosts);
        }

        public boolean isRequireHttpsProviders() {
            return requireHttpsProviders;
        }

        public void setRequireHttpsProviders(boolean requireHttpsProviders) {
            this.requireHttpsProviders = requireHttpsProviders;
        }
    }

    public static class Capture {
        /** Default per-step capture cap (1 MiB). Hard cap enforced at 4 MiB per ADR-0004. */
        private int maxBytes = 1024 * 1024;
        /** Hard upper bound enforced regardless of config (4 MiB). */
        public static final int HARD_MAX_BYTES = 4 * 1024 * 1024;
        /** Per-replica capture in-memory buffer budget (default 256 MiB). */
        private int memoryBudgetBytes = 256 * 1024 * 1024;
        /** Default capture TTL in seconds (15 minutes). */
        private long ttlSeconds = 900;
        /** Best-effort DB write timeout in milliseconds for capture pool. */
        private int writeTimeoutMs = 500;

        public int getMaxBytes() {
            return Math.min(maxBytes, HARD_MAX_BYTES);
        }

        public void setMaxBytes(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        public int getMemoryBudgetBytes() {
            return memoryBudgetBytes;
        }

        public void setMemoryBudgetBytes(int memoryBudgetBytes) {
            this.memoryBudgetBytes = memoryBudgetBytes;
        }

        public long getTtlSeconds() {
            return ttlSeconds;
        }

        public void setTtlSeconds(long ttlSeconds) {
            this.ttlSeconds = ttlSeconds;
        }

        public int getWriteTimeoutMs() {
            return writeTimeoutMs;
        }

        public void setWriteTimeoutMs(int writeTimeoutMs) {
            this.writeTimeoutMs = writeTimeoutMs;
        }
    }

    public static class Lease {
        private String ownerId = "runledger-" + java.util.UUID.randomUUID().toString().substring(0, 12);
        private long ttlSeconds = 15;
        private long resolveGraceSeconds = 30;

        public String getOwnerId() {
            return ownerId;
        }

        public void setOwnerId(String ownerId) {
            this.ownerId = ownerId;
        }

        public long getTtlSeconds() {
            return ttlSeconds;
        }

        public void setTtlSeconds(long ttlSeconds) {
            this.ttlSeconds = ttlSeconds;
        }

        public long getResolveGraceSeconds() {
            return resolveGraceSeconds;
        }

        public void setResolveGraceSeconds(long resolveGraceSeconds) {
            this.resolveGraceSeconds = resolveGraceSeconds;
        }
    }

    public static class Pools {
        private int captureMaxPoolSize = 4;
        private long captureConnectionTimeoutMs = 500;

        public int getCaptureMaxPoolSize() {
            return captureMaxPoolSize;
        }

        public void setCaptureMaxPoolSize(int captureMaxPoolSize) {
            this.captureMaxPoolSize = captureMaxPoolSize;
        }

        public long getCaptureConnectionTimeoutMs() {
            return captureConnectionTimeoutMs;
        }

        public void setCaptureConnectionTimeoutMs(long captureConnectionTimeoutMs) {
            this.captureConnectionTimeoutMs = captureConnectionTimeoutMs;
        }
    }

    public static class Streaming {
        /** Max concurrent detached (client-disconnected) continue streams per replica (ADR-0004). */
        private int detachedStreamLimit = 32;

        public int getDetachedStreamLimit() {
            return detachedStreamLimit;
        }

        public void setDetachedStreamLimit(int detachedStreamLimit) {
            this.detachedStreamLimit = detachedStreamLimit;
        }
    }

    public static class Sweeper {
        private boolean enabled = true;
        private long intervalMs = 5000;
        private long leaseGraceSeconds = 2;
        private int batchSize = 50;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public long getIntervalMs() {
            return intervalMs;
        }

        public void setIntervalMs(long intervalMs) {
            this.intervalMs = intervalMs;
        }

        public long getLeaseGraceSeconds() {
            return leaseGraceSeconds;
        }

        public void setLeaseGraceSeconds(long leaseGraceSeconds) {
            this.leaseGraceSeconds = leaseGraceSeconds;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }
    }

    public static class CircuitBreaker {
        private int failureThreshold = 3;
        private long cooldownSeconds = 30;

        public int getFailureThreshold() {
            return failureThreshold;
        }

        public void setFailureThreshold(int failureThreshold) {
            this.failureThreshold = failureThreshold;
        }

        public long getCooldownSeconds() {
            return cooldownSeconds;
        }

        public void setCooldownSeconds(long cooldownSeconds) {
            this.cooldownSeconds = cooldownSeconds;
        }
    }

    public static class Admin {
        /**
         * Platform Operator bearer token required for global control-plane operations
         * (tenants, providers, price books, routes). Empty by default (fail-closed).
         */
        private String operatorToken = "";

        public String getOperatorToken() {
            return operatorToken;
        }

        public void setOperatorToken(String operatorToken) {
            this.operatorToken = operatorToken == null ? "" : operatorToken;
        }
    }
}
