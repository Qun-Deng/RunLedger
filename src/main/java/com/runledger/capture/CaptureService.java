package com.runledger.capture;

import com.runledger.config.RunLedgerProperties;
import com.runledger.security.CryptoService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Isolated, bounded, encrypted idempotent capture storage (ADR-0004 & ADR-0011).
 *
 * <p>Uses {@code captureJdbcClient} and {@code captureTransactionTemplate} exclusively so
 * BYTEA/TOAST writes NEVER share connections or transactions with {@code budget_accounts}.
 * Every write is best-effort: exceeding per-step cap, per-replica memory budget, or DB timeout
 * skips capture without failing a succeeded model generation.</p>
 */
@Service
public class CaptureService {

    private static final Logger log = LoggerFactory.getLogger(CaptureService.class);
    private static final int PERMIT_UNIT_BYTES = 1024; // 1 KiB per permit

    private final JdbcClient captureJdbc;
    private final TransactionTemplate captureTx;
    private final CryptoService crypto;
    private final RunLedgerProperties props;
    private final Semaphore memoryBudgetPermits;
    private final int totalMemoryBudgetUnits;
    private final AtomicLong skippedCount = new AtomicLong();

    public CaptureService(
            @Qualifier("captureJdbcClient") JdbcClient captureJdbc,
            @Qualifier("captureTransactionTemplate") TransactionTemplate captureTx,
            CryptoService crypto,
            RunLedgerProperties props) {
        this.captureJdbc = captureJdbc;
        this.captureTx = captureTx;
        this.crypto = crypto;
        this.props = props;
        this.totalMemoryBudgetUnits = Math.max(1, props.getCapture().getMemoryBudgetBytes() / PERMIT_UNIT_BYTES);
        this.memoryBudgetPermits = new Semaphore(totalMemoryBudgetUnits);
    }

    public record CapturedResponse(String contentType, byte[] plaintext) {
    }

    public long skippedCount() {
        return skippedCount.get();
    }

    public long inMemoryReservedBytes() {
        long inUseUnits = Math.max(0L, totalMemoryBudgetUnits - memoryBudgetPermits.availablePermits());
        return inUseUnits * PERMIT_UNIT_BYTES;
    }

    public CaptureBuffer newBuffer(boolean enabled) {
        if (!enabled) {
            return CaptureBuffer.disabled();
        }
        return new CaptureBuffer(props.getCapture().getMaxBytes(), memoryBudgetPermits, skippedCount);
    }

    /**
     * Best-effort encrypted write on the isolated capture connection pool.
     * Never throws; returns {@code true} if stored, {@code false} if skipped or failed.
     */
    public boolean saveBestEffort(UUID runId, UUID stepId, String contentType, byte[] plaintext) {
        if (plaintext == null || plaintext.length == 0) {
            return false;
        }
        int maxBytes = props.getCapture().getMaxBytes();
        if (plaintext.length > maxBytes) {
            skippedCount.incrementAndGet();
            return false;
        }
        try {
            byte[] aad = aad(runId, stepId);
            byte[] ciphertext = crypto.encrypt(plaintext, aad);
            Instant expiresAt = Instant.now().plusSeconds(props.getCapture().getTtlSeconds());
            captureTx.executeWithoutResult(status -> captureJdbc.sql("""
                    INSERT INTO step_responses (step_id, content_type, ciphertext, plaintext_len, expires_at)
                    VALUES (:stepId, :contentType, :ciphertext, :plaintextLen, :expiresAt)
                    ON CONFLICT (step_id) DO NOTHING
                    """)
                    .param("stepId", stepId)
                    .param("contentType", contentType)
                    .param("ciphertext", ciphertext)
                    .param("plaintextLen", plaintext.length)
                    .param("expiresAt", Timestamp.from(expiresAt))
                    .update());
            return true;
        } catch (RuntimeException e) {
            skippedCount.incrementAndGet();
            log.warn("Best-effort capture write skipped for step {}: {}", stepId, e.getMessage());
            return false;
        }
    }

    public Optional<CapturedResponse> loadForReplay(UUID runId, UUID stepId) {
        try {
            return captureJdbc.sql("""
                    SELECT content_type, ciphertext
                    FROM step_responses
                    WHERE step_id = :stepId AND expires_at > now()
                    """)
                    .param("stepId", stepId)
                    .query((rs, rowNum) -> {
                        String contentType = rs.getString("content_type");
                        byte[] ciphertext = rs.getBytes("ciphertext");
                        byte[] plaintext = crypto.decrypt(ciphertext, aad(runId, stepId));
                        return new CapturedResponse(contentType, plaintext);
                    })
                    .optional();
        } catch (RuntimeException e) {
            log.warn("Capture load/decrypt failed for step {}: {}", stepId, e.getMessage());
            return Optional.empty();
        }
    }

    public static byte[] aad(UUID runId, UUID stepId) {
        return ("step_response:" + runId + ":" + stepId).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Per-request bounded buffer backed by the replica-wide capture memory semaphore.
     * Must be closed in a {@code finally} block to release held permits.
     */
    public static final class CaptureBuffer implements AutoCloseable {
        private final int maxBytes;
        private final Semaphore budgetPermits;
        private final AtomicLong skippedCounter;
        private final ByteArrayOutputStream out;
        private boolean active;
        private int heldUnits;

        private CaptureBuffer(int maxBytes, Semaphore budgetPermits, AtomicLong skippedCounter) {
            this.maxBytes = maxBytes;
            this.budgetPermits = budgetPermits;
            this.skippedCounter = skippedCounter;
            this.out = new ByteArrayOutputStream(4096);
            this.active = true;
        }

        private CaptureBuffer() {
            this.maxBytes = 0;
            this.budgetPermits = null;
            this.skippedCounter = null;
            this.out = null;
            this.active = false;
        }

        public static CaptureBuffer disabled() {
            return new CaptureBuffer();
        }

        public void append(byte[] chunk) {
            if (!active || chunk == null || chunk.length == 0) {
                return;
            }
            int nextSize = out.size() + chunk.length;
            if (nextSize > maxBytes) {
                abandon();
                return;
            }
            int neededUnits = (nextSize + PERMIT_UNIT_BYTES - 1) / PERMIT_UNIT_BYTES;
            int deltaUnits = neededUnits - heldUnits;
            if (deltaUnits > 0) {
                if (!budgetPermits.tryAcquire(deltaUnits)) {
                    abandon();
                    return;
                }
                heldUnits += deltaUnits;
            }
            out.write(chunk, 0, chunk.length);
        }

        public boolean isCaptureAvailable() {
            return active && out != null && out.size() > 0;
        }

        public byte[] toByteArray() {
            return isCaptureAvailable() ? out.toByteArray() : null;
        }

        private void abandon() {
            active = false;
            if (out != null) {
                out.reset();
            }
            releasePermits();
            if (skippedCounter != null) {
                skippedCounter.incrementAndGet();
            }
        }

        private void releasePermits() {
            if (budgetPermits != null && heldUnits > 0) {
                budgetPermits.release(heldUnits);
                heldUnits = 0;
            }
        }

        @Override
        public void close() {
            active = false;
            releasePermits();
        }
    }
}
