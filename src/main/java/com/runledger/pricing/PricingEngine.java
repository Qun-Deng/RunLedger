package com.runledger.pricing;

import com.knuddels.jtokkit.Encodings;
import com.knuddels.jtokkit.api.Encoding;
import com.knuddels.jtokkit.api.EncodingRegistry;
import com.knuddels.jtokkit.api.EncodingType;
import com.runledger.protocol.CanonicalChatRequest;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.CanonicalUsage;
import com.runledger.protocol.ProtocolValidationException;

import java.math.BigInteger;
import java.util.UUID;

/**
 * Exact integer-micros pricing & conservative reservation calculator (ADR-0010, C8).
 *
 * <p>Input token counting for the v1 {@code openai_chat_v1} profile uses OpenAI's real BPE
 * encodings ({@code o200k_base} and {@code cl100k_base} via JTokkit), taking the conservative
 * maximum across both encodings plus ChatML/tool framing overhead and a 5% + 64 safety margin.
 * Note: this bound is contracted specifically for {@code openai_chat_v1} routes using OpenAI BPE
 * tokenizers; non-OpenAI tokenizers require their own declared profile/estimator in P1.
 * All reservation/settlement arithmetic is pure O(1) integer micros with exact ceiling division.</p>
 */
public final class PricingEngine {

    private static final BigInteger ONE_MILLION = BigInteger.valueOf(1_000_000L);
    private static final long FIXED_MARGIN_MICROS = 0L;

    private static final EncodingRegistry ENCODING_REGISTRY = Encodings.newDefaultEncodingRegistry();
    private static final Encoding O200K = ENCODING_REGISTRY.getEncoding(EncodingType.O200K_BASE);
    private static final Encoding CL100K = ENCODING_REGISTRY.getEncoding(EncodingType.CL100K_BASE);

    private PricingEngine() {
    }

    public record PriceBookSnapshot(
            UUID id,
            String name,
            int version,
            String currency,
            long inputMicrosPerMtok,
            long outputMicrosPerMtok,
            Long cacheReadMicrosPerMtok,
            Long cacheWriteMicrosPerMtok) {

        /** Conservative input rate: never assumes cache hit; covers cache-write if higher. */
        public long conservativeInputRate() {
            if (cacheWriteMicrosPerMtok != null && cacheWriteMicrosPerMtok > inputMicrosPerMtok) {
                return cacheWriteMicrosPerMtok;
            }
            return inputMicrosPerMtok;
        }

        public long effectiveCacheReadRate() {
            return cacheReadMicrosPerMtok != null ? cacheReadMicrosPerMtok : inputMicrosPerMtok;
        }

        public long effectiveCacheWriteRate() {
            return cacheWriteMicrosPerMtok != null ? cacheWriteMicrosPerMtok : inputMicrosPerMtok;
        }
    }

    public record ReserveBreakdown(
            int inTokensBound,
            int effectiveMaxOutputTokens,
            long inputReserveMicros,
            long outputReserveMicros,
            long fixedMarginMicros,
            long totalReserveMicros) {
    }

    public record CostBreakdown(
            long uncachedInputTokens,
            long cachedInputTokens,
            long cacheWriteTokens,
            long outputTokens,
            long totalCostMicros,
            long cacheSavedMicros) {
    }

    /**
     * Real BPE-based conservative upper bound on input tokens computed BEFORE entering any DB
     * transaction. Uses {@code max(o200k_base, cl100k_base)} over the serialized messages and
     * tool schemas plus explicit per-message/tool framing overhead and a 5% + 64 safety margin.
     */
    public static int estimateInputTokensUpperBound(CanonicalChatRequest request) {
        String messagesJson = CanonicalJson.write(request.messages());
        String toolsJson = request.tools().isEmpty() ? "" : CanonicalJson.write(request.tools());

        int msgTokens = Math.max(
                O200K.countTokensOrdinary(messagesJson),
                CL100K.countTokensOrdinary(messagesJson));
        int toolTokens = toolsJson.isEmpty() ? 0 : Math.max(
                O200K.countTokensOrdinary(toolsJson),
                CL100K.countTokensOrdinary(toolsJson));

        int base = msgTokens + toolTokens;
        int framingOverhead = request.messages().size() * 8 + request.tools().size() * 16;
        int percentageMargin = (base + 19) / 20; // +5% ceiling safety margin
        long total = (long) base + framingOverhead + percentageMargin + 64L;
        if (total > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        return (int) Math.max(1L, total);
    }

    /** Exact JTokkit BPE count helper (max of o200k_base and cl100k_base) for testing/verification. */
    public static int countBpeTokensMax(String text) {
        if (text == null || text.isEmpty()) {
            return 0;
        }
        return Math.max(O200K.countTokensOrdinary(text), CL100K.countTokensOrdinary(text));
    }

    public static ReserveBreakdown calculateReserve(
            int inTokensBound,
            int maxOutputTokens,
            PriceBookSnapshot priceBook) {
        if (inTokensBound < 0 || maxOutputTokens < 0) {
            throw new IllegalArgumentException("token counts must be non-negative");
        }
        long inputMicros = ceilMulDivMillion(inTokensBound, priceBook.conservativeInputRate());
        long outputMicros = ceilMulDivMillion(maxOutputTokens, priceBook.outputMicrosPerMtok());
        long total = Math.addExact(Math.addExact(inputMicros, outputMicros), FIXED_MARGIN_MICROS);
        return new ReserveBreakdown(inTokensBound, maxOutputTokens, inputMicros, outputMicros,
                FIXED_MARGIN_MICROS, total);
    }

    /**
     * Computes the maximum affordable output tokens in {@code [minOutputTokens, requestedMaxOutput]}
     * given the minimum remaining headroom across all bound tracked accounts (ADR-0010 opt-in clamp).
     * Returns {@code -1} if even {@code minOutputTokens} cannot be afforded.
     */
    public static int maxAffordableOutputTokens(
            int inTokensBound,
            int requestedMaxOutput,
            int minOutputTokens,
            long minAccountHeadroomMicros,
            PriceBookSnapshot priceBook) {
        ReserveBreakdown minReserve = calculateReserve(inTokensBound, minOutputTokens, priceBook);
        if (minReserve.totalReserveMicros() > minAccountHeadroomMicros) {
            return -1;
        }
        ReserveBreakdown fullReserve = calculateReserve(inTokensBound, requestedMaxOutput, priceBook);
        if (fullReserve.totalReserveMicros() <= minAccountHeadroomMicros) {
            return requestedMaxOutput;
        }
        long remainingForOutput = minAccountHeadroomMicros - minReserve.inputReserveMicros() - FIXED_MARGIN_MICROS;
        long outRate = priceBook.outputMicrosPerMtok();
        if (outRate == 0L) {
            return requestedMaxOutput;
        }
        BigInteger maxAffordable = BigInteger.valueOf(remainingForOutput)
                .multiply(ONE_MILLION)
                .divide(BigInteger.valueOf(outRate));
        int candidate = maxAffordable.compareTo(BigInteger.valueOf(requestedMaxOutput)) > 0
                ? requestedMaxOutput
                : maxAffordable.intValue();
        if (candidate < minOutputTokens) {
            return -1;
        }
        while (candidate >= minOutputTokens
                && calculateReserve(inTokensBound, candidate, priceBook).totalReserveMicros() > minAccountHeadroomMicros) {
            candidate--;
        }
        return candidate >= minOutputTokens ? candidate : -1;
    }

    /**
     * Computes exact settled cost from a complete OpenAI Chat {@link CanonicalUsage}.
     * In {@code openai_chat_v1}, {@code cachedInputTokens} and {@code cacheWriteTokens} are
     * disjoint subsets of {@code inputTokens}, and {@code reasoningTokens} is a subset of
     * {@code outputTokens}.
     */
    public static CostBreakdown calculateActualCost(CanonicalUsage usage, PriceBookSnapshot priceBook) {
        if (usage == null || !usage.isComplete()) {
            throw new ProtocolValidationException("incomplete_usage",
                    "Cannot calculate actual cost without complete usage (prompt/completion/total tokens)");
        }
        long inputTotal = usage.inputTokens();
        long cached = usage.cachedInputTokens() == null ? 0L : usage.cachedInputTokens();
        long cacheWrite = usage.cacheWriteTokens() == null ? 0L : usage.cacheWriteTokens();
        long uncached = inputTotal - cached - cacheWrite;
        if (uncached < 0) {
            throw new ProtocolValidationException("invalid_usage",
                    "cached_tokens + cache_write_tokens exceeds prompt_tokens");
        }
        long outputTotal = usage.outputTokens();

        long uncachedMicros = ceilMulDivMillion(uncached, priceBook.inputMicrosPerMtok());
        long cachedMicros = ceilMulDivMillion(cached, priceBook.effectiveCacheReadRate());
        long cacheWriteMicros = ceilMulDivMillion(cacheWrite, priceBook.effectiveCacheWriteRate());
        long outputMicros = ceilMulDivMillion(outputTotal, priceBook.outputMicrosPerMtok());
        long totalCost = Math.addExact(
                Math.addExact(Math.addExact(uncachedMicros, cachedMicros), cacheWriteMicros),
                outputMicros);

        long allUncachedInputMicros = ceilMulDivMillion(inputTotal, priceBook.inputMicrosPerMtok());
        long actualInputMicros = Math.addExact(Math.addExact(uncachedMicros, cachedMicros), cacheWriteMicros);
        long cacheSaved = Math.max(0L, allUncachedInputMicros - actualInputMicros);

        return new CostBreakdown(uncached, cached, cacheWrite, outputTotal, totalCost, cacheSaved);
    }

    /** Exact ceiling division: {@code ceil(tokens * ratePerMtok / 1_000_000)}. */
    public static long ceilMulDivMillion(long tokens, long ratePerMtok) {
        if (tokens == 0L || ratePerMtok == 0L) {
            return 0L;
        }
        BigInteger product = BigInteger.valueOf(tokens).multiply(BigInteger.valueOf(ratePerMtok));
        BigInteger[] divRem = product.divideAndRemainder(ONE_MILLION);
        BigInteger result = divRem[1].signum() == 0 ? divRem[0] : divRem[0].add(BigInteger.ONE);
        return result.longValueExact();
    }
}
