package com.runledger.pricing;

import com.runledger.pricing.PricingEngine.CostBreakdown;
import com.runledger.pricing.PricingEngine.PriceBookSnapshot;
import com.runledger.pricing.PricingEngine.ReserveBreakdown;
import com.runledger.protocol.CanonicalChatRequest;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.CanonicalUsage;
import com.runledger.protocol.ProtocolValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C8 & ADR-0010 exact integer micros pricing, real BPE upper bound verification,
 * cache_write/cache_read/reasoning fixtures, and output-clamp math tests.
 */
class PricingEngineTest {

    private static final PriceBookSnapshot ADR_0010_PRICE_BOOK = new PriceBookSnapshot(
            UUID.randomUUID(), "adr-0010-example", 1, "USD",
            3_750_000L,  // $3.75 / 1M uncached input
            15_000_000L, // $15.00 / 1M output
            300_000L,    // $0.30 / 1M cache read
            4_687_500L); // $4.6875 / 1M cache write (1.25x input)

    @Test
    void matchesAdr0010ReservationInflationExampleExactly() {
        PriceBookSnapshot sameWriteRate = new PriceBookSnapshot(
                UUID.randomUUID(), "adr-0010-same-write", 1, "USD",
                3_750_000L, 15_000_000L, 300_000L, 3_750_000L);

        // 80K input, 90% cache read (72K cached, 8K uncached), max_tokens=8192, actual output=300
        ReserveBreakdown reserve = PricingEngine.calculateReserve(80_000, 8_192, sameWriteRate);
        assertThat(reserve.inputReserveMicros()).isEqualTo(300_000L);
        assertThat(reserve.outputReserveMicros()).isEqualTo(122_880L);
        assertThat(reserve.totalReserveMicros()).isEqualTo(422_880L);

        CanonicalUsage usage = new CanonicalUsage(80_000L, 300L, 80_300L, 72_000L, null);
        CostBreakdown actual = PricingEngine.calculateActualCost(usage, sameWriteRate);
        assertThat(actual.uncachedInputTokens()).isEqualTo(8_000L);
        assertThat(actual.cachedInputTokens()).isEqualTo(72_000L);
        assertThat(actual.totalCostMicros()).isEqualTo(56_100L);
        assertThat(actual.cacheSavedMicros()).isEqualTo(248_400L);
    }

    @Test
    void openAiBpeEstimatorExceedsRawBpeCountOnDensePayloads() {
        List<String> adversarialInputs = List.of(
                "!@#$%^&*()-=_+[]{};':,.<>/?|\\~`".repeat(120),
                "0 1 2 3 4 5 6 7 8 9 ".repeat(200),
                "😀🔥🚀🧪中文测试混合ASCII!@#".repeat(100),
                "a\nb\nc\nd\ne\nf\ng\nh\n".repeat(150));

        for (String text : adversarialInputs) {
            Map<String, Object> raw = Map.of(
                    "model", "gpt-test",
                    "messages", List.of(Map.of("role", "user", "content", text)),
                    "tools", List.of(Map.of("type", "function", "function", Map.of(
                            "name", "run_sql",
                            "description", "executes read query",
                            "parameters", Map.of("type", "object", "properties", Map.of("q", Map.of("type", "string")))))));
            CanonicalChatRequest req = CanonicalChatRequest.fromRaw(raw);
            int estimate = PricingEngine.estimateInputTokensUpperBound(req);
            int realBpe = PricingEngine.countBpeTokensMax(CanonicalJson.write(req.messages()))
                    + PricingEngine.countBpeTokensMax(CanonicalJson.write(req.tools()));

            assertThat(estimate)
                    .as("estimate must strictly exceed real BPE count for adversarial payload")
                    .isGreaterThan(realBpe);
        }
    }

    @ParameterizedTest
    @CsvSource({
            // input, cached, cacheWrite, output, reasoning, expectedCostMicros
            "1000,   0,    0,    500,  0,   11250",  // 1000*3.75 + 500*15 = 3750 + 7500
            "1000,   800,  0,    500,  200, 8490",   // 200*3.75(750) + 800*0.30(240) + 500*15(7500) = 8490
            "1000,   0,    600,  200,  0,   7313",   // 400*3.75(1500) + 600*4.6875(ceil=2813) + 200*15(3000) = 7313
            "1000,   400,  400,  100,  50,  4245"    // 200*3.75(750) + 400*0.30(120) + 400*4.6875(1875) + 100*15(1500) = 4245
    })
    void c8TableDrivenActualCostFixturesCoverCachedCacheWriteAndReasoning(
            long input, long cached, long cacheWrite, long output, long reasoning, long expectedCost) {
        CanonicalUsage usage = new CanonicalUsage(
                input, output, input + output,
                cached == 0 ? null : cached,
                cacheWrite == 0 ? null : cacheWrite,
                reasoning == 0 ? null : reasoning);
        CostBreakdown breakdown = PricingEngine.calculateActualCost(usage, ADR_0010_PRICE_BOOK);
        assertThat(breakdown.totalCostMicros()).isEqualTo(expectedCost);
        assertThat(breakdown.uncachedInputTokens()).isEqualTo(input - cached - cacheWrite);
    }

    @Test
    void c8RejectsIncompleteUsageWithoutTotalTokensInActualCostCalculation() {
        CanonicalUsage missingTotal = new CanonicalUsage(100L, 50L, null, null, null);
        assertThatThrownBy(() -> PricingEngine.calculateActualCost(missingTotal, ADR_0010_PRICE_BOOK))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("incomplete_usage");
    }

    @Test
    void ceilingDivisionNeverTruncatesSmallNonZeroChargesToZero() {
        assertThat(PricingEngine.ceilMulDivMillion(1L, 1L)).isEqualTo(1L);
        assertThat(PricingEngine.ceilMulDivMillion(0L, 15_000_000L)).isEqualTo(0L);
        assertThat(PricingEngine.ceilMulDivMillion(1_000_000L, 15_000_000L)).isEqualTo(15_000_000L);
        assertThat(PricingEngine.ceilMulDivMillion(1L, 3_750_000L)).isEqualTo(4L);
    }

    @Test
    void clampsOutputTokensToExactAffordableMaximum() {
        PriceBookSnapshot sameWriteRate = new PriceBookSnapshot(
                UUID.randomUUID(), "clamp", 1, "USD",
                3_750_000L, 15_000_000L, 300_000L, 3_750_000L);
        int clamped = PricingEngine.maxAffordableOutputTokens(
                10_000, 2_048, 256, 52_500L, sameWriteRate);
        assertThat(clamped).isEqualTo(1_000);
        assertThat(PricingEngine.calculateReserve(10_000, clamped, sameWriteRate).totalReserveMicros())
                .isLessThanOrEqualTo(52_500L);

        int unaffordable = PricingEngine.maxAffordableOutputTokens(
                10_000, 2_048, 256, 40_000L, sameWriteRate);
        assertThat(unaffordable).isEqualTo(-1);
    }
}
