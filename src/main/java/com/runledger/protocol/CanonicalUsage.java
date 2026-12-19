package com.runledger.protocol;

import java.util.Map;

/**
 * Provider-agnostic usage. Nullable fields mean "not supplied by the provider"; the ledger
 * layer (M2) treats incomplete usage conservatively and must never assume a missing value is zero.
 */
public record CanonicalUsage(
        Long inputTokens,
        Long outputTokens,
        Long totalTokens,
        Long cachedInputTokens,
        Long reasoningTokens) {

    public CanonicalUsage {
        requireNonNegative(inputTokens, "inputTokens");
        requireNonNegative(outputTokens, "outputTokens");
        requireNonNegative(totalTokens, "totalTokens");
        requireNonNegative(cachedInputTokens, "cachedInputTokens");
        requireNonNegative(reasoningTokens, "reasoningTokens");
    }

    public boolean hasCoreTotals() {
        return inputTokens != null && outputTokens != null;
    }

    public boolean isComplete() {
        return hasCoreTotals() && totalTokens != null;
    }

    public static CanonicalUsage fromOpenAiUsage(Map<String, Object> usage) {
        if (usage == null) {
            return null;
        }
        Long prompt = CanonicalJson.longValue(usage.get("prompt_tokens"));
        Long completion = CanonicalJson.longValue(usage.get("completion_tokens"));
        Long total = CanonicalJson.longValue(usage.get("total_tokens"));

        Long cached = null;
        Map<String, Object> promptDetails = CanonicalJson.map(usage.get("prompt_tokens_details"));
        if (promptDetails != null) {
            cached = CanonicalJson.longValue(promptDetails.get("cached_tokens"));
        }

        Long reasoning = null;
        Map<String, Object> completionDetails = CanonicalJson.map(usage.get("completion_tokens_details"));
        if (completionDetails != null) {
            reasoning = CanonicalJson.longValue(completionDetails.get("reasoning_tokens"));
        }

        return new CanonicalUsage(prompt, completion, total, cached, reasoning);
    }

    private static void requireNonNegative(Long value, String name) {
        if (value != null && value < 0) {
            throw new ProtocolValidationException("invalid_usage", name + " must be non-negative");
        }
    }
}
