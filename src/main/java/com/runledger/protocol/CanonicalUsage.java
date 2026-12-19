package com.runledger.protocol;

import java.util.Map;
import java.util.Set;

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

    private static final Set<String> OPENAI_TOP_LEVEL_KEYS = Set.of(
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
            "prompt_tokens_details",
            "completion_tokens_details");

    private static final Set<String> OPENAI_PROMPT_DETAIL_KEYS = Set.of(
            "cached_tokens",
            "audio_tokens");

    private static final Set<String> OPENAI_COMPLETION_DETAIL_KEYS = Set.of(
            "reasoning_tokens",
            "audio_tokens",
            "accepted_prediction_tokens",
            "rejected_prediction_tokens");

    public CanonicalUsage {
        requireNonNegative(inputTokens, "inputTokens");
        requireNonNegative(outputTokens, "outputTokens");
        requireNonNegative(totalTokens, "totalTokens");
        requireNonNegative(cachedInputTokens, "cachedInputTokens");
        requireNonNegative(reasoningTokens, "reasoningTokens");
        if (inputTokens != null && cachedInputTokens != null && cachedInputTokens > inputTokens) {
            throw new ProtocolValidationException("invalid_usage",
                    "cachedInputTokens (" + cachedInputTokens + ") cannot exceed inputTokens (" + inputTokens + ")");
        }
        if (outputTokens != null && reasoningTokens != null && reasoningTokens > outputTokens) {
            throw new ProtocolValidationException("invalid_usage",
                    "reasoningTokens (" + reasoningTokens + ") cannot exceed outputTokens (" + outputTokens + ")");
        }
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
        for (String key : usage.keySet()) {
            if (!OPENAI_TOP_LEVEL_KEYS.contains(key)) {
                throw new ProtocolValidationException("unsupported_usage_profile",
                        "Undeclared usage field for openai_chat_v1 profile: " + key);
            }
        }
        Long prompt = CanonicalJson.longValue(usage.get("prompt_tokens"));
        Long completion = CanonicalJson.longValue(usage.get("completion_tokens"));
        Long total = CanonicalJson.longValue(usage.get("total_tokens"));

        Long cached = null;
        Map<String, Object> promptDetails = CanonicalJson.map(usage.get("prompt_tokens_details"));
        if (promptDetails != null) {
            for (String key : promptDetails.keySet()) {
                if (!OPENAI_PROMPT_DETAIL_KEYS.contains(key)) {
                    throw new ProtocolValidationException("unsupported_usage_profile",
                            "Undeclared prompt_tokens_details field for openai_chat_v1 profile: " + key);
                }
            }
            cached = CanonicalJson.longValue(promptDetails.get("cached_tokens"));
        }

        Long reasoning = null;
        Map<String, Object> completionDetails = CanonicalJson.map(usage.get("completion_tokens_details"));
        if (completionDetails != null) {
            for (String key : completionDetails.keySet()) {
                if (!OPENAI_COMPLETION_DETAIL_KEYS.contains(key)) {
                    throw new ProtocolValidationException("unsupported_usage_profile",
                            "Undeclared completion_tokens_details field for openai_chat_v1 profile: " + key);
                }
            }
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
