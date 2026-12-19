package com.runledger.protocol;

import java.util.List;
import java.util.Map;

/**
 * Canonical OpenAI Chat Completions request for the M1 profile.
 * The raw JSON object is always preserved so the OpenAI chat profile can forward unknown fields
 * unchanged. M2 will add admission/budget concerns; M1 validates only what the protocol layer needs.
 */
public record CanonicalChatRequest(
        Map<String, Object> raw,
        String model,
        boolean stream,
        Integer maxOutputTokens,
        List<Map<String, Object>> messages,
        List<Map<String, Object>> tools) {

    @SuppressWarnings("unchecked")
    public static CanonicalChatRequest fromRaw(Map<String, Object> raw) {
        if (raw == null) {
            throw new ProtocolValidationException("invalid_request", "Request body is required");
        }
        String model = CanonicalJson.string(raw.get("model"));
        if (model == null || model.isBlank()) {
            throw new ProtocolValidationException("invalid_request", "model is required");
        }
        boolean stream = CanonicalJson.bool(raw.get("stream"));

        Integer max = CanonicalJson.intValue(raw.get("max_completion_tokens"));
        if (max == null) {
            max = CanonicalJson.intValue(raw.get("max_tokens"));
        }
        if (max != null && max <= 0) {
            throw new ProtocolValidationException("invalid_request", "max_tokens/max_completion_tokens must be > 0");
        }

        List<Map<String, Object>> messages = maps(raw.get("messages"), "messages");
        List<Map<String, Object>> tools = maps(raw.get("tools"), "tools");

        return new CanonicalChatRequest(raw, model, stream, max,
                messages == null ? List.of() : messages,
                tools == null ? List.of() : tools);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> maps(Object value, String field) {
        if (value == null) {
            return null;
        }
        List<Object> list = CanonicalJson.list(value);
        if (list == null) {
            throw new ProtocolValidationException("invalid_request", field + " must be an array");
        }
        return (List<Map<String, Object>>) (List<?>) list;
    }
}
