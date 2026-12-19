package com.runledger.protocol;

import java.util.ArrayList;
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
        boolean clientRequestedIncludeUsage,
        Integer maxOutputTokens,
        List<Map<String, Object>> messages,
        List<Map<String, Object>> tools) {

    public static CanonicalChatRequest fromRaw(Map<String, Object> raw) {
        if (raw == null) {
            throw new ProtocolValidationException("invalid_request", "Request body is required");
        }
        String model = CanonicalJson.string(raw.get("model"));
        if (model == null || model.isBlank()) {
            throw new ProtocolValidationException("invalid_request", "model is required");
        }
        Boolean streamBoxed = CanonicalJson.strictBool(raw.get("stream"), "stream");
        boolean stream = Boolean.TRUE.equals(streamBoxed);

        boolean clientRequestedIncludeUsage = false;
        Object rawStreamOptions = raw.get("stream_options");
        if (rawStreamOptions != null) {
            Map<String, Object> streamOptions = CanonicalJson.map(rawStreamOptions);
            if (streamOptions == null) {
                throw new ProtocolValidationException("invalid_request", "stream_options must be an object");
            }
            Boolean includeUsage = CanonicalJson.strictBool(
                    streamOptions.get("include_usage"), "stream_options.include_usage");
            clientRequestedIncludeUsage = Boolean.TRUE.equals(includeUsage);
        }

        Integer maxCompletion = CanonicalJson.strictInt(raw.get("max_completion_tokens"), "max_completion_tokens");
        Integer maxTokens = CanonicalJson.strictInt(raw.get("max_tokens"), "max_tokens");
        Integer max = maxCompletion != null ? maxCompletion : maxTokens;
        if (max != null && max <= 0) {
            throw new ProtocolValidationException("invalid_request", "max_tokens/max_completion_tokens must be > 0");
        }

        List<Map<String, Object>> messages = maps(raw.get("messages"), "messages");
        List<Map<String, Object>> tools = maps(raw.get("tools"), "tools");

        return new CanonicalChatRequest(raw, model, stream, clientRequestedIncludeUsage, max,
                messages == null ? List.of() : messages,
                tools == null ? List.of() : tools);
    }

    private static List<Map<String, Object>> maps(Object value, String field) {
        if (value == null) {
            return null;
        }
        List<Object> list = CanonicalJson.list(value);
        if (list == null) {
            throw new ProtocolValidationException("invalid_request", field + " must be an array");
        }
        List<Map<String, Object>> result = new ArrayList<>(list.size());
        for (int i = 0; i < list.size(); i++) {
            Map<String, Object> item = CanonicalJson.map(list.get(i));
            if (item == null) {
                throw new ProtocolValidationException("invalid_request",
                        field + "[" + i + "] must be an object");
            }
            result.add(item);
        }
        return List.copyOf(result);
    }
}
