package com.runledger.harness;

import com.runledger.protocol.CanonicalJson;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Builders for OpenAI Chat fixture JSON/SSE used by the M1 tests. */
public final class OpenAiMockData {

    private OpenAiMockData() {
    }

    public static String sse(String data) {
        return "data: " + data + "\n\n";
    }

    public static String done() {
        return "data: [DONE]\n\n";
    }

    public static String rolePrelude(String model) {
        Map<String, Object> delta = new LinkedHashMap<>();
        delta.put("role", "assistant");
        delta.put("content", "");
        return sse(chunkJson(model, delta, null));
    }

    public static String contentChunk(String model, String content) {
        Map<String, Object> delta = new LinkedHashMap<>();
        delta.put("content", content);
        return sse(chunkJson(model, delta, null));
    }

    public static String reasoningChunk(String model, String reasoning) {
        Map<String, Object> delta = new LinkedHashMap<>();
        delta.put("reasoning_content", reasoning);
        return sse(chunkJson(model, delta, null));
    }

    public static String refusalChunk(String model, String refusal) {
        Map<String, Object> delta = new LinkedHashMap<>();
        delta.put("refusal", refusal);
        return sse(chunkJson(model, delta, null));
    }

    public static String toolCallStartChunk(String model, int index, String id, String name, String argumentsFragment) {
        Map<String, Object> function = new LinkedHashMap<>();
        function.put("name", name);
        function.put("arguments", argumentsFragment);
        Map<String, Object> call = new LinkedHashMap<>();
        call.put("index", index);
        call.put("id", id);
        call.put("type", "function");
        call.put("function", function);
        Map<String, Object> delta = new LinkedHashMap<>();
        delta.put("tool_calls", List.of(call));
        return sse(chunkJson(model, delta, null));
    }

    public static String toolCallArgsChunk(String model, int index, String argumentsFragment) {
        Map<String, Object> function = new LinkedHashMap<>();
        function.put("arguments", argumentsFragment);
        Map<String, Object> call = new LinkedHashMap<>();
        call.put("index", index);
        call.put("function", function);
        Map<String, Object> delta = new LinkedHashMap<>();
        delta.put("tool_calls", List.of(call));
        return sse(chunkJson(model, delta, null));
    }

    public static String finishChunk(String model, String finishReason) {
        return sse(chunkJson(model, new LinkedHashMap<>(), finishReason));
    }

    public static String usageChunk(long prompt, long completion, long total, Long cached) {
        Map<String, Object> details = new LinkedHashMap<>();
        if (cached != null) {
            details.put("cached_tokens", cached);
        }
        Map<String, Object> usage = new LinkedHashMap<>();
        usage.put("prompt_tokens", prompt);
        usage.put("completion_tokens", completion);
        usage.put("total_tokens", total);
        if (cached != null) {
            usage.put("prompt_tokens_details", details);
        }
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("id", "chatcmpl-usage");
        root.put("object", "chat.completion.chunk");
        root.put("created", 1);
        root.put("choices", List.of());
        root.put("usage", usage);
        return sse(CanonicalJson.write(root));
    }

    public static String nonStreamingResponse(String model, String content) {
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("role", "assistant");
        message.put("content", content);
        Map<String, Object> choice = new LinkedHashMap<>();
        choice.put("index", 0);
        choice.put("message", message);
        choice.put("finish_reason", "stop");
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("id", "chatcmpl-nonstream");
        root.put("object", "chat.completion");
        root.put("created", 1);
        root.put("model", model);
        root.put("choices", List.of(choice));
        root.put("usage", usageMap(4, 5, 9));
        return CanonicalJson.write(root);
    }

    public static String nonStreamingToolCallResponse(String model, String toolName, String argumentsJson) {
        Map<String, Object> function = new LinkedHashMap<>();
        function.put("name", toolName);
        function.put("arguments", argumentsJson);
        Map<String, Object> toolCall = new LinkedHashMap<>();
        toolCall.put("id", "call_openai_1");
        toolCall.put("type", "function");
        toolCall.put("function", function);
        List<Object> toolCalls = new ArrayList<>();
        toolCalls.add(toolCall);

        Map<String, Object> message = new LinkedHashMap<>();
        message.put("role", "assistant");
        message.put("content", null);
        message.put("tool_calls", toolCalls);
        Map<String, Object> choice = new LinkedHashMap<>();
        choice.put("index", 0);
        choice.put("message", message);
        choice.put("finish_reason", "tool_calls");
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("id", "chatcmpl-tool");
        root.put("object", "chat.completion");
        root.put("created", 1);
        root.put("model", model);
        root.put("choices", List.of(choice));
        root.put("usage", usageMap(8, 6, 14));
        return CanonicalJson.write(root);
    }

    private static Map<String, Object> usageMap(long prompt, long completion, long total) {
        Map<String, Object> usage = new LinkedHashMap<>();
        usage.put("prompt_tokens", prompt);
        usage.put("completion_tokens", completion);
        usage.put("total_tokens", total);
        return usage;
    }

    private static String chunkJson(String model, Map<String, Object> delta, String finishReason) {
        Map<String, Object> choice = new LinkedHashMap<>();
        choice.put("index", 0);
        choice.put("delta", delta);
        choice.put("finish_reason", finishReason);
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("id", "chatcmpl-" + model);
        root.put("object", "chat.completion.chunk");
        root.put("created", 1);
        root.put("model", model);
        root.put("choices", List.of(choice));
        return CanonicalJson.write(root);
    }
}
