package com.runledger.protocol;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Parses one OpenAI Chat Completions SSE data payload into the canonical chunk model. */
public final class OpenAiChatChunkParser {

    public CanonicalChatChunk parse(String data) {
        Map<String, Object> root = CanonicalJson.parseObject(data);

        Object error = root.get("error");
        if (error instanceof Map<?, ?>) {
            Map<String, Object> errorMap = CanonicalJson.map(error);
            String message = CanonicalJson.string(errorMap.get("message"));
            String code = CanonicalJson.string(errorMap.get("code"));
            throw new ProtocolValidationException("upstream_error_chunk",
                    "Upstream error chunk" + (code == null ? "" : " (" + code + ")")
                            + (message == null ? "" : ": " + message));
        }

        List<CanonicalChatChunk.Choice> choices = new ArrayList<>();
        List<Object> rawChoices = CanonicalJson.list(root.get("choices"));
        if (rawChoices != null) {
            int position = 0;
            for (Object rawChoice : rawChoices) {
                Map<String, Object> choiceMap = CanonicalJson.map(rawChoice);
                if (choiceMap == null) {
                    position++;
                    continue;
                }
                Integer index = CanonicalJson.intValue(choiceMap.get("index"));
                int choiceIndex = index == null ? position : index;
                Map<String, Object> deltaMap = CanonicalJson.map(choiceMap.get("delta"));
                CanonicalChatChunk.Delta delta = parseDelta(deltaMap);
                String finishReason = CanonicalJson.string(choiceMap.get("finish_reason"));
                choices.add(new CanonicalChatChunk.Choice(choiceIndex, delta, finishReason));
                position++;
            }
        }

        Map<String, Object> usageMap = CanonicalJson.map(root.get("usage"));
        boolean usagePresent = usageMap != null;
        CanonicalUsage usage = usagePresent ? CanonicalUsage.fromOpenAiUsage(usageMap) : null;

        return new CanonicalChatChunk(
                CanonicalJson.string(root.get("id")),
                CanonicalJson.string(root.get("object")),
                CanonicalJson.string(root.get("model")),
                CanonicalJson.longValue(root.get("created")),
                choices,
                usage,
                usagePresent,
                root);
    }

    private static CanonicalChatChunk.Delta parseDelta(Map<String, Object> delta) {
        if (delta == null) {
            return CanonicalChatChunk.Delta.empty();
        }

        List<CanonicalChatChunk.ToolCallDelta> toolCalls = new ArrayList<>();
        List<Object> rawToolCalls = CanonicalJson.list(delta.get("tool_calls"));
        if (rawToolCalls != null) {
            int position = 0;
            for (Object rawToolCall : rawToolCalls) {
                Map<String, Object> callMap = CanonicalJson.map(rawToolCall);
                if (callMap == null) {
                    position++;
                    continue;
                }
                Integer index = CanonicalJson.intValue(callMap.get("index"));
                Map<String, Object> function = CanonicalJson.map(callMap.get("function"));
                String name = function == null ? null : CanonicalJson.string(function.get("name"));
                String arguments = function == null ? null : CanonicalJson.string(function.get("arguments"));
                toolCalls.add(new CanonicalChatChunk.ToolCallDelta(
                        index == null ? position : index,
                        CanonicalJson.string(callMap.get("id")),
                        CanonicalJson.string(callMap.get("type")),
                        name,
                        arguments));
                position++;
            }
        }

        String reasoning = CanonicalJson.string(delta.get("reasoning_content"));
        if (reasoning == null) {
            reasoning = CanonicalJson.string(delta.get("reasoning"));
        }

        return new CanonicalChatChunk.Delta(
                CanonicalJson.string(delta.get("role")),
                CanonicalJson.string(delta.get("content")),
                reasoning,
                CanonicalJson.string(delta.get("refusal")),
                toolCalls);
    }
}
