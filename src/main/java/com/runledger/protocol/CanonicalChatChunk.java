package com.runledger.protocol;

import java.util.List;
import java.util.Map;

/**
 * Canonical OpenAI Chat Completions stream chunk. Only fields the gateway needs for
 * commit-point/usage/tool-call semantics are typed; raw JSON is preserved by the SSE fault
 * layer and forwarded unchanged by the M1 harness.
 */
public record CanonicalChatChunk(
        String id,
        String object,
        String model,
        Long created,
        List<Choice> choices,
        CanonicalUsage usage,
        boolean usagePresent,
        Map<String, Object> raw) {

    public CanonicalChatChunk {
        choices = choices == null ? List.of() : List.copyOf(choices);
    }

    public boolean hasSemanticDelta() {
        for (Choice choice : choices) {
            Delta d = choice.delta();
            if (d == null) {
                continue;
            }
            if (d.content() != null && !d.content().isEmpty()) {
                return true;
            }
            if (d.reasoningContent() != null && !d.reasoningContent().isEmpty()) {
                return true;
            }
            if (d.refusal() != null && !d.refusal().isEmpty()) {
                return true;
            }
            if (d.toolCalls() != null && !d.toolCalls().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    public record Choice(int index, Delta delta, String finishReason) {
        public Choice {
            delta = delta == null ? Delta.empty() : delta;
        }
    }

    public record Delta(
            String role,
            String content,
            String reasoningContent,
            String refusal,
            List<ToolCallDelta> toolCalls) {

        public Delta {
            toolCalls = toolCalls == null ? List.of() : List.copyOf(toolCalls);
        }

        public static Delta empty() {
            return new Delta(null, null, null, null, List.of());
        }
    }

    public record ToolCallDelta(int index, String id, String type, String name, String argumentsDelta) {
    }
}
