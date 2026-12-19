package com.runledger.protocol;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Reconstructs assistant output (text, reasoning, tool calls), usage and terminal state from
 * canonical chunks. Choice 0 is the default convenience view; multi-choice streams are tracked
 * per choice so n&gt;1 is not silently merged.
 */
public final class ChatStreamAssembler {

    private final TreeMap<Integer, ChoiceState> choices = new TreeMap<>();
    private boolean semanticCommitted;
    private boolean sawDone;
    private boolean sawEof;
    private boolean usagePresent;
    private CanonicalUsage usage;

    public void accept(CanonicalChatChunk chunk) {
        if (chunk.hasSemanticDelta()) {
            semanticCommitted = true;
        }
        if (chunk.usagePresent()) {
            usagePresent = true;
            usage = chunk.usage();
        }
        for (CanonicalChatChunk.Choice choice : chunk.choices()) {
            ChoiceState state = choices.computeIfAbsent(choice.index(), ignored -> new ChoiceState());
            if (choice.finishReason() != null && !choice.finishReason().isEmpty()) {
                state.finishReason = choice.finishReason();
            }
            CanonicalChatChunk.Delta delta = choice.delta();
            if (delta.content() != null) {
                state.content.append(delta.content());
            }
            if (delta.reasoningContent() != null) {
                state.reasoning.append(delta.reasoningContent());
            }
            if (delta.refusal() != null) {
                state.refusal.append(delta.refusal());
            }
            for (CanonicalChatChunk.ToolCallDelta call : delta.toolCalls()) {
                ToolState tool = state.tools.computeIfAbsent(call.index(), ignored -> new ToolState());
                if (call.id() != null && !call.id().isEmpty()) {
                    tool.id = call.id();
                }
                if (call.type() != null && !call.type().isEmpty()) {
                    tool.type = call.type();
                }
                if (call.name() != null) {
                    tool.name.append(call.name());
                }
                if (call.argumentsDelta() != null) {
                    tool.arguments.append(call.argumentsDelta());
                }
            }
        }
    }

    public void markDone() {
        sawDone = true;
    }

    public void markEof() {
        sawEof = true;
    }

    public boolean semanticCommitted() {
        return semanticCommitted;
    }

    public boolean sawDone() {
        return sawDone;
    }

    public boolean sawEof() {
        return sawEof;
    }

    public boolean usagePresent() {
        return usagePresent;
    }

    public CanonicalUsage usage() {
        return usage;
    }

    /** Terminal success contract for the route's declared mode. Usage completeness is enforced for FINISH_REASON_SUFFICIENT. */
    public boolean terminalModeSatisfied(TerminalMode mode) {
        return switch (mode) {
            case REQUIRE_DONE -> sawDone;
            case FINISH_REASON_SUFFICIENT -> sawEof && hasAnyFinishReason()
                    && usagePresent && usage != null && usage.isComplete();
        };
    }

    public boolean hasAnyFinishReason() {
        return choices.values().stream().anyMatch(c -> c.finishReason != null);
    }

    public String text() {
        return text(0);
    }

    public String text(int choiceIndex) {
        ChoiceState state = choices.get(choiceIndex);
        return state == null ? "" : state.content.toString();
    }

    public String reasoning() {
        return reasoning(0);
    }

    public String reasoning(int choiceIndex) {
        ChoiceState state = choices.get(choiceIndex);
        return state == null ? "" : state.reasoning.toString();
    }

    public String refusal() {
        return refusal(0);
    }

    public String refusal(int choiceIndex) {
        ChoiceState state = choices.get(choiceIndex);
        return state == null ? "" : state.refusal.toString();
    }

    public String finishReason() {
        return finishReason(0);
    }

    public String finishReason(int choiceIndex) {
        ChoiceState state = choices.get(choiceIndex);
        return state == null ? null : state.finishReason;
    }

    public List<AssembledToolCall> toolCalls() {
        return toolCalls(0);
    }

    public List<AssembledToolCall> toolCalls(int choiceIndex) {
        ChoiceState state = choices.get(choiceIndex);
        if (state == null) {
            return List.of();
        }
        List<AssembledToolCall> result = new ArrayList<>(state.tools.size());
        for (Map.Entry<Integer, ToolState> entry : state.tools.entrySet()) {
            ToolState tool = entry.getValue();
            result.add(new AssembledToolCall(
                    entry.getKey(),
                    tool.id,
                    tool.type == null ? "function" : tool.type,
                    tool.name.toString(),
                    tool.arguments.toString()));
        }
        return List.copyOf(result);
    }

    public record AssembledToolCall(int index, String id, String type, String name, String arguments) {
    }

    private static final class ChoiceState {
        final StringBuilder content = new StringBuilder();
        final StringBuilder reasoning = new StringBuilder();
        final StringBuilder refusal = new StringBuilder();
        final TreeMap<Integer, ToolState> tools = new TreeMap<>();
        String finishReason;
    }

    private static final class ToolState {
        String id;
        String type;
        final StringBuilder name = new StringBuilder();
        final StringBuilder arguments = new StringBuilder();
    }
}
