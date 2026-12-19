package com.runledger.protocol;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OpenAiProtocolKernelTest {

    private final OpenAiChatChunkParser parser = new OpenAiChatChunkParser();

    @Test
    void parsesRoleOnlyPreludeAsNonSemantic() {
        CanonicalChatChunk chunk = parser.parse("""
                {"id":"c1","object":"chat.completion.chunk","model":"m","created":1,
                 "choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}
                """);
        assertThat(chunk.hasSemanticDelta()).isFalse();
        assertThat(chunk.choices()).hasSize(1);
        assertThat(chunk.choices().getFirst().delta().role()).isEqualTo("assistant");
    }

    @Test
    void parsesContentReasoningAndFinishReason() {
        CanonicalChatChunk chunk = parser.parse("""
                {"choices":[{"index":0,"delta":{"content":"hi","reasoning_content":"think"},"finish_reason":"stop"}]}
                """);
        assertThat(chunk.hasSemanticDelta()).isTrue();
        assertThat(chunk.choices().getFirst().delta().reasoningContent()).isEqualTo("think");
        assertThat(chunk.choices().getFirst().finishReason()).isEqualTo("stop");
    }

    @Test
    void normalizesOpenAiUsageAndDistinguishesMissingFields() {
        CanonicalChatChunk chunk = parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":80,"completion_tokens":300,"total_tokens":380,
                 "prompt_tokens_details":{"cached_tokens":72},
                 "completion_tokens_details":{"reasoning_tokens":10}}}
                """);
        assertThat(chunk.usagePresent()).isTrue();
        assertThat(chunk.usage()).isEqualTo(new CanonicalUsage(80L, 300L, 380L, 72L, 10L));
        assertThat(chunk.usage().isComplete()).isTrue();

        CanonicalChatChunk partial = parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":80}}
                """);
        assertThat(partial.usagePresent()).isTrue();
        assertThat(partial.usage().hasCoreTotals()).isFalse();
        assertThat(partial.usage().isComplete()).isFalse();
    }

    @Test
    void rejectsMalformedJsonAndUpstreamErrorChunk() {
        assertThatThrownBy(() -> parser.parse("{not json"))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_json");
        assertThatThrownBy(() -> parser.parse("{\"error\":{\"message\":\"boom\",\"code\":\"x\"}}"))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("upstream_error_chunk");
    }

    @Test
    void assemblesStreamingToolCallsAcrossChunksAndChoices() {
        ChatStreamAssembler assembler = new ChatStreamAssembler();
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"get_weather","arguments":"{\\"city\\":"}}]}}]}
                """));
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\\"Shanghai\\"}"}}]}}]}
                """));
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_b","function":{"name":"search","arguments":"{\\"q\\":1}"}}]}}]}
                """));
        assembler.markDone();

        assertThat(assembler.semanticCommitted()).isTrue();
        assertThat(assembler.toolCalls()).containsExactly(
                new ChatStreamAssembler.AssembledToolCall(0, "call_a", "function", "get_weather", "{\"city\":\"Shanghai\"}"),
                new ChatStreamAssembler.AssembledToolCall(1, "call_b", "function", "search", "{\"q\":1}"));
        assertThat(assembler.terminalModeSatisfied(TerminalMode.REQUIRE_DONE)).isTrue();
    }

    @Test
    void assemblesTextReasoningUsageAndTerminalModes() {
        ChatStreamAssembler assembler = new ChatStreamAssembler();
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}
                """));
        assertThat(assembler.semanticCommitted()).isFalse();
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"reasoning_content":"plan "}}]}
                """));
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"content":"Hello","reasoning_content":"done"}}]}
                """));
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"content":" world"},"finish_reason":"stop"}]}
                """));
        assembler.accept(parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}
                """));
        assembler.markEof();

        assertThat(assembler.semanticCommitted()).isTrue();
        assertThat(assembler.text()).isEqualTo("Hello world");
        assertThat(assembler.reasoning()).isEqualTo("plan done");
        assertThat(assembler.finishReason()).isEqualTo("stop");
        assertThat(assembler.usage()).isEqualTo(new CanonicalUsage(3L, 2L, 5L, null, null));
        assertThat(assembler.terminalModeSatisfied(TerminalMode.REQUIRE_DONE)).isFalse();
        assertThat(assembler.terminalModeSatisfied(TerminalMode.FINISH_REASON_SUFFICIENT)).isTrue();

        assembler.markDone();
        assertThat(assembler.terminalModeSatisfied(TerminalMode.REQUIRE_DONE)).isTrue();
    }

    @Test
    void parsesRefusalDeltaAsSemanticAndAssemblesIt() {
        CanonicalChatChunk chunk = parser.parse("""
                {"choices":[{"index":0,"delta":{"refusal":"I cannot help with that."}}]}
                """);
        assertThat(chunk.hasSemanticDelta()).isTrue();

        ChatStreamAssembler assembler = new ChatStreamAssembler();
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"role":"assistant"}}]}
                """));
        assertThat(assembler.semanticCommitted()).isFalse();
        assembler.accept(chunk);
        assembler.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"refusal":" Please rephrase."},"finish_reason":"stop"}]}
                """));
        assembler.markDone();

        assertThat(assembler.semanticCommitted()).isTrue();
        assertThat(assembler.refusal()).isEqualTo("I cannot help with that. Please rephrase.");
    }

    @Test
    void rejectsInvalidUsageBoundsAndUndeclaredUsageProfileFields() {
        assertThatThrownBy(() -> parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,
                 "prompt_tokens_details":{"cached_tokens":20}}}
                """))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_usage");

        assertThatThrownBy(() -> parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,
                 "completion_tokens_details":{"reasoning_tokens":8}}}
                """))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_usage");

        assertThatThrownBy(() -> parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,
                 "prompt_cache_hit_tokens":7,"prompt_cache_miss_tokens":3}}
                """))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("unsupported_usage_profile");

        assertThatThrownBy(() -> parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,
                 "prompt_tokens_details":{"cache_creation_input_tokens":4}}}
                """))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("unsupported_usage_profile");
    }

    @Test
    void requiresUsageForFinishReasonSufficientMode() {
        ChatStreamAssembler noUsage = new ChatStreamAssembler();
        noUsage.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"content":"x"},"finish_reason":"stop"}]}
                """));
        noUsage.markEof();
        assertThat(noUsage.terminalModeSatisfied(TerminalMode.FINISH_REASON_SUFFICIENT)).isFalse();

        ChatStreamAssembler partialUsage = new ChatStreamAssembler();
        partialUsage.accept(parser.parse("""
                {"choices":[{"index":0,"delta":{"content":"x"},"finish_reason":"stop"}]}
                """));
        partialUsage.accept(parser.parse("""
                {"choices":[],"usage":{"prompt_tokens":80}}
                """));
        partialUsage.markEof();
        assertThat(partialUsage.terminalModeSatisfied(TerminalMode.FINISH_REASON_SUFFICIENT)).isFalse();
    }

    @Test
    void canonicalJsonSortsObjectKeysButPreservesArrayOrder() {
        Map<String, Object> a = new LinkedHashMap<>();
        a.put("b", 1);
        a.put("a", Map.of("y", List.of(1, 2), "x", "v"));
        Map<String, Object> b = new LinkedHashMap<>();
        b.put("a", Map.of("x", "v", "y", List.of(1, 2)));
        b.put("b", 1);

        assertThat(CanonicalJson.canonicalJson(a)).isEqualTo(CanonicalJson.canonicalJson(b));
        assertThat(CanonicalJson.canonicalJson(List.of(1, 2))).isNotEqualTo(CanonicalJson.canonicalJson(List.of(2, 1)));
        assertThat(CanonicalJson.sha256Hex("abc")).isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    @Test
    void validatesRequestsWithoutDroppingRawFields() {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("model", "gpt-x");
        raw.put("stream", true);
        raw.put("max_tokens", 32);
        raw.put("messages", List.of(Map.of("role", "user", "content", "hi")));
        raw.put("tools", List.of(Map.of("type", "function", "function", Map.of("name", "t"))));
        raw.put("unknown_future_field", Map.of("keep", true));

        CanonicalChatRequest request = CanonicalChatRequest.fromRaw(raw);
        assertThat(request.model()).isEqualTo("gpt-x");
        assertThat(request.stream()).isTrue();
        assertThat(request.maxOutputTokens()).isEqualTo(32);
        assertThat(request.messages()).hasSize(1);
        assertThat(request.tools()).hasSize(1);
        assertThat(request.raw()).containsKey("unknown_future_field");

        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(Map.of("messages", List.of())))
                .isInstanceOf(ProtocolValidationException.class);
        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(
                Map.of("model", "m", "stream", "yes", "messages", List.of())))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_request");
        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(
                Map.of("model", "m", "max_tokens", "abc", "messages", List.of())))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_request");
        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(
                Map.of("model", "m", "max_tokens", 12.5, "messages", List.of())))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_request");
        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(
                Map.of("model", "m", "max_tokens", 3_000_000_000L, "messages", List.of())))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_request");
        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(
                Map.of("model", "m", "messages", List.of("not-an-object"))))
                .isInstanceOf(ProtocolValidationException.class)
                .extracting("code").isEqualTo("invalid_request");
        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(
                Map.of("model", "m", "max_tokens", 0, "messages", List.of())))
                .isInstanceOf(ProtocolValidationException.class);
        assertThatThrownBy(() -> CanonicalChatRequest.fromRaw(
                Map.of("model", "m", "stream", true, "stream_options", "bad", "messages", List.of())))
                .isInstanceOf(ProtocolValidationException.class);
    }
}
