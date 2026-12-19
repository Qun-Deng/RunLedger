package com.runledger.harness;

import com.openai.client.OpenAIClient;
import com.openai.client.okhttp.OpenAIOkHttpClient;
import com.openai.core.JsonValue;
import com.openai.core.http.StreamResponse;
import com.openai.models.FunctionDefinition;
import com.openai.models.FunctionParameters;
import com.openai.models.chat.completions.ChatCompletion;
import com.openai.models.chat.completions.ChatCompletionChunk;
import com.openai.models.chat.completions.ChatCompletionCreateParams;
import com.openai.models.chat.completions.ChatCompletionFunctionTool;
import com.openai.models.chat.completions.ChatCompletionMessageFunctionToolCall;
import com.openai.models.chat.completions.ChatCompletionMessageToolCall;
import com.runledger.protocol.CanonicalChatChunk;
import com.runledger.protocol.CanonicalUsage;
import com.runledger.protocol.ChatStreamAssembler;
import com.runledger.protocol.OpenAiChatChunkParser;
import com.runledger.protocol.sse.SseEvent;
import com.runledger.protocol.sse.SseParser;
import com.sun.net.httpserver.HttpExchange;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * M1 integration tests: real Spring Boot/Tomcat harness + Testcontainers PostgreSQL 16 +
 * independently implemented scripted upstream. Covers C10 differential/SDK fidelity, C10b already
 * covered separately by OpenAI Java SDK unit tests, and the C4 late-commit precursors.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "runledger.m1.protocol-harness.enabled=true")
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class ProtocolHarnessIntegrationTest {

    private static final ScriptedUpstream UPSTREAM = ScriptedUpstream.start();
    private static final OkHttpClient HTTP = new OkHttpClient.Builder()
            .followRedirects(false)
            .readTimeout(Duration.ofSeconds(15))
            .build();
    private static final OpenAiChatChunkParser CHUNK_PARSER = new OpenAiChatChunkParser();

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("runledger")
            .withUsername("runledger")
            .withPassword("runledger");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("runledger.m1.protocol-harness.upstream-base-url", UPSTREAM::baseUrl);
    }

    @LocalServerPort
    int port;

    @AfterAll
    static void stopUpstream() {
        UPSTREAM.close();
    }

    // ---------------------------------------------------------------------------------------
    // C10: differential direct-upstream vs via-gateway SSE fidelity
    // ---------------------------------------------------------------------------------------

    @Test
    void c10DifferentialStreamingPreservesTextReasoningToolCallsAndUsage() throws Exception {
        String model = "diff-stream";
        List<String> chunks = List.of(
                OpenAiMockData.rolePrelude(model),
                OpenAiMockData.reasoningChunk(model, "plan "),
                OpenAiMockData.contentChunk(model, "Hello "),
                OpenAiMockData.contentChunk(model, "world"),
                OpenAiMockData.toolCallStartChunk(model, 0, "call_diff_1", "get_weather", "{\"city\":"),
                OpenAiMockData.toolCallArgsChunk(model, 0, "\"Shanghai\"}"),
                OpenAiMockData.finishChunk(model, "tool_calls"),
                OpenAiMockData.usageChunk(80, 30, 110, 72L),
                OpenAiMockData.done());
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, chunks));

        String requestBody = streamingRequestWithUsage(model);
        HttpResponse direct = post(UPSTREAM.chatCompletionsUrl(), requestBody);
        HttpResponse viaGateway = post(gatewayUrl(), requestBody);

        assertThat(direct.status()).isEqualTo(200);
        assertThat(viaGateway.status()).isEqualTo(200);
        assertThat(viaGateway.contentType()).startsWith("text/event-stream");

        List<SseEvent> directEvents = parseSse(direct.body());
        List<SseEvent> gatewayEvents = parseSse(viaGateway.body());
        assertThat(gatewayEvents).extracting(SseEvent::data)
                .isEqualTo(directEvents.stream().map(SseEvent::data).toList());

        ChatStreamAssembler directAssembler = assemble(directEvents);
        ChatStreamAssembler gatewayAssembler = assemble(gatewayEvents);
        assertThat(gatewayAssembler.semanticCommitted()).isTrue();
        assertThat(gatewayAssembler.text()).isEqualTo("Hello world").isEqualTo(directAssembler.text());
        assertThat(gatewayAssembler.reasoning()).isEqualTo("plan ").isEqualTo(directAssembler.reasoning());
        assertThat(gatewayAssembler.toolCalls()).isEqualTo(directAssembler.toolCalls()).hasSize(1);
        assertThat(gatewayAssembler.toolCalls().getFirst().name()).isEqualTo("get_weather");
        assertThat(gatewayAssembler.toolCalls().getFirst().arguments()).isEqualTo("{\"city\":\"Shanghai\"}");
        assertThat(gatewayAssembler.finishReason()).isEqualTo("tool_calls");
        assertThat(gatewayAssembler.usage()).isEqualTo(new CanonicalUsage(80L, 30L, 110L, 72L, null));
        assertThat(gatewayAssembler.sawDone()).isTrue();
    }

    @Test
    void c10InjectsIncludeUsageAndHidesSyntheticUsageChunkWhenClientOmittedIt() throws Exception {
        String model = "diff-inject-usage";
        AtomicReference<String> seenUpstreamBody = new AtomicReference<>();
        UPSTREAM.register(model, (exchange, body, upstream) -> {
            seenUpstreamBody.set(body);
            ScriptedUpstream.sendSseChunks(exchange, List.of(
                    OpenAiMockData.rolePrelude(model),
                    OpenAiMockData.contentChunk(model, "Hi"),
                    OpenAiMockData.finishChunk(model, "stop"),
                    OpenAiMockData.usageChunk(10, 4, 14, null),
                    OpenAiMockData.done()));
        });

        HttpResponse viaGateway = post(gatewayUrl(), streamingRequest(model));

        assertThat(viaGateway.status()).isEqualTo(200);
        assertThat(seenUpstreamBody.get()).contains("\"include_usage\":true");

        List<SseEvent> gatewayEvents = parseSse(viaGateway.body());
        assertThat(gatewayEvents).noneMatch(event -> !event.isDone() && event.data().contains("\"usage\":"));
        ChatStreamAssembler assembler = assemble(gatewayEvents);
        assertThat(assembler.text()).isEqualTo("Hi");
        assertThat(assembler.sawDone()).isTrue();
    }

    @Test
    void c10NonStreamingPassThroughIsByteIdenticalToUpstreamBody() throws Exception {
        String model = "diff-nonstream";
        String responseJson = OpenAiMockData.nonStreamingResponse(model, "non-stream ok");
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendJson(exchange, 200, responseJson));

        String requestBody = nonStreamingRequest(model);
        HttpResponse direct = post(UPSTREAM.chatCompletionsUrl(), requestBody);
        HttpResponse viaGateway = post(gatewayUrl(), requestBody);

        assertThat(viaGateway.status()).isEqualTo(200);
        assertThat(viaGateway.bodyAsString()).isEqualTo(direct.bodyAsString()).contains("non-stream ok");
    }

    // ---------------------------------------------------------------------------------------
    // C10: official OpenAI Java SDK through the real gateway harness
    // ---------------------------------------------------------------------------------------

    @Test
    void c10OfficialJavaSdkNonStreamingAndToolCalls() throws Exception {
        UPSTREAM.register("sdk-nonstream", (exchange, body, upstream) ->
                ScriptedUpstream.sendJson(exchange, 200,
                        OpenAiMockData.nonStreamingResponse("sdk-nonstream", "sdk hello")));
        UPSTREAM.register("sdk-tool", (exchange, body, upstream) ->
                ScriptedUpstream.sendJson(exchange, 200,
                        OpenAiMockData.nonStreamingToolCallResponse("sdk-tool", "get-sdk-quality",
                                "{\"name\":\"OpenAI Java SDK\"}")));

        OpenAIClient client = sdkClient();

        ChatCompletion completion = client.chat().completions().create(ChatCompletionCreateParams.builder()
                .model("sdk-nonstream")
                .addUserMessage("Say hello")
                .build());
        ChatCompletion.Choice choice = completion.choices().orElseThrow().getFirst();
        assertThat(choice.message().orElseThrow().content()).contains("sdk hello");
        assertThat(completion.usage()).isPresent();

        ChatCompletionCreateParams toolRequest = ChatCompletionCreateParams.builder()
                .model("sdk-tool")
                .addTool(ChatCompletionFunctionTool.builder()
                        .function(FunctionDefinition.builder()
                                .name("get-sdk-quality")
                                .description("Gets the quality of the given SDK.")
                                .parameters(FunctionParameters.builder()
                                        .putAdditionalProperty("type", JsonValue.from("object"))
                                        .putAdditionalProperty("properties", JsonValue.from(
                                                Map.of("name", Map.of("type", "string"))))
                                        .putAdditionalProperty("required", JsonValue.from(List.of("name")))
                                        .putAdditionalProperty("additionalProperties", JsonValue.from(false))
                                        .build())
                                .build())
                        .build())
                .addUserMessage("How good is the OpenAI Java SDK?")
                .build();
        ChatCompletion toolCompletion = client.chat().completions().create(toolRequest);
        ChatCompletionMessageToolCall toolCall = toolCompletion.choices().orElseThrow().getFirst()
                .message().orElseThrow().toolCalls().orElseThrow().getFirst();
        ChatCompletionMessageFunctionToolCall.Function function = toolCall.asFunction().functionOrThrow();
        assertThat(function.nameOrThrow()).isEqualTo("get-sdk-quality");
        assertThat(function.argumentsOrThrow()).isEqualTo("{\"name\":\"OpenAI Java SDK\"}");
    }

    @Test
    void c10OfficialJavaSdkStreamingThroughGateway() throws Exception {
        String model = "sdk-stream";
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(model),
                OpenAiMockData.contentChunk(model, "Hello "),
                OpenAiMockData.contentChunk(model, "SDK"),
                OpenAiMockData.finishChunk(model, "stop"),
                OpenAiMockData.usageChunk(5, 2, 7, null),
                OpenAiMockData.done())));

        OpenAIClient client = sdkClient();
        ChatCompletionCreateParams params = ChatCompletionCreateParams.builder()
                .model(model)
                .addUserMessage("Stream please")
                .build();

        StringBuilder text = new StringBuilder();
        try (StreamResponse<ChatCompletionChunk> stream = client.chat().completions().createStreaming(params)) {
            stream.stream().forEach(chunk -> chunk.choices().orElse(List.of()).forEach(choice ->
                    choice.delta().flatMap(ChatCompletionChunk.Choice.Delta::content).ifPresent(text::append)));
        }
        assertThat(text.toString()).isEqualTo("Hello SDK");
    }

    @Test
    void actuatorHealthIsUpWithThePostgresContainer() throws Exception {
        Request request = new Request.Builder()
                .url("http://127.0.0.1:" + port + "/actuator/health")
                .get()
                .build();
        try (Response response = HTTP.newCall(request).execute()) {
            assertThat(response.code()).isEqualTo(200);
            assertThat(response.body()).isNotNull();
            assertThat(response.body().string()).contains("\"status\":\"UP\"");
        }
    }

    // ---------------------------------------------------------------------------------------
    // C4 precursors: semantic commit point on the real Tomcat/Spring MVC stack
    // ---------------------------------------------------------------------------------------

    @Test
    void c4PreludeIsNotCommittedBeforeSemanticEvent_rawSocketProof() throws Exception {
        String model = "c4-latch";
        CountDownLatch preludeSent = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        UPSTREAM.register(model, (exchange, body, upstream) -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write(OpenAiMockData.rolePrelude(model).getBytes(StandardCharsets.UTF_8));
            out.flush();
            preludeSent.countDown();
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("test gate was not released");
            }
            out.write(OpenAiMockData.contentChunk(model, "visible").getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.write(OpenAiMockData.finishChunk(model, "stop").getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.usageChunk(2, 1, 3, null).getBytes(StandardCharsets.UTF_8));
            out.write(OpenAiMockData.done().getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.close();
        });

        try (Socket socket = new Socket("127.0.0.1", port)) {
            byte[] request = rawHttpRequest("/v1/chat/completions", streamingRequest(model));
            socket.getOutputStream().write(request);
            socket.getOutputStream().flush();

            assertThat(preludeSent.await(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(250); // give the gateway time to process the role-only prelude

            socket.setSoTimeout(350);
            ByteArrayOutputStream received = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            boolean earlyBytes = false;
            try {
                int n = socket.getInputStream().read(buffer);
                if (n != -1) {
                    earlyBytes = true;
                    received.write(buffer, 0, n);
                }
            } catch (SocketTimeoutException expected) {
                // No HTTP bytes before the semantic event: this is the desired behaviour.
            }
            if (earlyBytes) {
                fail("Gateway committed response bytes before the first semantic event: "
                        + received.toString(StandardCharsets.UTF_8));
            }

            release.countDown();
            socket.setSoTimeout(5000);
            InputStream in = socket.getInputStream();
            int n;
            while ((n = in.read(buffer)) != -1) {
                received.write(buffer, 0, n);
            }
            String raw = received.toString(StandardCharsets.UTF_8);
            assertThat(raw).startsWith("HTTP/1.1 200");
            assertThat(raw).contains("visible");
            assertThat(raw).contains("[DONE]");
        } finally {
            release.countDown();
        }
    }

    @Test
    void c4PreCommitEofReturns502JsonNotAnHttp200() throws Exception {
        String model = "c4-precommit-eof";
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(model))));

        HttpResponse response = post(gatewayUrl(), streamingRequest(model));

        assertThat(response.status()).isEqualTo(502);
        assertThat(response.contentType()).startsWith("application/json");
        assertThat(response.header("x-should-retry")).isEqualTo("false");
        assertThat(response.bodyAsString()).contains("\"code\":\"upstream_incomplete\"");
    }

    @Test
    void c4PreludeSizeLimitIsEnforcedBeforeCommit() throws Exception {
        String model = "c4-prelude-limit";
        java.util.List<String> chunks = new ArrayList<>();
        for (int i = 0; i < 70; i++) {
            chunks.add(OpenAiMockData.rolePrelude(model));
        }
        chunks.add(OpenAiMockData.done());
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, chunks));

        HttpResponse response = post(gatewayUrl(), streamingRequest(model));

        assertThat(response.status()).isEqualTo(502);
        assertThat(response.contentType()).startsWith("application/json");
        assertThat(response.bodyAsString()).contains("\"code\":\"prelude_limit_exceeded\"");
    }

    @Test
    void c4PreludeByteLimitIsEnforcedBeforeCommit() throws Exception {
        String model = "c4-prelude-bytes-limit";
        String bigRole = "a".repeat(150 * 1024);
        String bigPrelude = OpenAiMockData.sse(
                "{\"id\":\"chatcmpl-big\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\""
                        + model + "\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"" + bigRole + "\",\"content\":\"\"}}]}");
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                bigPrelude, bigPrelude, OpenAiMockData.done())));

        HttpResponse response = post(gatewayUrl(), streamingRequest(model));

        assertThat(response.status()).isEqualTo(502);
        assertThat(response.contentType()).startsWith("application/json");
        assertThat(response.bodyAsString()).contains("\"code\":\"prelude_limit_exceeded\"");
    }

    @Test
    void c4RefusalDeltaCommitsImmediately() throws Exception {
        String model = "c4-refusal";
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(model),
                OpenAiMockData.refusalChunk(model, "Cannot comply."),
                OpenAiMockData.finishChunk(model, "stop"),
                OpenAiMockData.done())));

        HttpResponse response = post(gatewayUrl(), streamingRequest(model));

        assertThat(response.status()).isEqualTo(200);
        ChatStreamAssembler assembler = assemble(parseSse(response.body()));
        assertThat(assembler.semanticCommitted()).isTrue();
        assertThat(assembler.refusal()).isEqualTo("Cannot comply.");
        assertThat(assembler.sawDone()).isTrue();
    }

    @Test
    void c4EmptyContentDoneCommitsAtTerminal() throws Exception {
        String model = "c4-empty-done";
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(model),
                OpenAiMockData.finishChunk(model, "stop"),
                OpenAiMockData.done())));

        HttpResponse response = post(gatewayUrl(), streamingRequest(model));

        assertThat(response.status()).isEqualTo(200);
        List<SseEvent> events = parseSse(response.body());
        assertThat(events).anyMatch(SseEvent::isDone);
    }

    @Test
    void c10bOfficialJavaSdkDoesNotRetryGateway502WithShouldRetryFalse() {
        String model = "c10b-gateway-502";
        AtomicInteger upstreamHits = new AtomicInteger();
        UPSTREAM.register(model, (exchange, body, upstream) -> {
            upstreamHits.incrementAndGet();
            ScriptedUpstream.sendJson(exchange, 500, "{\"error\":{\"message\":\"upstream boom\"}}");
        });

        OpenAIClient clientWithDefaultRetries = OpenAIOkHttpClient.builder()
                .apiKey("test-key")
                .baseUrl("http://127.0.0.1:" + port + "/v1")
                .maxRetries(2)
                .timeout(Duration.ofSeconds(10))
                .build();

        assertThatThrownBy(() -> clientWithDefaultRetries.chat().completions().create(
                ChatCompletionCreateParams.builder()
                        .model(model)
                        .addUserMessage("fail once")
                        .build()))
                .isInstanceOf(RuntimeException.class);

        assertThat(upstreamHits.get()).isEqualTo(1);
    }

    @Test
    void c4PostCommitInterruptionEmitsErrorChunkAndNoDone() throws Exception {
        String model = "c4-postcommit-eof";
        UPSTREAM.register(model, (exchange, body, upstream) -> ScriptedUpstream.sendSseChunks(exchange, List.of(
                OpenAiMockData.rolePrelude(model),
                OpenAiMockData.contentChunk(model, "partial"))));

        HttpResponse response = post(gatewayUrl(), streamingRequest(model));

        assertThat(response.status()).isEqualTo(200);
        assertThat(response.contentType()).startsWith("text/event-stream");
        List<SseEvent> events = parseSse(response.body());
        assertThat(events).noneMatch(SseEvent::isDone);
        assertThat(events).anySatisfy(event -> assertThat(event.data()).contains("\"content\":\"partial\""));
        assertThat(events.getLast().data()).contains(
                "\"type\":\"runledger_stream_error\"",
                "\"code\":\"upstream_interrupted\"");
    }

    // ---------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------

    private String gatewayUrl() {
        return "http://127.0.0.1:" + port + "/v1/chat/completions";
    }

    private OpenAIClient sdkClient() {
        return OpenAIOkHttpClient.builder()
                .apiKey("test-key")
                .baseUrl("http://127.0.0.1:" + port + "/v1")
                .maxRetries(0)
                .timeout(Duration.ofSeconds(10))
                .build();
    }

    private static String streamingRequest(String model) {
        return """
                {"model":"%s","stream":true,"messages":[{"role":"user","content":"hello"}]}
                """.formatted(model);
    }

    private static String streamingRequestWithUsage(String model) {
        return """
                {"model":"%s","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hello"}]}
                """.formatted(model);
    }

    private static String nonStreamingRequest(String model) {
        return """
                {"model":"%s","messages":[{"role":"user","content":"hello"}]}
                """.formatted(model);
    }

    private static HttpResponse post(String url, String body) throws IOException {
        Request request = new Request.Builder()
                .url(url)
                .post(okhttp3.RequestBody.create(body, MediaType.parse("application/json")))
                .build();
        try (Response response = HTTP.newCall(request).execute()) {
            String contentType = response.header("Content-Type", "");
            String shouldRetry = response.header("x-should-retry");
            byte[] bytes = response.body() == null ? new byte[0] : response.body().bytes();
            return new HttpResponse(response.code(), contentType, shouldRetry, bytes);
        }
    }

    private static byte[] rawHttpRequest(String path, String jsonBody) {
        byte[] body = jsonBody.getBytes(StandardCharsets.UTF_8);
        String head = "POST " + path + " HTTP/1.1\r\n"
                + "Host: 127.0.0.1\r\n"
                + "Content-Type: application/json\r\n"
                + "Content-Length: " + body.length + "\r\n"
                + "Connection: close\r\n\r\n";
        byte[] headBytes = head.getBytes(StandardCharsets.UTF_8);
        byte[] request = new byte[headBytes.length + body.length];
        System.arraycopy(headBytes, 0, request, 0, headBytes.length);
        System.arraycopy(body, 0, request, headBytes.length, body.length);
        return request;
    }

    private static List<SseEvent> parseSse(byte[] body) {
        SseParser parser = new SseParser();
        List<SseEvent> events = new ArrayList<>(parser.feed(body));
        events.addAll(parser.finish());
        return events;
    }

    private static ChatStreamAssembler assemble(List<SseEvent> events) {
        ChatStreamAssembler assembler = new ChatStreamAssembler();
        for (SseEvent event : events) {
            if (event.isDone()) {
                assembler.markDone();
                continue;
            }
            CanonicalChatChunk chunk = CHUNK_PARSER.parse(event.data());
            assembler.accept(chunk);
        }
        assembler.markEof();
        return assembler;
    }

    private record HttpResponse(int status, String contentType, String shouldRetry, byte[] body) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }

        String header(String name) {
            return "x-should-retry".equalsIgnoreCase(name) ? shouldRetry : null;
        }
    }
}
