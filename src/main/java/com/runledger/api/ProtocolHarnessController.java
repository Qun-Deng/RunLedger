package com.runledger.api;

import com.runledger.protocol.CanonicalChatChunk;
import com.runledger.protocol.CanonicalChatRequest;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.ChatStreamAssembler;
import com.runledger.protocol.OpenAiChatChunkParser;
import com.runledger.protocol.ProtocolValidationException;
import com.runledger.protocol.TerminalMode;
import com.runledger.protocol.sse.SseEvent;
import com.runledger.protocol.sse.SseLimitException;
import com.runledger.protocol.sse.SseParser;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import okhttp3.Call;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okio.BufferedSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * M1 protocol harness: an unauthenticated OpenAI Chat passthrough used by dev/tests to exercise
 * the canonical protocol kernel, SSE fidelity, the semantic commit point and terminal contract.
 * It is disabled by default and is NOT the production gateway endpoint (M2/M3 will replace it
 * with Run/auth/ledger-aware handling).
 */
@RestController
@ConditionalOnProperty(prefix = "runledger.m1.protocol-harness", name = "enabled", havingValue = "true")
public class ProtocolHarnessController {

    private static final Logger log = LoggerFactory.getLogger(ProtocolHarnessController.class);

    private static final MediaType JSON = MediaType.parse("application/json");
    private static final int MAX_PRELUDE_EVENTS = 64;
    private static final int MAX_PRELUDE_BYTES = 256 * 1024;
    private static final int READ_BUFFER_BYTES = 8192;

    private final String upstreamChatCompletionsUrl;
    private final OkHttpClient upstreamClient;
    private final OpenAiChatChunkParser chunkParser = new OpenAiChatChunkParser();

    public ProtocolHarnessController(
            @Value("${runledger.m1.protocol-harness.upstream-base-url}") String upstreamBaseUrl) {
        String base = upstreamBaseUrl.endsWith("/")
                ? upstreamBaseUrl.substring(0, upstreamBaseUrl.length() - 1)
                : upstreamBaseUrl;
        this.upstreamChatCompletionsUrl = base + "/chat/completions";
        this.upstreamClient = new OkHttpClient.Builder()
                .followRedirects(false)
                .followSslRedirects(false)
                .connectTimeout(Duration.ofSeconds(3))
                .readTimeout(Duration.ofSeconds(30))
                .writeTimeout(Duration.ofSeconds(10))
                .build();
    }

    @PostMapping("/v1/chat/completions")
    public void chatCompletions(@RequestBody(required = false) byte[] body,
                                HttpServletRequest request,
                                HttpServletResponse response) {
        CanonicalChatRequest chat;
        String rawBody;
        try {
            rawBody = body == null ? "" : new String(body, StandardCharsets.UTF_8);
            chat = CanonicalChatRequest.fromRaw(CanonicalJson.parseObject(rawBody));
        } catch (ProtocolValidationException e) {
            writePreCommitError(response, ApiError.invalidRequest(e.code(), null, e.getMessage()));
            return;
        }

        Request upstreamRequest = buildUpstreamRequest(chat, request, rawBody);
        if (chat.stream()) {
            handleStreaming(upstreamRequest, response);
        } else {
            handleNonStreaming(upstreamRequest, response);
        }
    }

    private Request buildUpstreamRequest(CanonicalChatRequest chat, HttpServletRequest incoming, String rawBody) {
        Request.Builder builder = new Request.Builder()
                .url(upstreamChatCompletionsUrl)
                .post(okhttp3.RequestBody.create(rawBody, JSON))
                .header("Accept", chat.stream() ? "text/event-stream" : "application/json");
        String authorization = incoming.getHeader("Authorization");
        if (authorization != null && !authorization.isBlank()) {
            builder.header("Authorization", authorization);
        }
        return builder.build();
    }

    private void handleNonStreaming(Request upstreamRequest, HttpServletResponse response) {
        try (Response upstream = upstreamClient.newCall(upstreamRequest).execute()) {
            if (!upstream.isSuccessful() || upstream.body() == null) {
                writePreCommitError(response, ApiError.upstreamError(upstream.code(),
                        "Upstream chat completion failed"));
                return;
            }
            byte[] bytes = upstream.body().bytes();
            response.setStatus(upstream.code());
            String contentType = upstream.header("Content-Type");
            if (contentType != null) {
                response.setContentType(contentType);
            }
            response.setContentLength(bytes.length);
            response.getOutputStream().write(bytes);
            response.flushBuffer();
        } catch (IOException e) {
            writePreCommitError(response, ApiError.upstreamUnavailable("Upstream request failed before commit"));
        }
    }

    private void handleStreaming(Request upstreamRequest, HttpServletResponse response) {
        Call call = upstreamClient.newCall(upstreamRequest);
        Response upstream = null;
        boolean committed = false;
        List<SseEvent> prelude = new ArrayList<>();
        int preludeBytes = 0;

        try {
            upstream = call.execute();
            if (!upstream.isSuccessful() || upstream.body() == null) {
                writePreCommitError(response, ApiError.upstreamError(upstream.code(),
                        "Upstream streaming completion failed"));
                return;
            }

            ChatStreamAssembler assembler = new ChatStreamAssembler();
            SseParser parser = new SseParser();
            BufferedSource source = upstream.body().source();
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            boolean done = false;

            while (!done) {
                int read = source.read(buffer, 0, buffer.length);
                if (read == -1) {
                    break;
                }
                List<SseEvent> events;
                try {
                    events = parser.feed(buffer, 0, read);
                } catch (SseLimitException e) {
                    call.cancel();
                    failOrError(response, committed, "sse_limit_exceeded", e.getMessage());
                    return;
                }

                for (SseEvent event : events) {
                    if (event.isDone()) {
                        assembler.markDone();
                        if (!committed) {
                            prelude.add(event);
                            commitStreaming(response, prelude);
                            committed = true;
                            prelude.clear();
                        } else {
                            writeEvent(response, event);
                        }
                        done = true;
                        break;
                    }

                    CanonicalChatChunk chunk;
                    try {
                        chunk = chunkParser.parse(event.data());
                    } catch (ProtocolValidationException e) {
                        if (committed) {
                            writeStreamError(response, e.code(), "Upstream stream error after commit");
                        } else {
                            writePreCommitError(response, ApiError.upstreamIncomplete(
                                    "Malformed upstream SSE data before commit"));
                        }
                        return;
                    }
                    assembler.accept(chunk);

                    if (!committed) {
                        prelude.add(event);
                        preludeBytes += event.toWire().getBytes(StandardCharsets.UTF_8).length;
                        if (chunk.hasSemanticDelta()) {
                            commitStreaming(response, prelude);
                            committed = true;
                            prelude.clear();
                            preludeBytes = 0;
                        } else if (prelude.size() > MAX_PRELUDE_EVENTS || preludeBytes > MAX_PRELUDE_BYTES) {
                            call.cancel();
                            writePreCommitError(response, ApiError.preludeLimitExceeded());
                            return;
                        }
                    } else {
                        writeEvent(response, event);
                    }
                }
            }

            parser.finish();
            assembler.markEof();

            if (!committed) {
                writePreCommitError(response, ApiError.upstreamIncomplete(
                        "Upstream ended before the first semantic event"));
                return;
            }
            if (!assembler.terminalModeSatisfied(TerminalMode.REQUIRE_DONE)) {
                writeStreamError(response, "upstream_interrupted",
                        "Upstream ended without [DONE]; the stream is incomplete");
            }
        } catch (IOException e) {
            if (!committed) {
                writePreCommitError(response, ApiError.upstreamUnavailable(
                        "Upstream connection failed before commit"));
            } else {
                writeStreamError(response, "upstream_interrupted",
                        "Upstream stream interrupted after commit");
            }
        } finally {
            if (upstream != null) {
                upstream.close();
            }
        }
    }

    private void failOrError(HttpServletResponse response, boolean committed, String code, String message) {
        if (!committed) {
            writePreCommitError(response, new ApiError(
                    502, code, message, "upstream_error", null, false, null));
        } else {
            writeStreamError(response, code, message);
        }
    }

    private void writePreCommitError(HttpServletResponse response, ApiError error) {
        if (response.isCommitted()) {
            // M1 harness assumes the framework did not commit headers before the semantic event.
            log.warn("Response was already committed; cannot send pre-commit error {}", error.code());
            return;
        }
        response.reset();
        ErrorResponses.write(response, error);
    }

    private static void commitStreaming(HttpServletResponse response, List<SseEvent> events) throws IOException {
        response.setStatus(200);
        response.setContentType("text/event-stream; charset=UTF-8");
        response.setHeader("Cache-Control", "no-cache");
        response.setHeader("X-Accel-Buffering", "no");
        for (SseEvent event : events) {
            writeEvent(response, event);
        }
        response.flushBuffer();
    }

    private static void writeEvent(HttpServletResponse response, SseEvent event) throws IOException {
        response.getOutputStream().write(event.toWire().getBytes(StandardCharsets.UTF_8));
        response.flushBuffer();
    }

    private static void writeStreamError(HttpServletResponse response, String code, String message) {
        try {
            Map<String, Object> inner = new LinkedHashMap<>();
            inner.put("message", message);
            inner.put("type", "runledger_stream_error");
            inner.put("code", code);
            Map<String, Object> root = new LinkedHashMap<>();
            root.put("error", inner);
            String frame = "data: " + CanonicalJson.write(root) + "\n\n";
            response.getOutputStream().write(frame.getBytes(StandardCharsets.UTF_8));
            response.flushBuffer();
        } catch (IOException ignored) {
            // Client is gone or the connection has already failed; no [DONE] must be sent.
        }
    }
}
