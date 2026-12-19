package com.runledger.harness;

import com.runledger.protocol.CanonicalJson;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-only upstream OpenAI Chat server with per-model scripted scenarios. It is deliberately
 * independent of the gateway's OkHttp/parser stack so the differential test compares two real
 * HTTP/SSE implementations.
 */
public final class ScriptedUpstream implements AutoCloseable {

    @FunctionalInterface
    public interface Scenario {
        void handle(HttpExchange exchange, String requestBody, ScriptedUpstream upstream) throws Exception;
    }

    private final HttpServer server;
    private final Map<String, Scenario> scenarios = new ConcurrentHashMap<>();
    private final AtomicLong requestCount = new AtomicLong();

    private ScriptedUpstream() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", this::handle);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
    }

    public static ScriptedUpstream start() {
        try {
            return new ScriptedUpstream();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot start scripted upstream", e);
        }
    }

    public String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
    }

    public String chatCompletionsUrl() {
        return baseUrl() + "/chat/completions";
    }

    public void register(String model, Scenario scenario) {
        scenarios.put(model, scenario);
    }

    public long requestCount() {
        return requestCount.get();
    }

    private void handle(HttpExchange exchange) throws IOException {
        requestCount.incrementAndGet();
        try {
            String body;
            try (InputStream in = exchange.getRequestBody()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            Map<String, Object> request = CanonicalJson.parseObject(body);
            String model = CanonicalJson.string(request.get("model"));
            Scenario scenario = model == null ? null : scenarios.get(model);
            if (scenario == null) {
                sendText(exchange, 500, "No scripted scenario for model: " + model);
                return;
            }
            scenario.handle(exchange, body, this);
        } catch (Throwable t) {
            // Best-effort test diagnostics; upstream tests should fail through the gateway/client.
            try {
                if (exchange.getResponseCode() == -1) {
                    sendText(exchange, 500, "Scripted upstream error: " + t.getClass().getSimpleName());
                }
            } catch (IOException ignored) {
                // Already closed.
            }
        } finally {
            exchange.close();
        }
    }

    public static void sendSseChunks(HttpExchange exchange, List<String> chunks) throws IOException {
        sendSseChunks(exchange, chunks, 0);
    }

    public static void sendSseChunks(HttpExchange exchange, List<String> chunks, long delayMillisPerChunk)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
        exchange.getResponseHeaders().set("Cache-Control", "no-cache");
        exchange.sendResponseHeaders(200, 0);
        OutputStream out = exchange.getResponseBody();
        for (String chunk : chunks) {
            out.write(chunk.getBytes(StandardCharsets.UTF_8));
            out.flush();
            if (delayMillisPerChunk > 0) {
                try {
                    Thread.sleep(delayMillisPerChunk);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        out.close();
    }

    public static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void sendText(HttpExchange exchange, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
