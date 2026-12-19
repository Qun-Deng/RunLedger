package com.runledger.api;

import com.runledger.protocol.CanonicalJson;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/** Writes the stable JSON error shape and retry headers. Never call after the response is committed. */
public final class ErrorResponses {

    public static final String SHOULD_RETRY_HEADER = "x-should-retry";
    public static final String RETRY_AFTER_HEADER = "Retry-After";

    private ErrorResponses() {
    }

    public static Map<String, Object> body(ApiError error) {
        Map<String, Object> inner = new LinkedHashMap<>();
        inner.put("message", error.message());
        inner.put("type", error.type());
        if (error.param() != null) {
            inner.put("param", error.param());
        }
        inner.put("code", error.code());
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("error", inner);
        return root;
    }

    public static void write(HttpServletResponse response, ApiError error) {
        if (response.isCommitted()) {
            throw new IllegalStateException("Cannot write an API error after the response is committed");
        }
        response.setStatus(error.httpStatus());
        response.setContentType("application/json");
        response.setCharacterEncoding("UTF-8");
        if (error.shouldRetry() != null) {
            response.setHeader(SHOULD_RETRY_HEADER, error.shouldRetry().toString());
        } else {
            response.setHeader(SHOULD_RETRY_HEADER, "false");
        }
        if (error.retryAfterSeconds() != null) {
            response.setHeader(RETRY_AFTER_HEADER, Long.toString(error.retryAfterSeconds()));
        }
        byte[] bytes = CanonicalJson.write(body(error)).getBytes(StandardCharsets.UTF_8);
        response.setContentLength(bytes.length);
        try {
            response.getOutputStream().write(bytes);
            response.flushBuffer();
        } catch (IOException e) {
            // Client is gone; there is nothing else to send.
        }
    }
}
