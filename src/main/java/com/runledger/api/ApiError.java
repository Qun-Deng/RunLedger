package com.runledger.api;

/**
 * Stable, client-facing error contract. {@code shouldRetry} maps to the non-standard
 * {@code x-should-retry} response header understood by the official OpenAI SDKs; it is a
 * required part of the contract because those SDKs retry HTTP 409 by default.
 */
public record ApiError(
        int httpStatus,
        String code,
        String message,
        String type,
        String param,
        Boolean shouldRetry,
        Long retryAfterSeconds) {

    public ApiError {
        type = type == null ? "runledger_error" : type;
        if (retryAfterSeconds != null && retryAfterSeconds < 0) {
            throw new IllegalArgumentException("retryAfterSeconds must be non-negative");
        }
    }

    public static ApiError invalidRequest(String message) {
        return new ApiError(400, "invalid_request", message, "invalid_request_error", null, false, null);
    }

    public static ApiError invalidRequest(String code, String param, String message) {
        return new ApiError(400, code, message, "invalid_request_error", param, false, null);
    }

    public static ApiError upstreamError(int upstreamStatus, String message) {
        return new ApiError(502, "upstream_error",
                message + " (upstream status " + upstreamStatus + ")", "upstream_error", null, false, null);
    }

    public static ApiError upstreamUnavailable(String message) {
        return new ApiError(502, "upstream_unavailable", message, "upstream_error", null, false, null);
    }

    public static ApiError upstreamIncomplete(String message) {
        return new ApiError(502, "upstream_incomplete", message, "upstream_error", null, false, null);
    }

    public static ApiError preludeLimitExceeded() {
        return new ApiError(502, "prelude_limit_exceeded",
                "Upstream prelude exceeded the configured bound before the first semantic event",
                "upstream_error", null, false, null);
    }

    public static ApiError payloadTooLarge(String message) {
        return new ApiError(413, "request_too_large", message, "invalid_request_error", null, false, null);
    }

    public static ApiError upstreamResponseTooLarge() {
        return new ApiError(502, "upstream_response_too_large",
                "Upstream non-streaming response exceeded the configured size bound",
                "upstream_error", null, false, null);
    }

    /** Same-key request whose Step is still in progress: retryable with the same key. */
    public static ApiError stepInProgress(long retryAfterSeconds) {
        return new ApiError(409, "step_in_progress",
                "The step is still in progress; retry with the same idempotency key",
                "runledger_error", null, true, retryAfterSeconds);
    }

    /** Terminal 409: callers/SDKs must not retry this response. */
    public static ApiError terminalConflict(String code, String message) {
        return new ApiError(409, code, message, "runledger_error", null, false, null);
    }
}
