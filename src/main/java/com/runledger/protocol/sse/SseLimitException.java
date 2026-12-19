package com.runledger.protocol.sse;

/** Raised when an SSE line/event exceeds the configured in-memory bounds. */
public class SseLimitException extends RuntimeException {

    public SseLimitException(String message) {
        super(message);
    }
}
