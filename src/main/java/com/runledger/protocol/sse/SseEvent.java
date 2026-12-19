package com.runledger.protocol.sse;

import java.util.Objects;

/**
 * One dispatched Server-Sent Event. The parser normalizes framing; the gateway may forward this
 * wire representation, which is semantically equivalent to the upstream event (comments and
 * unknown fields are not part of the event payload).
 */
public record SseEvent(String event, String id, Long retry, String data) {

    public SseEvent {
        Objects.requireNonNull(data, "data");
    }

    public boolean isDone() {
        return "[DONE]".equals(data);
    }

    /** Serializes with {@code \n} line endings and a terminating blank line. */
    public String toWire() {
        StringBuilder out = new StringBuilder(data.length() + 32);
        if (event != null) {
            out.append("event: ").append(event).append('\n');
        }
        if (id != null) {
            out.append("id: ").append(id).append('\n');
        }
        if (retry != null) {
            out.append("retry: ").append(retry).append('\n');
        }
        String[] lines = data.split("\n", -1);
        for (String line : lines) {
            out.append("data: ").append(line).append('\n');
        }
        out.append('\n');
        return out.toString();
    }
}
