package com.runledger.protocol.sse;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Incremental byte-level Server-Sent Events parser.
 *
 * <p>Handles arbitrary chunk splits (including in the middle of UTF-8 sequences and between
 * CR/LF), BOM, CR/LF/CRLF, multi-line data, comments, empty data lines, and bounded line/event
 * sizes. It decodes only complete lines, so UTF-8 characters split across reads are safe. As a
 * stateless proxy framing parser, {@code id} is intentionally reset per dispatched event rather
 * than carried across events for EventSource reconnect state.</p>
 */
public final class SseParser {

    public static final int DEFAULT_MAX_LINE_BYTES = 4 * 1024 * 1024;
    public static final int DEFAULT_MAX_EVENT_BYTES = 4 * 1024 * 1024;

    private final int maxLineBytes;
    private final int maxEventBytes;

    private final ByteArrayOutputStream lineBuffer = new ByteArrayOutputStream(256);
    private boolean pendingLf;
    private boolean firstLine = true;

    private final StringBuilder data = new StringBuilder();
    private boolean hasData;
    private int eventBytes;
    private String eventType;
    private String id;
    private Long retry;

    public SseParser() {
        this(DEFAULT_MAX_LINE_BYTES, DEFAULT_MAX_EVENT_BYTES);
    }

    public SseParser(int maxLineBytes, int maxEventBytes) {
        if (maxLineBytes <= 0 || maxEventBytes <= 0) {
            throw new IllegalArgumentException("SSE limits must be positive");
        }
        this.maxLineBytes = maxLineBytes;
        this.maxEventBytes = maxEventBytes;
    }

    /** Feeds bytes and returns any events completed by this chunk. */
    public List<SseEvent> feed(byte[] bytes) {
        return feed(bytes, 0, bytes.length);
    }

    public List<SseEvent> feed(byte[] bytes, int offset, int length) {
        List<SseEvent> events = new ArrayList<>();
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            byte b = bytes[i];
            if (b == '\n') {
                if (pendingLf) {
                    pendingLf = false;
                    continue;
                }
                completeLine(events);
                continue;
            }
            if (pendingLf) {
                pendingLf = false;
            }
            if (b == '\r') {
                completeLine(events);
                pendingLf = true;
                continue;
            }
            lineBuffer.write(b);
            if (lineBuffer.size() > maxLineBytes) {
                throw new SseLimitException("SSE line exceeds " + maxLineBytes + " bytes");
            }
        }
        return events;
    }

    /**
     * Signals EOF. Per the SSE specification an event without its terminating blank line is
     * discarded; any late bytes are consumed but never dispatched.
     */
    public List<SseEvent> finish() {
        if (lineBuffer.size() > 0) {
            // Process the final field line, then discard the unterminated event.
            List<SseEvent> ignored = new ArrayList<>();
            completeLine(ignored);
        }
        resetEvent();
        return List.of();
    }

    private void completeLine(List<SseEvent> events) {
        String line = lineBuffer.toString(StandardCharsets.UTF_8);
        lineBuffer.reset();
        if (firstLine) {
            firstLine = false;
            if (!line.isEmpty() && line.charAt(0) == '\uFEFF') {
                line = line.substring(1);
            }
        }

        if (line.isEmpty()) {
            dispatch(events);
            return;
        }
        if (line.charAt(0) == ':') {
            return; // comment
        }

        String field;
        String value;
        int colon = line.indexOf(':');
        if (colon < 0) {
            field = line;
            value = "";
        } else {
            field = line.substring(0, colon);
            value = line.substring(colon + 1);
            if (value.startsWith(" ")) {
                value = value.substring(1);
            }
        }

        switch (field) {
            case "event" -> {
                addEventBytes(value.getBytes(StandardCharsets.UTF_8).length);
                eventType = value;
            }
            case "data" -> {
                addEventBytes(value.getBytes(StandardCharsets.UTF_8).length + 1);
                data.append(value).append('\n');
                hasData = true;
            }
            case "id" -> {
                if (!value.contains("\u0000")) {
                    addEventBytes(value.getBytes(StandardCharsets.UTF_8).length);
                    id = value;
                }
            }
            case "retry" -> {
                if (!value.isEmpty() && value.chars().allMatch(c -> c >= '0' && c <= '9')) {
                    try {
                        retry = Long.parseLong(value);
                    } catch (NumberFormatException ignored) {
                        // Invalid retry values are ignored per SSE.
                    }
                }
            }
            default -> {
                // Unknown fields are ignored.
            }
        }
    }

    private void addEventBytes(int bytes) {
        eventBytes += bytes;
        if (eventBytes > maxEventBytes) {
            throw new SseLimitException("SSE event exceeds " + maxEventBytes + " bytes");
        }
    }

    private void dispatch(List<SseEvent> events) {
        if (hasData) {
            String payload = data.toString();
            if (payload.endsWith("\n")) {
                payload = payload.substring(0, payload.length() - 1);
            }
            events.add(new SseEvent(eventType, id, retry, payload));
        }
        resetEvent();
    }

    private void resetEvent() {
        data.setLength(0);
        hasData = false;
        eventBytes = 0;
        eventType = null;
        id = null;
        retry = null;
    }
}
