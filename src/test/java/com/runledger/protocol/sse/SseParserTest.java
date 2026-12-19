package com.runledger.protocol.sse;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SseParserTest {

    private static List<SseEvent> parseAll(String wire) {
        return parseAll(wire.getBytes(StandardCharsets.UTF_8));
    }

    private static List<SseEvent> parseAll(byte[] wire) {
        SseParser parser = new SseParser();
        List<SseEvent> events = new ArrayList<>(parser.feed(wire));
        events.addAll(parser.finish());
        return events;
    }

    @Test
    void parsesBasicEventAndRoundTripsWire() {
        List<SseEvent> events = parseAll("event: message\ndata: hello\n\n");
        assertThat(events).containsExactly(new SseEvent("message", null, null, "hello"));
        assertThat(events.getFirst().toWire()).isEqualTo("event: message\ndata: hello\n\n");
    }

    @Test
    void joinsMultipleDataLinesAndKeepsBlankDataLine() {
        List<SseEvent> events = parseAll("data: a\ndata: b\n\ndata:\n\n");
        assertThat(events).extracting(SseEvent::data).containsExactly("a\nb", "");
    }

    @Test
    void ignoresCommentsAndUnknownFields() {
        List<SseEvent> events = parseAll(": keep-alive\nfoo: bar\n\ndata: x\nunknown: y\n\n");
        assertThat(events).containsExactly(new SseEvent(null, null, null, "x"));
    }

    @Test
    void parsesIdRetryAndFieldWithoutColon() {
        List<SseEvent> events = parseAll("id: 7\nretry: 1500\ndata\n\n");
        assertThat(events).containsExactly(new SseEvent(null, "7", 1500L, ""));
    }

    @Test
    void ignoresNulInIdAndInvalidRetry() {
        List<SseEvent> events = parseAll("id: bad\u0000id\nretry: 12x\ndata: x\n\n");
        assertThat(events).containsExactly(new SseEvent(null, null, null, "x"));
    }

    @Test
    void supportsCrLfCrAndBomAcrossOneByteChunks() {
        String wire = "\uFEFFdata: first\r\n\r\ndata: second\r\rdata: 你好\n\n";
        byte[] bytes = wire.getBytes(StandardCharsets.UTF_8);

        SseParser parser = new SseParser();
        List<SseEvent> events = new ArrayList<>();
        // Feed one byte at a time to split CR/LF and UTF-8 code points.
        for (byte b : bytes) {
            events.addAll(parser.feed(new byte[]{b}));
        }
        events.addAll(parser.finish());

        assertThat(events).extracting(SseEvent::data).containsExactly("first", "second", "你好");
    }

    @Test
    void discardsAnEventWithoutTerminatingBlankLineAtEof() {
        SseParser parser = new SseParser();
        List<SseEvent> events = new ArrayList<>(parser.feed("data: incomplete\n".getBytes(StandardCharsets.UTF_8)));
        events.addAll(parser.finish());
        assertThat(events).isEmpty();
    }

    @Test
    void dispatchesMultipleEventsInOneChunk() {
        List<SseEvent> events = parseAll("data: 1\n\ndata: 2\n\n");
        assertThat(events).extracting(SseEvent::data).containsExactly("1", "2");
    }

    @Test
    void enforcesLineAndEventLimits() {
        SseParser small = new SseParser(16, 16);
        assertThatThrownBy(() -> small.feed("data: 0123456789abcdef\n\n".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(SseLimitException.class);

        SseParser eventBound = new SseParser(1024, 8);
        assertThatThrownBy(() -> eventBound.feed("data: 123456789\n\n".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(SseLimitException.class);

        SseParser combinedEventBound = new SseParser(1024, 16);
        assertThatThrownBy(() -> combinedEventBound.feed(
                "event: 12345678\nid: 12345678\ndata: a\n\n".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(SseLimitException.class);
    }

    @Test
    void handlesInvalidUtf8SequencesWithoutThrowing() {
        byte[] invalidBytes = new byte[]{
                'd', 'a', 't', 'a', ':', ' ',
                (byte) 0xE4, (byte) 0xB8, // truncated 3-byte UTF-8 sequence
                (byte) 0xFF, (byte) 0xFE, // invalid UTF-8 bytes
                '\n', '\n',
                'd', 'a', 't', 'a', ':', ' ', 'o', 'k', '\n', '\n'
        };
        List<SseEvent> events = parseAll(invalidBytes);
        assertThat(events).hasSize(2);
        assertThat(events.getFirst().data()).contains("\uFFFD");
        assertThat(events.get(1).data()).isEqualTo("ok");
    }

    @Test
    void randomizedChunkSplitsAreEquivalentToWholeInput() {
        String wire = "event: a\nid: 1\ndata: alpha\n\n"
                + ": comment\n"
                + "data: 第一行\ndata: second\r\n\r\n"
                + "retry: 10\ndata:\n\n"
                + "data: [DONE]\n\n";
        byte[] bytes = wire.getBytes(StandardCharsets.UTF_8);
        List<SseEvent> expected = parseAll(bytes);
        java.util.Random random = new java.util.Random(20261219L);
        for (int round = 0; round < 200; round++) {
            SseParser parser = new SseParser();
            List<SseEvent> actual = new ArrayList<>();
            int offset = 0;
            while (offset < bytes.length) {
                int chunk = Math.min(bytes.length - offset, 1 + random.nextInt(17));
                actual.addAll(parser.feed(bytes, offset, chunk));
                offset += chunk;
            }
            actual.addAll(parser.finish());
            assertThat(actual).as("round %d", round).isEqualTo(expected);
        }
    }
}
