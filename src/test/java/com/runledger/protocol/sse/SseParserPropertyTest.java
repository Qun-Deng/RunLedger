package com.runledger.protocol.sse;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/** C9 property/fuzz: SSE framing is invariant under arbitrary byte chunking. */
class SseParserPropertyTest {

    @Property(tries = 150)
    void arbitraryByteChunkingPreservesTheEventSequence(@ForAll @IntRange(min = 0, max = 1_000_000) int seed) {
        Random random = new Random(seed);
        String wire = randomWire(random);
        byte[] bytes = wire.getBytes(StandardCharsets.UTF_8);

        List<SseEvent> expected = parseWhole(bytes);
        List<SseEvent> actual = parseByRandomChunks(bytes, random);

        assertThat(actual)
                .as("seed=%d wire=%s", seed, wire.replace("\r", "\\r"))
                .isEqualTo(expected);
    }

    private static List<SseEvent> parseWhole(byte[] bytes) {
        SseParser parser = new SseParser();
        List<SseEvent> events = new ArrayList<>(parser.feed(bytes));
        events.addAll(parser.finish());
        return events;
    }

    private static List<SseEvent> parseByRandomChunks(byte[] bytes, Random random) {
        SseParser parser = new SseParser();
        List<SseEvent> events = new ArrayList<>();
        int offset = 0;
        while (offset < bytes.length) {
            int chunk = Math.min(bytes.length - offset, 1 + random.nextInt(23));
            events.addAll(parser.feed(bytes, offset, chunk));
            offset += chunk;
        }
        events.addAll(parser.finish());
        return events;
    }

    private static String randomWire(Random random) {
        String[] values = {
                "", "hello", "你好", "emoji 😀", "line1\nline2", "a:b", " lead space",
                "{\"choices\":[]}", "[DONE]"
        };
        String[] events = {"", "message", "error"};
        String[] lineEndings = {"\n", "\r\n", "\r"};
        StringBuilder wire = new StringBuilder();
        int count = 1 + random.nextInt(6);
        for (int i = 0; i < count; i++) {
            if (random.nextInt(4) == 0) {
                wire.append(": comment ").append(random.nextInt(100)).append(lineEndings[random.nextInt(3)]);
            }
            if (random.nextBoolean()) {
                wire.append("event: ").append(events[random.nextInt(events.length)]).append(lineEndings[random.nextInt(3)]);
            }
            if (random.nextInt(3) == 0) {
                wire.append("id: ").append(random.nextInt(1000)).append(lineEndings[random.nextInt(3)]);
            }
            if (random.nextInt(3) == 0) {
                wire.append("retry: ").append(random.nextInt(10_000)).append(lineEndings[random.nextInt(3)]);
            }
            String value = values[random.nextInt(values.length)];
            String[] lines = value.split("\n", -1);
            for (String line : lines) {
                wire.append("data: ").append(line).append(lineEndings[random.nextInt(3)]);
            }
            if (random.nextInt(5) == 0) {
                wire.append("data:").append(lineEndings[random.nextInt(3)]);
            }
            // occasionally omit the blank separator for the last event
            if (i < count - 1 || random.nextInt(4) != 0) {
                wire.append(lineEndings[random.nextInt(3)]);
            }
        }
        return wire.toString();
    }
}
