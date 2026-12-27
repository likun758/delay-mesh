// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Router;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.spi.MessageRef;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Checks 9 and 10: hash ring, snowflakes and fingerprints, sections 6.2 to 6.4. */
class RoutingTest {
    private static final long FIRST_ID = 7_312_094_817_263_616L;
    private static final long EPOCH = 1_767_225_600_000L;

    private final Fixture f = new Fixture();
    private final Router router = f.router.router();

    @AfterEach
    void close() {
        f.close();
    }

    private void ring(long version, int count) {
        f.view.setRing(
                new HashRing(
                        version,
                        IntStream.rangeClosed(1, count).mapToObj(Integer::toString).toList()));
    }

    private String select(long snowflake) {
        return router.select(snowflake, Set.of()).orElseThrow();
    }

    private static LongStream ids() {
        return LongStream.range(0, 200_000).map(i -> FIRST_ID + i * 4_096);
    }

    @Test
    void selectsTheDocumentedTimeWheel() {
        ring(1, 12);
        assertEquals("10", select(FIRST_ID));
    }

    @Test
    void theMessagesAreDistributedEvenly() {
        ring(1, 12);
        Map<String, Integer> counts = new TreeMap<>();
        ids().forEach(id -> counts.merge(select(id), 1, Integer::sum));
        assertEquals(12, counts.size());
        int max = counts.values().stream().mapToInt(Integer::intValue).max().orElseThrow();
        assertTrue(max <= 200_000 / 12 * 1.15, counts::toString);
    }

    @Test
    void aNewTimeWheelOnlyTakesMessagesFromTheOthers() {
        ring(1, 12);
        List<String> before = ids().limit(20_000).mapToObj(this::select).toList();
        ring(2, 13);
        List<String> after = ids().limit(20_000).mapToObj(this::select).toList();
        int moved = 0;
        for (int i = 0; i < before.size(); i++) {
            if (!before.get(i).equals(after.get(i))) {
                assertEquals("13", after.get(i));
                moved++;
            }
        }
        assertTrue(moved > 500, "moved " + moved);
    }

    @Test
    void continuesAlongTheRing() {
        ring(1, 4);
        Set<String> excluded = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            assertTrue(excluded.add(router.select(FIRST_ID, excluded).orElseThrow()));
        }
        assertEquals(Optional.empty(), router.select(FIRST_ID, excluded));
        // The successors of a time wheel are spread over all others.
        Set<String> successors = new HashSet<>();
        ids().limit(1_000)
                .filter(id -> select(id).equals("1"))
                .forEach(id -> successors.add(router.select(id, Set.of("1")).orElseThrow()));
        assertEquals(Set.of("2", "3", "4"), successors);
        f.view.setRing(new HashRing(9, List.of()));
        assertEquals(Optional.empty(), router.select(FIRST_ID, Set.of()));
    }

    @Test
    void readsTheTimeWheelFromTheId() {
        assertEquals(MessageRef.of("12", FIRST_ID), router.resolve("12-" + FIRST_ID));
        assertThrows(IllegalArgumentException.class, () -> router.resolve("12"));
    }

    private long submitted() {
        String id = f.submit().messageId();
        return Long.parseLong(id.substring(id.indexOf('-') + 1));
    }

    @Test
    void snowflakesHaveTheDocumentedFormat() {
        f.remote(1);
        long time = Fixture.NOW - EPOCH;
        assertEquals(time << 22 | 7L << 12, submitted());
        assertEquals(time << 22 | 7L << 12 | 1, submitted());
        f.clock.advance(Duration.ofMillis(1));
        assertEquals(time + 1 << 22 | 7L << 12, submitted());
        f.view.setLocalNode(Fixture.node("node-1", 1_023));
        f.clock.advance(Duration.ofMillis(1));
        assertEquals(time + 2 << 22 | 1_023L << 12, submitted());
        f.view.setLocalNode(null);
        Fixture.fails(ErrorCode.NODE_NOT_READY, f::submit);
    }

    @Test
    void waitsForTheNextMillisecondIfTheSequenceIsUsedUp() {
        f.remote(1);
        Set<Long> ids = new HashSet<>();
        for (int i = 0; i < 4_096; i++) {
            assertTrue(ids.add(submitted()));
        }
        CompletableFuture<Long> next = CompletableFuture.supplyAsync(this::submitted);
        Waiting.sleep(200);
        assertFalse(next.isDone());
        f.clock.advance(Duration.ofMillis(1));
        assertEquals(Fixture.NOW + 1 - EPOCH, next.orTimeout(5, SECONDS).join() >> 22);
    }

    @Test
    void waitsForAClockThatHasGoneBackALittle() {
        f.remote(1);
        long last = submitted();
        f.clock.advance(Duration.ofMillis(-500));
        CompletableFuture<Long> next = CompletableFuture.supplyAsync(this::submitted);
        Waiting.sleep(1_000);
        assertFalse(next.isDone(), "used the real time instead of the clock");
        f.clock.advance(Duration.ofMillis(501));
        assertTrue(next.orTimeout(5, SECONDS).join() > last);
    }

    @Test
    void rejectsRequestsAfterTheClockHasGoneBackFar() {
        f.remote(1);
        long last = submitted();
        f.clock.advance(Duration.ofSeconds(-5));
        Fixture.fails(ErrorCode.NODE_NOT_READY, f::submit);
        Fixture.fails(ErrorCode.NODE_NOT_READY, () -> f.submit("key"));
        f.clock.advance(Duration.ofMillis(5_001));
        assertTrue(submitted() > last);
    }

    /** The third example of section 6.4. */
    static final String NUMBERS_AND_ESCAPES =
            "e91ea242d9a7beef4e8e9076f6da440528081529add9b736684871e38a9aabe3";

    static final String NUMBERS_AND_ESCAPES_CONFIG =
            "{\"text\":\"\\u001f\\/\\ud83d\\ude00\",\"ratio\":1e2,\"mode\":\"fine\"}";

    private String fingerprint(SubmitRequest request) {
        f.submit(request);
        return f.storage
                .findIdempotency(Fixture.sha256(request.idempotencyKey()))
                .orElseThrow()
                .fingerprint();
    }

    @Test
    void fingerprintsHaveTheDocumentedValues() {
        f.remote(1);
        assertEquals(
                "a9656a080b3182e4f28877fdef6687cecbbf1eb39ff6bfbc8efdbda841cfbd5b",
                fingerprint(
                        new SubmitRequest(
                                null,
                                30L,
                                "test",
                                "{\"destination\": \"a\", \"fail_times\": 1}",
                                "hello".getBytes(StandardCharsets.UTF_8),
                                null,
                                "1",
                                null)));
        assertEquals(
                NUMBERS_AND_ESCAPES,
                fingerprint(
                        new SubmitRequest(
                                null,
                                600L,
                                "picky-sink",
                                NUMBERS_AND_ESCAPES_CONFIG,
                                new byte[0],
                                null,
                                "3",
                                null)));
        assertEquals(
                "{\"mode\":\"fine\",\"ratio\":1E+2,\"text\":\"\\u001F/😀\"}",
                f.clients.creates.getLast().command().sinkConfig());
        try (Fixture other = new Fixture().remote(1)) {
            other.clock.advance(Duration.ofDays(-1));
            other.submit(
                    new SubmitRequest(
                            1_798_000_000_000L,
                            null,
                            "test",
                            "{\"b\":{\"y\":\"\\u00e9\\n\",\"x\":1.50},\"a\":[2,1]}",
                            new byte[0],
                            "订单",
                            "2",
                            null));
            assertEquals(
                    "23db743e4dc63362a2e3bcaf2d726ff4f62a6520005dddbf5992b164bb914adc",
                    other.storage.findIdempotency(Fixture.sha256("2")).orElseThrow().fingerprint());
            assertEquals(
                    "{\"a\":[2,1],\"b\":{\"x\":1.50,\"y\":\"é\\n\"}}",
                    other.clients.creates.getFirst().command().sinkConfig());
        }
    }

    @Test
    void theSameConfigurationMayBeWrittenDifferently() {
        f.remote(1);
        String first = "{\"destination\":\"a\",\"x\":{\"p\":1,\"q\":[1,2]}}";
        submitWith(first);
        submitWith(" { \"x\" : {\"q\":[1, 2],\"p\":1}, \"destination\":\"\\u0061\"}\n");
        for (String other :
                List.of(
                        "{\"destination\":\"a\",\"x\":{\"p\":1,\"q\":[2,1]}}",
                        "{\"destination\":\"a\",\"x\":{\"p\":\"1\",\"q\":[1,2]}}",
                        "{\"destination\":\"a\",\"x\":{\"p\":1,\"q\":[1,2],\"r\":null}}")) {
            Fixture.fails(ErrorCode.IDEMPOTENCY_KEY_REUSED, () -> submitWith(other));
        }
    }

    private void submitWith(String config) {
        f.submit(new SubmitRequest(null, 60L, "test", config, new byte[0], null, "same", null));
    }

    /** Three attempts of three seconds would take too long. */
    @Test
    void answersWithinTenSeconds() {
        f.remote(5);
        f.clients.onCreate =
                (node, command) -> {
                    Waiting.sleep(3_050);
                    throw Rejections.notReached();
                };
        long start = System.nanoTime();
        Fixture.fails(ErrorCode.LEADER_UNAVAILABLE, f::submit);
        assertTrue(System.nanoTime() - start < 9_500_000_000L, "took too long");
        assertEquals(2, f.clients.creates.size());
    }
}
