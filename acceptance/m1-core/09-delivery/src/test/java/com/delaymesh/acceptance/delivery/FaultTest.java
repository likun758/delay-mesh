// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Check 2: what happens when the storage fails, section 4.3. */
class FaultTest {
    private final Fixture f = new Fixture();

    @AfterEach
    void close() {
        f.close();
    }

    /** Fails the first calls of a method. */
    private static BiConsumer<String, Object[]> failing(
            String name, int times, Supplier<RuntimeException> failure) {
        AtomicInteger calls = new AtomicInteger();
        return (method, arguments) -> {
            if (method.equals(name) && calls.incrementAndGet() <= times) {
                throw failure.get();
            }
        };
    }

    static Stream<Arguments> failures() {
        Supplier<RuntimeException> unavailable =
                () -> new StorageUnavailableException("test", null);
        Supplier<RuntimeException> timeout = () -> new StorageTimeoutException("test", null);
        Supplier<RuntimeException> unexpected = () -> new IllegalStateException("test");
        return Stream.of(
                Arguments.of("unavailable", unavailable),
                Arguments.of("timeout", timeout),
                Arguments.of("unexpected", unexpected));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("failures")
    void readsAgainAfterAWhile(String name, Supplier<RuntimeException> failure) {
        f.before = failing("findState", 1, failure);
        long start = System.nanoTime();
        f.deliver("1-1", "a");
        assertFalse(f.engine.onDue(entry()), "is still known");
        f.waitFor("1-1", MessageStatus.DELIVERED);
        between(start, 1_000, 9_000);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("failures")
    void claimsAgainAfterAWhile(String name, Supplier<RuntimeException> failure) {
        AtomicInteger claims = new AtomicInteger();
        BiConsumer<String, Object[]> fail = failing("claim", 1, failure);
        f.before =
                (method, arguments) -> {
                    claims.addAndGet(method.equals("claim") ? 1 : 0);
                    fail.accept(method, arguments);
                };
        long start = System.nanoTime();
        f.deliver("1-1", "a");
        Waiting.until(5, () -> claims.get() == 1);
        // The permits are returned while it waits.
        Waiting.until(5, () -> f.engine.inflight() == 0);
        assertEquals(0, f.metrics.value(Gauge.DELIVERY_INFLIGHT, Sinks.TYPE));
        assertEquals(1, claims.get());
        assertFalse(f.engine.onDue(entry()), "is still known");
        f.waitFor("1-1", MessageStatus.DELIVERED);
        between(start, 1_000, 9_000);
        assertEquals(1, f.sinks.requests.size());
    }

    /** The message is claimed, but nobody knows. */
    @Test
    void aClaimWhoseResultIsLostIsNotDelivered() {
        f.after = failing("claim", 1, () -> new StorageTimeoutException("test", null));
        f.deliver("1-1", "a");
        f.waitFor("1-1", MessageStatus.DELIVERING);
        // It is forgotten after it has been read again.
        Waiting.until(10, () -> f.engine.onDue(entry()));
        f.waitUntilIdle();
        assertEquals(List.of(), f.sinks.requests);
    }

    /** It was cancelled after it had been read. */
    @Test
    void aMessageThatCannotBeClaimedIsForgotten() {
        f.before =
                (method, arguments) -> {
                    if (method.equals("claim")) {
                        f.storage.cancel(MessageRef.parse("1-1"), 1);
                    }
                };
        f.deliver("1-1", "a");
        f.waitFor("1-1", MessageStatus.CANCELLED);
        Waiting.until(5, () -> f.engine.onDue(entry()));
        f.waitUntilIdle();
        assertEquals(List.of(), f.sinks.requests);
    }

    /** What is certain is not confused with what is not. */
    @Test
    void aResultThatIsRejectedAfterACertainFailureIsNotScheduled() {
        f.sinks.behavior =
                request -> {
                    String attempt = f.state("1-1").attemptId();
                    assertTrue(f.storage.recover(MessageRef.parse("1-1"), attempt, 2));
                    return DeliveryResult.retryable("HTTP_503", null);
                };
        f.before = failing("complete", 1, () -> new StorageUnavailableException("test", null));
        f.deliver("1-1", "a");
        Waiting.until(5, () -> f.metrics.finished.equals(List.of("test:superseded:0")));
        f.waitUntilIdle();
        assertEquals(Map.of(), f.wheels.get("1").entries);
    }

    /** Neither what waits for the storage nor what waits to ask it again is delivered. */
    @Test
    void aLostTimeWheelIsNotReadAgain() {
        f.engine.onAcquired(Fixture.leadership("1", 1), SwitchReason.PLANNED);
        AtomicInteger claims = new AtomicInteger();
        f.before =
                (method, arguments) -> {
                    if (method.equals("claim")) {
                        claims.incrementAndGet();
                        throw new StorageUnavailableException("test", null);
                    }
                };
        f.deliver("1-1", "a");
        Waiting.until(5, () -> claims.get() == 1);
        Waiting.until(5, () -> f.engine.inflight() == 0);
        CountDownLatch end = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        f.before =
                (method, arguments) -> {
                    if (method.equals("findState")) {
                        reads.incrementAndGet();
                        Waiting.until(30, () -> end.getCount() == 0);
                    }
                };
        // There are 32 threads which read.
        for (int i = 2; i <= 101; i++) {
            f.deliver("1-" + i, "a");
        }
        Waiting.until(5, () -> reads.get() == 32);
        // The time wheel is told first, and removes itself.
        f.wheels.remove("1");
        f.engine.onLost("1", 1);
        end.countDown();
        Waiting.sleep(6_000);
        assertEquals(32, reads.get());
        assertEquals(List.of(), f.sinks.requests);
        assertTrue(f.engine.onDue(entry()), "is forgotten");
    }

    @Test
    void aFormerLeaderStops() {
        f.before = failing("claim", 1, () -> new StaleEpochException("1", 1, 2));
        f.deliver("1-1", "a");
        Waiting.until(5, () -> !f.wheels.fenced.isEmpty());
        assertEquals(List.of("1@1"), f.wheels.fenced);
        f.waitUntilIdle();
        assertEquals(List.of(), f.sinks.requests);
        assertEquals(MessageStatus.PENDING, f.state("1-1").status());
        Waiting.until(5, () -> f.engine.onDue(entry()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("failures")
    void repeatsTheResultEverySecond(String name, Supplier<RuntimeException> failure) {
        List<Object> outcomes = new java.util.concurrent.CopyOnWriteArrayList<>();
        BiConsumer<String, Object[]> fail = failing("complete", 2, failure);
        f.before =
                (method, arguments) -> {
                    if (method.equals("complete")) {
                        outcomes.add(arguments[0]);
                    }
                    fail.accept(method, arguments);
                };
        long start = System.nanoTime();
        f.deliver("1-1", "a");
        Waiting.until(5, () -> outcomes.size() == 1);
        Waiting.sleep(300);
        assertEquals(1, f.engine.inflight(), "the permits are held");
        f.waitFor("1-1", MessageStatus.DELIVERED);
        between(start, 2_000, 6_000);
        assertEquals(3, outcomes.size());
        assertEquals(1, outcomes.stream().distinct().count(), "the content is the same");
        assertEquals(1, f.sinks.requests.size());
        f.waitUntilIdle();
    }

    /** The first attempt was successful, so that the second one returns false. */
    @Test
    void aResultThatWasRecordedUnnoticedIsScheduled() {
        f.sinks.behavior = request -> DeliveryResult.retryable("HTTP_503", null);
        f.after = failing("complete", 1, () -> new StorageTimeoutException("test", null));
        f.deliver("1-1", "a");
        long next = Fixture.NOW + 30_000;
        Waiting.until(5, () -> Map.of("1-1", next).equals(f.wheels.get("1").entries));
        f.waitUntilIdle();
        assertEquals(List.of("test:retry:0"), f.metrics.finished);
    }

    @Test
    void givesUpWhenTheLeaseHasExpired() {
        AtomicInteger calls = new AtomicInteger();
        f.before =
                (method, arguments) -> {
                    if (method.equals("complete")) {
                        calls.incrementAndGet();
                        throw new StorageUnavailableException("test", null);
                    }
                };
        f.deliver("1-1", "a");
        Waiting.until(5, () -> calls.get() == 1);
        f.clock.advance(Duration.ofMillis(59_999));
        Waiting.until(3, () -> calls.get() >= 2);
        assertEquals(1, f.engine.inflight());
        f.clock.advance(Duration.ofMillis(1));
        Waiting.until(3, () -> f.engine.inflight() == 0);
        assertTrue(calls.get() <= 4);
        assertEquals(Map.of(), f.wheels.get("1").entries);
        Waiting.until(3, () -> f.metrics.finished.equals(List.of("test:superseded:0")));
    }

    @Test
    void theLeaseIsOneMinuteLongAndItsIdIsRandom() {
        Map<String, DeliveryLease> leases = new ConcurrentHashMap<>();
        f.before =
                (method, arguments) -> {
                    if (method.equals("claim")) {
                        DeliveryLease lease = (DeliveryLease) arguments[1];
                        leases.put(lease.attemptId(), lease);
                    }
                };
        for (int i = 1; i <= 100; i++) {
            f.deliver("1-" + i, "a");
        }
        Waiting.until(5, () -> f.metrics.finished.size() == 100);
        assertEquals(100, leases.size());
        leases.values().forEach(l -> assertEquals(Fixture.NOW + 60_000, l.leaseUntil()));
        // 128 bits take at least 22 characters.
        leases.keySet().forEach(id -> assertTrue(id.length() >= 22, id));
    }

    private static com.delaymesh.spi.storage.ScheduleEntry entry() {
        return new com.delaymesh.spi.storage.ScheduleEntry("1-1", Fixture.NOW);
    }

    private static void between(long start, long least, long most) {
        long millis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(millis >= least - 50 && millis <= most, "took " + millis + " ms");
    }
}
