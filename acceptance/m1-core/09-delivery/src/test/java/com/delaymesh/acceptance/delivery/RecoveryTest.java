// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 7, 10 and 12: interrupted deliveries, and a node that stops. */
class RecoveryTest {
    private final CountDownLatch end = new CountDownLatch(1);
    private final Fixture f = new Fixture(10, 1);

    @AfterEach
    void close() {
        end.countDown();
        f.close();
    }

    private DeliveryResult afterTheEnd(DeliveryResult result) {
        try {
            assertTrue(end.await(60, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        return result;
    }

    /** A delivery that another process has started and not finished. */
    private void interrupted(String messageId, long epoch) {
        f.create(messageId, "a");
        DeliveryLease lease = new DeliveryLease("other-" + messageId, f.clock.millis() + 60_000);
        assertTrue(f.storage.claim(MessageRef.parse(messageId), lease, epoch).isPresent());
    }

    /** The old delivery is still running while the message is delivered again. */
    @Test
    void anExpiredLeaseIsRecovered() {
        f.sinks.behavior("a", request -> afterTheEnd(DeliveryResult.retryable("HTTP_503", null)));
        f.deliver("1-1", "a");
        Waiting.until(5, () -> f.sinks.running("a") == 1);
        f.clock.advance(Duration.ofSeconds(60));
        long now = f.clock.millis();
        Waiting.until(8, () -> Map.of("1-1", now).equals(f.wheels.get("1").entries));
        assertEquals(MessageStatus.PENDING, f.state("1-1").status());
        assertEquals(1, f.metrics.recovered.get());
        assertEquals(1, f.engine.inflight());

        f.wheels.get("1").trigger(now, f.engine);
        assertEquals(Map.of(), f.wheels.get("1").entries, "is accepted again");
        Waiting.until(5, () -> f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE) == 1);
        CountDownLatch second = new CountDownLatch(1);
        f.sinks.behavior(
                "a",
                request -> {
                    Waiting.until(10, () -> second.getCount() == 0);
                    return DeliveryResult.success();
                });
        end.countDown();
        Waiting.until(5, () -> f.sinks.requests.size() == 2);
        assertFalse(
                f.engine.onDue(new ScheduleEntry("1-1", now)), "the end of the old one forgot it");
        second.countDown();
        f.waitFor("1-1", MessageStatus.DELIVERED);
        f.waitUntilIdle();
        assertEquals(2, f.sinks.requests.size());
        assertEquals(2, f.sinks.requests.get(1).attempt());
        assertEquals(0, f.state("1-1").retryCount());
        assertEquals(Map.of(), f.wheels.get("1").entries, "the old result was rejected");
    }

    @Test
    void recoversAllExpiredLeasesOfAllTimeWheels() {
        f.lead("2", 1);
        for (int i = 1; i <= 250; i++) {
            interrupted("1-" + i, 1);
        }
        interrupted("2-1", 1);
        f.before =
                (method, arguments) -> {
                    if (method.equals("findInterrupted") && arguments[0].equals("1")) {
                        throw new StorageUnavailableException("test", null);
                    }
                };
        f.clock.advance(Duration.ofSeconds(60));
        Waiting.until(8, () -> f.wheels.get("2").entries.size() == 1);
        assertEquals(0, f.wheels.get("1").entries.size());
        f.before = (method, arguments) -> {};
        Waiting.until(8, () -> f.wheels.get("1").entries.size() > 0);
        // Not a hundred each five seconds.
        Waiting.until(2, () -> f.wheels.get("1").entries.size() == 250);
        Waiting.until(2, () -> f.metrics.recovered.get() == 251);
    }

    private void loseTheResult(Set<String> messages, RuntimeException failure) {
        f.after =
                (method, arguments) -> {
                    if (method.equals("recover")
                            && messages.contains(((MessageRef) arguments[0]).messageId())) {
                        throw failure;
                    }
                };
    }

    /** It is pending now, so that nobody would find it anymore. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aMessageThatMayBeRecoveredIsScheduled(boolean timeout) {
        // The sink still works on the first one.
        f.sinks.behavior("a", request -> afterTheEnd(DeliveryResult.success()));
        f.deliver("1-1", "a");
        Waiting.until(5, () -> f.sinks.running("a") == 1);
        interrupted("1-2", 1);
        interrupted("1-3", 1);
        loseTheResult(
                Set.of("1-1", "1-2"),
                timeout
                        ? new StorageTimeoutException("test", null)
                        : new IllegalStateException("test"));
        f.clock.advance(Duration.ofSeconds(60));
        Waiting.until(8, () -> f.wheels.get("1").entries.size() == 3);
        Waiting.until(2, () -> f.metrics.recovered.get() == 1);
        assertTrue(f.engine.onDue(new ScheduleEntry("1-1", f.clock.millis())), "is still known");
    }

    @Test
    void aTakeoverIsRepeatedIfAMessageMayNotBeRecovered() {
        interrupted("1-1", 1);
        interrupted("1-2", 1);
        loseTheResult(Set.of("1-1"), new StorageTimeoutException("test", null));
        assertThrows(RuntimeException.class, () -> f.acquire("1", 2, SwitchReason.FAILOVER));
        assertEquals(2, f.wheels.get("1").entries.size());
        f.engine.onAcquired(Fixture.leadership("1", 2), SwitchReason.FAILOVER);
        assertEquals(MessageStatus.PENDING, f.state("1-1").status());
    }

    /** Neither when somebody else was faster, nor when nobody knows the result. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void doesNotRepeatWhatItCannotRecover(boolean certain) {
        for (int i = 1; i <= 100; i++) {
            interrupted("1-" + i, 1);
        }
        AtomicInteger searches = new AtomicInteger();
        f.before =
                (method, arguments) -> {
                    if (method.equals("findInterrupted")) {
                        searches.incrementAndGet();
                    }
                    if (method.equals("recover")) {
                        if (!certain) {
                            throw new IllegalStateException("test");
                        }
                        arguments[1] = "unknown";
                    }
                };
        f.clock.advance(Duration.ofSeconds(60));
        Waiting.sleep(11_000);
        assertTrue(searches.get() >= 1 && searches.get() <= 3, searches + " searches");
        assertEquals(0, f.metrics.recovered.get());
    }

    @Test
    void aFormerLeaderDoesNotRecover() {
        interrupted("1-1", 1);
        f.before =
                (method, arguments) -> {
                    if (method.equals("recover")) {
                        throw new StaleEpochException("1", 1, 2);
                    }
                };
        f.clock.advance(Duration.ofSeconds(60));
        Waiting.until(8, () -> f.wheels.fenced.equals(List.of("1@1")));
    }

    @Test
    void aFailoverRecoversAtOnce() {
        for (int i = 1; i <= 101; i++) {
            interrupted("1-" + i, 1);
        }
        f.acquire("1", 2, SwitchReason.FAILOVER);
        assertEquals(101, f.wheels.get("1").entries.size());
        assertEquals(Fixture.NOW, f.wheels.get("1").entries.get("1-1"));
        assertEquals(101, f.metrics.recovered.get());
        assertEquals(MessageStatus.PENDING, f.state("1-1").status());
    }

    /** Each command can take a second, and there can be a hundred of them. */
    @Test
    void aTakeoverDoesNotWaitForEveryMessage() {
        for (int i = 1; i <= 30; i++) {
            interrupted("1-" + i, 1);
        }
        f.before =
                (method, arguments) -> {
                    if (method.equals("recover")) {
                        Waiting.sleep(1_000);
                        throw new StorageTimeoutException("test", null);
                    }
                };
        long start = System.nanoTime();
        assertThrows(RuntimeException.class, () -> f.acquire("1", 2, SwitchReason.FAILOVER));
        long seconds = (System.nanoTime() - start) / 1_000_000_000;
        assertTrue(seconds >= 4 && seconds <= 12, seconds + " s");
    }

    /** The former Leader has stopped properly, so its deliveries may still succeed. */
    @Test
    void aPlannedSwitchLeavesRunningDeliveriesAlone() {
        interrupted("1-1", 1);
        f.acquire("1", 2, SwitchReason.PLANNED);
        Waiting.sleep(5_500);
        assertEquals(MessageStatus.DELIVERING, f.state("1-1").status());
        f.clock.advance(Duration.ofSeconds(60));
        Waiting.until(8, () -> f.wheels.get("1").entries.size() == 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"findInterrupted", "recover"})
    void aTakeoverThatCannotRecoverFails(String step) {
        interrupted("1-1", 1);
        interrupted("1-2", 1);
        AtomicInteger calls = new AtomicInteger();
        f.before =
                (method, arguments) -> {
                    if (method.equals(step)) {
                        calls.incrementAndGet();
                        throw new StorageUnavailableException("test", null);
                    }
                };
        assertThrows(RuntimeException.class, () -> f.acquire("1", 2, SwitchReason.FAILOVER));
        assertEquals(1, calls.get(), "the others would fail as well");
        assertEquals(Map.of(), f.wheels.get("1").entries);
        f.before = (method, arguments) -> {};
        f.acquire("1", 2, SwitchReason.FAILOVER);
        assertEquals(2, f.wheels.get("1").entries.size());
    }

    @Test
    void aLostTimeWheelIsNotDeliveredAnymore() {
        f.acquire("1", 2, SwitchReason.FAILOVER);
        f.acquire("2", 2, SwitchReason.FAILOVER);
        f.sinks.behavior = request -> afterTheEnd(DeliveryResult.success());
        f.deliver("1-1", "a");
        Waiting.until(5, () -> f.engine.inflight("1") == 1);
        f.deliver("1-2", "a");
        f.deliver("2-1", "a");
        Waiting.until(5, () -> f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE) == 2);

        f.engine.onLost("1", 1);
        assertEquals(2, f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE), "an old epoch");
        f.engine.onLost("1", 2);
        assertEquals(1, f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE));
        assertEquals(1, f.engine.inflight("1"), "does not wait");
        end.countDown();
        f.waitFor("1-1", MessageStatus.DELIVERED);
        f.waitFor("2-1", MessageStatus.DELIVERED);
        f.waitUntilIdle();
        assertEquals(MessageStatus.PENDING, f.state("1-2").status());

        // This node can become the Leader again.
        f.acquire("1", 3, SwitchReason.PLANNED);
        assertTrue(f.engine.onDue(new ScheduleEntry("1-2", Fixture.NOW)));
        f.waitFor("1-2", MessageStatus.DELIVERED);
    }

    /** It was removed between the notification and the claim. */
    @Test
    void aMissingTimeWheelIsNotClaimed() {
        f.before =
                (method, arguments) -> {
                    if (method.equals("findState")) {
                        f.wheels.remove("1");
                    }
                };
        f.deliver("1-1", "a");
        Waiting.until(5, () -> f.wheels.get("1") == null);
        Waiting.sleep(300);
        f.waitUntilIdle();
        assertEquals(MessageStatus.PENDING, f.state("1-1").status());
        assertEquals(List.of(), f.sinks.requests);
    }

    @Test
    void closingWaitsForRunningDeliveries() throws InterruptedException {
        AtomicInteger interruptions = new AtomicInteger();
        f.sinks.behavior =
                request -> {
                    try {
                        assertTrue(end.await(60, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        interruptions.incrementAndGet();
                    }
                    return DeliveryResult.success();
                };
        f.deliver("1-1", "a");
        Waiting.until(5, () -> f.sinks.running("a") == 1);
        f.deliver("1-2", "a");
        Waiting.until(5, () -> f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE) == 1);
        assertFalse(f.engine.awaitIdle(Duration.ofMillis(100)));

        Thread closing = Thread.ofPlatform().start(f.engine::close);
        // A new message each time, because the same one would be rejected as a duplicate.
        AtomicInteger next = new AtomicInteger(3);
        Waiting.until(5, () -> !f.engine.onDue(f.create("1-" + next.getAndIncrement(), "a")));
        Waiting.sleep(1_000);
        assertTrue(closing.isAlive(), "does not wait");
        assertEquals(MessageStatus.DELIVERING, f.state("1-1").status());
        end.countDown();
        assertTrue(closing.join(Duration.ofSeconds(5)));
        assertEquals(MessageStatus.DELIVERED, f.state("1-1").status());
        assertEquals(MessageStatus.PENDING, f.state("1-2").status());
        assertEquals(0, interruptions.get());
        assertEquals(1, f.sinks.requests.size());
        assertTrue(f.engine.awaitIdle(Duration.ZERO));
        assertEquals(Map.of(), f.metrics.gauges);

        f.engine.close();
        f.engine.onLost("1", 9);
        assertThrows(
                IllegalStateException.class,
                () -> f.engine.onAcquired(Fixture.leadership("1", 9), SwitchReason.FAILOVER));
    }

    /** Another node has led the time wheel and recovered the message, but has not delivered it. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aDeliveryOfAnEarlierLeadershipDoesNotBlockItsMessage(boolean lost) {
        try (Fixture node = new Fixture(10, 2)) {
            node.sinks.behavior =
                    request ->
                            request.attempt() == 1
                                    ? afterTheEnd(DeliveryResult.success())
                                    : DeliveryResult.success();
            node.deliver("1-1", "a");
            Waiting.until(5, () -> node.sinks.running("a") == 1);
            node.storage.takeOver("1", 2);
            assertTrue(
                    node.storage.recover(
                            MessageRef.parse("1-1"), node.state("1-1").attemptId(), 2));
            if (lost) {
                node.engine.onLost("1", 1);
            }
            node.acquire("1", 3, SwitchReason.FAILOVER);

            assertTrue(node.engine.onDue(new ScheduleEntry("1-1", node.clock.millis())));
            node.waitFor("1-1", MessageStatus.DELIVERED);
            assertEquals(1, node.sinks.running("a"));
            end.countDown();
            node.waitUntilIdle();
            assertEquals(2, node.state("1-1").attempt());
            assertEquals(2, node.sinks.requests.size());
        }
    }

    @Test
    void closingGivesUpAfterHalfAMinute() {
        f.sinks.behavior = request -> afterTheEnd(DeliveryResult.success());
        f.deliver("1-1", "a");
        Waiting.until(5, () -> f.sinks.running("a") == 1);
        long start = System.nanoTime();
        f.engine.close();
        long seconds = (System.nanoTime() - start) / 1_000_000_000;
        assertTrue(seconds >= 29 && seconds <= 32, seconds + " s");
        assertEquals(1, f.engine.inflight());
    }
}
