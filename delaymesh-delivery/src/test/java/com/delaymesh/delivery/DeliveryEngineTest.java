// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class DeliveryEngineTest {
    private final CountDownLatch end = new CountDownLatch(1);
    private final Fixture f = new Fixture(10, 1);

    @AfterEach
    void close() {
        end.countDown();
        f.close();
    }

    private DeliveryResult successAtTheEnd(DeliveryRequest request) {
        Await.latch(end);
        return DeliveryResult.success();
    }

    private void awaitStatus(String messageId, MessageStatus status) {
        Await.until(() -> f.state(messageId).status() == status);
    }

    private void awaitWaiting(long count) {
        Await.until(() -> f.metrics.value(Gauge.DELIVERY_WAITING) == count);
    }

    private ScheduleEntry due(String messageId) {
        return new ScheduleEntry(messageId, f.clock.millis());
    }

    @Test
    void deliversAMessageOnceThatIsTriggeredByManyThreads() {
        f.sink = this::successAtTheEnd;
        ScheduleEntry entry = f.create("1-1", "a", Duration.ZERO);
        long accepted =
                IntStream.range(0, 100).parallel().filter(i -> f.engine.onDue(entry)).count();
        assertEquals(1, accepted);
        Await.until(() -> f.engine.inflight("1") == 1);
        end.countDown();
        awaitStatus("1-1", MessageStatus.DELIVERED);
        Await.until(() -> f.engine.inflight() == 0);
        assertTrue(f.engine.onDue(entry), "has been forgotten");
        assertEquals(1, f.requests.size());
    }

    @Test
    void retriesAFailureAfterItsRegistrationHasEnded() {
        f.sink =
                request ->
                        request.attempt() == 1
                                ? DeliveryResult.retryable("HTTP_503", "busy")
                                : DeliveryResult.success();
        f.trigger("1-1", "a");
        long next = Fixture.NOW + Fixture.RETRY_MILLIS;
        Await.until(() -> Map.of("1-1", next).equals(f.timeWheels.scheduled("1")));
        assertEquals("HTTP_503: busy", f.state("1-1").lastError());
        f.clock.advance(Duration.ofMillis(Fixture.RETRY_MILLIS));
        assertTrue(f.engine.onDue(due("1-1")));
        awaitStatus("1-1", MessageStatus.DELIVERED);
        Await.until(() -> f.metrics.results.equals(List.of("retry", "delivered")));
    }

    @Test
    void schedulesAMessageAgainThatIsNotDueYet() {
        ScheduleEntry entry = f.create("1-1", "a", Duration.ofSeconds(5));
        assertTrue(f.engine.onDue(due("1-1")));
        Await.until(() -> Map.of("1-1", entry.nextAttemptAt()).equals(f.timeWheels.scheduled("1")));
        assertTrue(f.engine.onDue(due("1-1")), "is not known any more");
        assertEquals(List.of(), f.requests);
    }

    @Test
    void aWaitingMessageCanBeCancelled() {
        f.sink = this::successAtTheEnd;
        f.trigger("1-1", "a");
        Await.until(() -> f.engine.inflight() == 1);
        f.trigger("1-2", "a");
        awaitWaiting(1);
        f.storage.cancel(MessageRef.parse("1-2"), 1);
        end.countDown();
        awaitStatus("1-1", MessageStatus.DELIVERED);
        Await.until(() -> f.engine.onDue(due("1-2")));
        assertEquals(1, f.requests.size());
        assertEquals(0, f.state("1-2").attempt());
    }

    @ParameterizedTest
    @EnumSource(
            value = Operation.class,
            names = {"FIND_STATE", "CLAIM"})
    void continuesAfterAFailureOfTheStorage(Operation operation) {
        f.sink = this::successAtTheEnd;
        f.storage.failNext(operation, Fault.UNAVAILABLE, 1);
        f.trigger("1-1", "a");
        assertFalse(f.engine.onDue(due("1-1")), "is still known");
        end.countDown();
        // Not by asking the storage, because this could use up the failure.
        Await.until(() -> f.metrics.results.equals(List.of("delivered")));
        assertEquals(1, f.requests.size());
        assertEquals(1, f.state("1-1").attempt());
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void repeatsTheResult(Fault fault) {
        f.sink = request -> DeliveryResult.retryable("HTTP_503", null);
        f.storage.failNext(Operation.COMPLETE, fault, 1);
        f.trigger("1-1", "a");
        long next = Fixture.NOW + Fixture.RETRY_MILLIS;
        Await.until(() -> Map.of("1-1", next).equals(f.timeWheels.scheduled("1")));
        assertEquals(1, f.state("1-1").retryCount());
        Await.until(() -> f.metrics.results.equals(List.of("retry")));
    }

    @Test
    void givesUpTheResultWhenTheLeaseHasExpired() {
        CountDownLatch called = new CountDownLatch(1);
        f.sink =
                request -> {
                    called.countDown();
                    return DeliveryResult.success();
                };
        f.storage.failNext(Operation.COMPLETE, Fault.UNAVAILABLE, Integer.MAX_VALUE);
        f.trigger("1-1", "a");
        Await.latch(called);
        assertEquals(1, f.engine.inflight(), "keeps the permits");
        f.clock.advance(Duration.ofMinutes(1));
        Await.until(() -> f.metrics.results.equals(List.of("superseded")));
        Await.until(() -> f.engine.inflight() == 0);
    }

    @Test
    void stopsATimeWheelThatHasAnotherLeader() {
        f.storage.takeOver("1", 2);
        ScheduleEntry entry = f.create("1-1", "a", Duration.ZERO);
        assertTrue(f.engine.onDue(entry));
        Await.until(() -> f.timeWheels.find("1").isEmpty());
        Await.until(() -> f.engine.onDue(entry));
        assertEquals(MessageStatus.PENDING, f.state("1-1").status());
    }

    /** The sink is still working when the message is delivered for the second time. */
    @Test
    void anOldResultIsIgnoredAfterTheRecovery() {
        f.sink =
                request -> {
                    if (request.attempt() == 1) {
                        Await.latch(end);
                        return DeliveryResult.retryable("HTTP_503", null);
                    }
                    return DeliveryResult.success();
                };
        try (Fixture other = new Fixture(10, 2)) {
            other.sink = f.sink;
            other.trigger("1-1", "a");
            // Not only until it has its permits: the lease must begin before the time passes.
            Await.until(() -> other.requests.size() == 1);
            other.clock.advance(Duration.ofMinutes(1));
            Await.until(() -> other.timeWheels.scheduled("1").containsKey("1-1"));
            Await.until(() -> other.metrics.recovered.get() == 1);
            other.timeWheels.scheduled("1").clear();
            assertTrue(other.engine.onDue(new ScheduleEntry("1-1", other.clock.millis())));
            Await.until(() -> other.state("1-1").status() == MessageStatus.DELIVERED);
            end.countDown();
            Await.until(() -> other.metrics.results.equals(List.of("delivered", "superseded")));
            Await.until(() -> other.engine.inflight() == 0);
            assertEquals(Map.of(), other.timeWheels.scheduled("1"));
            assertEquals(2, other.state("1-1").attempt());
            assertEquals(0, other.state("1-1").retryCount());
        }
    }

    /** Another node has led the time wheel and recovered the message, but has not delivered it. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aDeliveryOfAnEarlierLeadershipDoesNotBlockItsMessage(boolean lost) {
        try (Fixture node = new Fixture(10, 2)) {
            node.sink =
                    request -> {
                        if (request.attempt() == 1) {
                            Await.latch(end);
                        }
                        return DeliveryResult.success();
                    };
            node.trigger("1-1", "a");
            Await.until(() -> node.requests.size() == 1);
            node.storage.takeOver("1", 2);
            assertTrue(
                    node.storage.recover(
                            MessageRef.parse("1-1"), node.state("1-1").attemptId(), 2));
            if (lost) {
                node.engine.onLost("1", 1);
            }
            node.lead("1", 3, SwitchReason.FAILOVER);

            assertTrue(node.engine.onDue(new ScheduleEntry("1-1", Fixture.NOW)));
            Await.until(() -> node.metrics.results.equals(List.of("delivered")));
            Await.until(() -> node.engine.inflight() == 1);
            end.countDown();
            Await.until(() -> node.metrics.results.equals(List.of("delivered", "superseded")));
            Await.until(() -> node.engine.inflight() == 0);
            assertEquals(MessageStatus.DELIVERED, node.state("1-1").status());
            assertEquals(2, node.state("1-1").attempt());
        }
    }

    /** The retry was recorded, but its lease expired before the storage could confirm this. */
    @Test
    void schedulesARetryWhoseResultRemainsUnknown() {
        f.sink =
                request -> {
                    f.clock.advance(Duration.ofMinutes(1));
                    return DeliveryResult.retryable("HTTP_503", null);
                };
        f.storage.failNext(Operation.COMPLETE, Fault.TIMEOUT_APPLIED, 1);
        f.trigger("1-1", "a");
        long next = Fixture.NOW + 60_000 + Fixture.RETRY_MILLIS;
        Await.until(() -> Map.of("1-1", next).equals(f.timeWheels.scheduled("1")));
        assertEquals(next, f.state("1-1").nextAttemptAt());
        assertEquals(List.of("superseded"), f.metrics.results);
    }

    @Test
    void losingATimeWheelRemovesItsWaitingMessages() {
        f.lead("2", 5, SwitchReason.PLANNED);
        f.sink = this::successAtTheEnd;
        f.trigger("2-1", "a");
        Await.until(() -> f.engine.inflight("2") == 1);
        f.trigger("2-2", "a");
        f.trigger("1-1", "a");
        awaitWaiting(2);
        f.engine.onLost("2", 4);
        assertEquals(2, f.metrics.value(Gauge.DELIVERY_WAITING), "an earlier epoch");
        f.engine.onLost("2", 5);
        assertEquals(1, f.metrics.value(Gauge.DELIVERY_WAITING));
        assertFalse(f.engine.onDue(due("2-1")), "is still being delivered");
        end.countDown();
        awaitStatus("2-1", MessageStatus.DELIVERED);
        awaitStatus("1-1", MessageStatus.DELIVERED);
        assertEquals(MessageStatus.PENDING, f.state("2-2").status());
        assertTrue(f.engine.onDue(due("2-2")), "has been forgotten");
    }

    @Test
    void closingWaitsForTheDeliveriesThatHaveStarted() throws InterruptedException {
        AtomicInteger interruptions = new AtomicInteger();
        f.sink =
                request -> {
                    try {
                        end.await();
                    } catch (InterruptedException e) {
                        interruptions.incrementAndGet();
                    }
                    return DeliveryResult.success();
                };
        f.trigger("1-1", "a");
        Await.until(() -> f.engine.inflight() == 1);
        f.trigger("1-2", "a");
        awaitWaiting(1);

        Thread closing = Thread.ofPlatform().start(f.engine::close);
        // Another message each time, because a second notification is refused in any case.
        AtomicInteger late = new AtomicInteger(1_000);
        Await.until(() -> !f.engine.onDue(due("1-" + late.incrementAndGet())));
        awaitWaiting(0);
        assertFalse(f.engine.awaitIdle(Duration.ofMillis(1)));
        assertTrue(closing.isAlive());
        end.countDown();
        closing.join();
        assertEquals(MessageStatus.DELIVERED, f.state("1-1").status());
        assertEquals(MessageStatus.PENDING, f.state("1-2").status());
        assertEquals(0, interruptions.get());
        assertEquals(Map.of(), f.metrics.gauges);

        f.engine.onLost("1", 1);
        assertThrows(
                IllegalStateException.class,
                () -> f.engine.onAcquired(Fixture.leadership("1", 2), SwitchReason.PLANNED));
    }

    @Test
    void anInterruptEndsTheWaitingOfTheStop() throws InterruptedException {
        f.sink = this::successAtTheEnd;
        f.trigger("1-1", "a");
        Await.until(() -> f.engine.inflight() == 1);
        Thread closing = Thread.ofPlatform().start(f.engine::close);
        closing.interrupt();
        closing.join();
        assertEquals(1, f.engine.inflight());
        end.countDown();
        awaitStatus("1-1", MessageStatus.DELIVERED);
    }

    @Test
    void checksTheLimits() {
        assertThrows(IllegalArgumentException.class, () -> new Fixture(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new Fixture(1, 0));
        assertThrows(IllegalArgumentException.class, () -> new Fixture(100_001, 1));
    }
}
