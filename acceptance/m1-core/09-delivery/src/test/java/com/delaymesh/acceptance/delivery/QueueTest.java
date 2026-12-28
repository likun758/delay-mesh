// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Checks 3, 4, 6, 9 and 11: what is delivered at the same time, and in which order. */
class QueueTest {
    private static DeliveryResult after(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        return DeliveryResult.success();
    }

    @Test
    void aSlowDownstreamDoesNotDelayOthers() {
        CountDownLatch slow = new CountDownLatch(1);
        try (Fixture f = new Fixture()) {
            f.sinks.behavior("slow", request -> after(slow));
            for (int i = 1; i <= 1_000; i++) {
                f.deliver("1-" + i, "slow");
            }
            Waiting.until(10, () -> f.sinks.running("slow") == 200);
            for (int i = 1_001; i <= 2_000; i++) {
                f.deliver("1-" + i, "fast");
            }
            Waiting.until(5, () -> f.sinks.requests.size() == 1_200);
            Waiting.until(5, () -> f.engine.inflight() == 200);
            Waiting.until(5, () -> f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE) == 800);
            assertEquals(200, f.metrics.value(Gauge.DELIVERY_INFLIGHT, Sinks.TYPE));
            assertEquals(200, f.engine.inflight("1"));
            assertEquals(0, f.engine.inflight("2"));
            slow.countDown();
            Waiting.until(10, () -> f.sinks.requests.size() == 2_000);
            f.waitUntilIdle();
            assertEquals(200, f.sinks.most.get("slow"));
        }
    }

    @Test
    void aNodeDeliversOnlyAThousandAtOnce() {
        CountDownLatch end = new CountDownLatch(1);
        try (Fixture f = new Fixture()) {
            f.sinks.behavior = request -> after(end);
            for (int i = 1; i <= 1_500; i++) {
                f.deliver("1-" + i, "d" + i % 10);
            }
            Waiting.until(10, () -> f.sinks.mostTogether.get() == 1_000);
            Waiting.sleep(300);
            assertEquals(1_000, f.sinks.mostTogether.get());
            end.countDown();
            Waiting.until(10, () -> f.sinks.requests.size() == 1_500);
            f.waitUntilIdle();
            assertEquals(1_000, f.sinks.mostTogether.get());
        }
    }

    /** One with many messages gets no more than its turn, and each keeps its order. */
    @Test
    void downstreamsTakeTurns() {
        CountDownLatch end = new CountDownLatch(1);
        try (Fixture f = new Fixture(1, 10)) {
            f.sinks.behavior("first", request -> after(end));
            f.deliver("1-1", "first");
            Waiting.until(5, () -> f.sinks.running("first") == 1);
            List<String> expected = new ArrayList<>(List.of("1-1"));
            waiting(f, "1-10", "many", 1);
            waiting(f, "1-11", "many", 2);
            waiting(f, "1-12", "many", 3);
            waiting(f, "1-13", "many", 4);
            waiting(f, "1-20", "few", 5);
            waiting(f, "1-21", "few", 6);
            waiting(f, "1-30", "one", 7);
            end.countDown();
            Waiting.until(10, () -> f.sinks.requests.size() == 8);
            expected.addAll(List.of("1-10", "1-20", "1-30", "1-11", "1-21", "1-12", "1-13"));
            assertEquals(
                    expected, f.sinks.requests.stream().map(DeliveryRequest::messageId).toList());
        }
    }

    private static void waiting(Fixture f, String messageId, String downstream, int count) {
        f.deliver(messageId, downstream);
        Waiting.until(5, () -> f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE) == count);
    }

    @Test
    void aWaitingMessageCanBeCancelled() {
        CountDownLatch end = new CountDownLatch(1);
        try (Fixture f = new Fixture(10, 1)) {
            f.sinks.behavior = request -> after(end);
            f.deliver("1-1", "a");
            Waiting.until(5, () -> f.sinks.running("a") == 1);
            waiting(f, "1-2", "a", 1);
            assertEquals(MessageStatus.PENDING, f.state("1-2").status());
            CancelResult result = f.storage.cancel(MessageRef.parse("1-2"), 1);
            assertEquals(CancelResult.Type.CANCELLED, result.type());
            end.countDown();
            f.waitFor("1-1", MessageStatus.DELIVERED);
            f.waitUntilIdle();
            assertEquals(1, f.sinks.requests.size());
            assertEquals(MessageStatus.CANCELLED, f.state("1-2").status());
            assertEquals(0, f.state("1-2").retryCount());
        }
    }

    @Test
    void aMessageTriggeredManyTimesIsDeliveredOnce() throws InterruptedException {
        CountDownLatch end = new CountDownLatch(1);
        try (Fixture f = new Fixture()) {
            f.sinks.behavior = request -> after(end);
            ScheduleEntry entry = f.create("1-1", "a");
            AtomicInteger accepted = new AtomicInteger();
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Runnable trigger =
                        () -> {
                            if (f.engine.onDue(entry)) {
                                accepted.incrementAndGet();
                            }
                        };
                threads.add(Thread.ofVirtual().start(trigger));
            }
            for (Thread thread : threads) {
                thread.join();
            }
            assertEquals(1, accepted.get());
            Waiting.until(5, () -> f.sinks.running("a") == 1);
            assertFalse(f.engine.onDue(entry), "is being delivered");
            end.countDown();
            f.waitFor("1-1", MessageStatus.DELIVERED);
            f.waitUntilIdle();
            assertTrue(f.engine.onDue(entry), "the delivery has ended");
            Waiting.sleep(200);
            assertEquals(1, f.sinks.requests.size());
        }
    }

    @Test
    void aMessageThatIsNotDueYetIsScheduledAgain() {
        try (Fixture f = new Fixture()) {
            long at = Fixture.NOW + 5_000;
            f.create("1-1", Sinks.TYPE, "a", at);
            assertTrue(f.engine.onDue(new ScheduleEntry("1-1", Fixture.NOW)));
            Waiting.until(5, () -> Map.of("1-1", at).equals(f.wheels.get("1").entries));
            assertEquals(List.of(), f.sinks.requests);
            assertEquals(MessageStatus.PENDING, f.state("1-1").status());
            f.clock.advance(Duration.ofSeconds(5));
            f.wheels.get("1").trigger(at, f.engine);
            f.waitFor("1-1", MessageStatus.DELIVERED);
        }
    }

    /** The time wheel may trigger it while the delivery still schedules it. */
    @Test
    void aMessageThatIsScheduledAgainCanBeTriggeredAtOnce() {
        try (Fixture f = new Fixture()) {
            long at = Fixture.NOW + 5_000;
            List<Boolean> accepted = new CopyOnWriteArrayList<>();
            f.wheels.immediately =
                    entry -> {
                        f.wheels.immediately = null;
                        f.clock.advance(Duration.ofSeconds(5));
                        accepted.add(f.engine.onDue(entry));
                        return accepted.getFirst();
                    };
            f.create("1-1", Sinks.TYPE, "a", at);
            f.engine.onDue(new ScheduleEntry("1-1", Fixture.NOW));
            Waiting.until(5, () -> !accepted.isEmpty());
            assertEquals(List.of(true), accepted);
            f.waitFor("1-1", MessageStatus.DELIVERED);
        }
    }

    @Test
    void aMessageThatDoesNotExistIsIgnored() {
        try (Fixture f = new Fixture()) {
            ScheduleEntry entry = new ScheduleEntry("1-1", Fixture.NOW);
            assertTrue(f.engine.onDue(entry));
            Waiting.until(5, () -> f.engine.onDue(entry));
            f.deliver("1-2", "a");
            f.waitFor("1-2", MessageStatus.DELIVERED);
            assertEquals(1, f.sinks.requests.size());
        }
    }

    /** The notification is called by the thread of the timer. */
    @Test
    void theNotificationDoesNotWaitForTheStorage() {
        CountDownLatch end = new CountDownLatch(1);
        try (Fixture f = new Fixture()) {
            f.before = (method, arguments) -> after(end);
            ScheduleEntry entry = f.create("1-1", "a");
            long start = System.nanoTime();
            for (int i = 1; i <= 1_000; i++) {
                f.engine.onDue(new ScheduleEntry("1-" + i, Fixture.NOW));
            }
            Thread.currentThread().interrupt();
            assertTrue(f.engine.onDue(new ScheduleEntry("1-1001", Fixture.NOW)));
            assertTrue(Thread.interrupted());
            assertTrue(System.nanoTime() - start < 1_000_000_000L, "took more than a second");
            assertFalse(f.engine.onDue(entry));
            end.countDown();
        }
    }
}
