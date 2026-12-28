// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StorageTimeoutException;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Check 8: whatever goes wrong, everything is delivered in the end and nothing stays behind. */
class StressTest {
    private static final int MESSAGES = 100_000;

    @Test
    @Timeout(value = 5, unit = java.util.concurrent.TimeUnit.MINUTES)
    void nothingIsLostAndNothingStaysBehind() {
        try (Fixture f = new Fixture(200, 50)) {
            f.before = (method, arguments) -> fail(0.002);
            f.after = (method, arguments) -> fail(0.002);
            f.sinks.behavior =
                    request ->
                            switch (ThreadLocalRandom.current().nextInt(20)) {
                                case 0 -> DeliveryResult.retryable("HTTP_503", null);
                                case 1 -> throw new IllegalStateException("test");
                                case 2 -> null;
                                default -> DeliveryResult.success();
                            };
            var wheel = f.wheels.get("1");
            for (int i = 1; i <= MESSAGES; i++) {
                // Many different ones, each of which gets a queue.
                f.create("1-" + i, "d" + i % 5_000);
                wheel.entries.put("1-" + i, Fixture.NOW);
            }
            long end = System.nanoTime() + Duration.ofMinutes(4).toNanos();
            while (f.storage.stat("1").pending() + f.storage.stat("1").inflight() > 0) {
                assertTrue(System.nanoTime() < end, () -> "left: " + f.storage.stat("1"));
                wheel.trigger(f.clock.millis(), f.engine);
                Waiting.sleep(50);
                // The retries take 15 minutes. Some leases expire meanwhile, which has to work too.
                f.clock.advance(Duration.ofSeconds(2));
            }
            f.before = (method, arguments) -> {};
            f.after = (method, arguments) -> {};
            f.waitUntilIdle();
            assertEquals(0, f.metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE));
            for (int i = 1; i <= MESSAGES; i++) {
                MessageStatus status = f.state("1-" + i).status();
                assertTrue(
                        status == MessageStatus.DELIVERED || status == MessageStatus.FAILED,
                        "1-" + i + " is " + status);
            }
            // Nothing is still regarded as being delivered.
            Set<String> known = new HashSet<>(f.wheels.get("1").entries.keySet());
            for (int i = 1; i <= MESSAGES; i++) {
                known.add("1-" + i);
            }
            Waiting.until(
                    20,
                    () -> {
                        known.removeIf(id -> f.engine.onDue(new ScheduleEntry(id, Fixture.NOW)));
                        return known.isEmpty();
                    });
            // All permits are there again.
            var latch = new java.util.concurrent.CountDownLatch(1);
            f.sinks.behavior =
                    request -> {
                        try {
                            latch.await();
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                        return DeliveryResult.success();
                    };
            for (int i = 1; i <= 400; i++) {
                f.deliver("1-" + (MESSAGES + i), "d" + i % 8);
            }
            Waiting.until(10, () -> f.engine.inflight() == 200);
            latch.countDown();
            f.waitFor("1-" + (MESSAGES + 400), MessageStatus.DELIVERED);
        }
    }

    private static void fail(double probability) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        if (random.nextDouble() < probability) {
            if (random.nextBoolean()) {
                throw new StorageTimeoutException("test", null);
            }
            throw new IllegalStateException("test");
        }
    }
}
