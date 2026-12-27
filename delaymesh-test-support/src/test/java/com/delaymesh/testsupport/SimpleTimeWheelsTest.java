// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static com.delaymesh.testsupport.TestStorage.OTHER_WHEEL;
import static com.delaymesh.testsupport.TestStorage.WHEEL;
import static com.delaymesh.testsupport.TestStorage.create;
import static com.delaymesh.testsupport.TestStorage.leadership;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class SimpleTimeWheelsTest {
    private static final long HOUR = Duration.ofHours(1).toMillis();
    private static final long DAY = Duration.ofDays(1).toMillis();

    /** The horizon is at 12:00. */
    private static final Instant START = Instant.parse("2026-01-10T10:20:00Z");

    private static final long HORIZON = Instant.parse("2026-01-10T12:00:00Z").toEpochMilli();

    private final MutableClock clock = new MutableClock(START);
    private final InMemoryStoragePlugin storage = TestStorage.open(clock);
    private final RecordingDueMessageHandler handler = new RecordingDueMessageHandler();
    private final SimpleTimeWheels timeWheels = new SimpleTimeWheels(storage, handler, clock);

    private TimeWheel acquire(long epoch) {
        timeWheels.listener().onAcquired(leadership(WHEEL, epoch), SwitchReason.FAILOVER);
        return timeWheels.registry().find(WHEEL).orElseThrow();
    }

    private static ScheduleEntry entry(int snowflake, long nextAttemptAt) {
        return new ScheduleEntry(WHEEL + "-" + snowflake, nextAttemptAt);
    }

    @Test
    void loadsTheLastSevenDaysUpToTheHorizon() {
        long now = clock.millis();
        ScheduleEntry oldest = create(storage, 1, now - 7 * DAY + 1, 1);
        ScheduleEntry last = create(storage, 2, HORIZON - 1, 1);
        ScheduleEntry beyond = create(storage, 3, HORIZON, 1);
        acquire(1);
        timeWheels.runUntilIdle();
        assertEquals(List.of(oldest), handler.entries());

        // Both are only triggered if the first is loaded now and the second is loaded later.
        clock.set(Instant.ofEpochMilli(HORIZON));
        timeWheels.runUntilIdle();
        assertEquals(List.of(oldest, last, beyond), handler.entries());
    }

    @Test
    void acceptsMessagesBeforeTheHorizonOnly() {
        TimeWheel wheel = acquire(1);
        assertTrue(wheel.hasCapacity());
        assertTrue(wheel.add(entry(1, HORIZON - 1)));
        assertFalse(wheel.add(entry(2, HORIZON)));

        clock.advance(Duration.ofHours(1));
        timeWheels.runUntilIdle();
        assertTrue(wheel.add(entry(2, HORIZON)));
        assertFalse(wheel.add(entry(3, HORIZON + HOUR)));

        clock.set(START);
        timeWheels.runUntilIdle();
        assertTrue(wheel.add(entry(2, HORIZON)), "the horizon has moved back");
    }

    @Test
    void triggersEachEntryOnceInTheOrderOfTime() {
        TimeWheel wheel = acquire(1);
        long now = clock.millis();
        wheel.add(entry(1, now));
        wheel.add(entry(2, now - 1));
        wheel.add(entry(3, now + 1));
        wheel.add(entry(4, now));
        wheel.remove(entry(4, now).messageId());
        wheel.add(entry(5, now));
        wheel.add(entry(5, now + 2));
        timeWheels.runUntilIdle();
        timeWheels.runUntilIdle();
        assertEquals(List.of(entry(2, now - 1), entry(1, now)), handler.entries());

        clock.advance(Duration.ofMillis(2));
        timeWheels.runUntilIdle();
        assertEquals(
                List.of(entry(3, now + 1), entry(5, now + 2)), handler.entries().subList(2, 4));
    }

    @Test
    void aGreaterEpochReplacesTheTimeWheel() {
        TimeWheel first = acquire(1);
        assertSame(first, acquire(1));

        TimeWheel second = acquire(2);
        assertEquals(2, second.epoch());
        assertEquals(2, storage.currentEpoch(WHEEL));
        assertFalse(first.add(entry(1, clock.millis())), "the former time wheel is still running");

        assertThrows(StaleEpochException.class, () -> acquire(1));
        assertSame(second, timeWheels.registry().find(WHEEL).orElseThrow());
    }

    @Test
    void aLostTimeWheelStops() {
        TimeWheel wheel = acquire(2);
        wheel.add(entry(1, clock.millis()));
        timeWheels.listener().onLost(WHEEL, 1);
        assertSame(wheel, timeWheels.registry().find(WHEEL).orElseThrow());

        timeWheels.listener().onLost(WHEEL, 2);
        timeWheels.listener().onLost(WHEEL, 2);
        assertStopped(wheel);
    }

    @Test
    void aFencedTimeWheelStops() {
        TimeWheel wheel = acquire(2);
        wheel.add(entry(1, clock.millis()));
        timeWheels.registry().fence(WHEEL, 1);
        timeWheels.registry().fence(WHEEL, 3);
        assertSame(wheel, timeWheels.registry().find(WHEEL).orElseThrow());

        timeWheels.registry().fence(WHEEL, 2);
        assertStopped(wheel);
    }

    @Test
    void closingStopsAllTimeWheels() {
        TimeWheel wheel = acquire(1);
        timeWheels.listener().onAcquired(leadership(OTHER_WHEEL, 1), SwitchReason.PLANNED);
        assertEquals(2, timeWheels.registry().all().size());
        wheel.add(entry(1, clock.millis()));
        timeWheels.close();
        assertStopped(wheel);
    }

    private void assertStopped(TimeWheel wheel) {
        assertEquals(Optional.empty(), timeWheels.registry().find(WHEEL));
        assertTrue(timeWheels.registry().all().isEmpty());
        assertFalse(wheel.add(entry(2, clock.millis())));
        timeWheels.runUntilIdle();
        assertEquals(List.of(), handler.entries());
    }

    @Test
    void aFailedTakeoverLeavesNoTimeWheel() {
        for (Operation operation : List.of(Operation.TAKE_OVER, Operation.SCAN_PENDING)) {
            storage.failNext(operation, Fault.UNAVAILABLE, 1);
            assertThrows(StorageUnavailableException.class, () -> acquire(1));
            assertEquals(Optional.empty(), timeWheels.registry().find(WHEEL));
        }
        assertEquals(1, acquire(1).epoch());
    }

    @Test
    void aFailedLoadIsRepeated() {
        ScheduleEntry beyond = create(storage, 1, HORIZON, 1);
        acquire(1);
        clock.set(Instant.ofEpochMilli(HORIZON));
        storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, 1);
        assertThrows(StorageUnavailableException.class, timeWheels::runUntilIdle);
        timeWheels.runUntilIdle();
        assertEquals(List.of(beyond), handler.entries());
    }

    @Test
    void theHandlerMayUseTheTimeWheel() throws Exception {
        AtomicReference<TimeWheel> wheel = new AtomicReference<>();
        try (ExecutorService pool = Executors.newSingleThreadExecutor();
                SimpleTimeWheels stage =
                        new SimpleTimeWheels(
                                storage,
                                entry -> {
                                    // From another thread, which a held lock would block.
                                    Future<Boolean> added =
                                            pool.submit(
                                                    () -> wheel.get().add(entry(2, HORIZON - 1)));
                                    assertTrue(get(added));
                                    // Stopping from the handler does not wait for the handler.
                                    wheel.get().stop();
                                    return true;
                                },
                                clock)) {
            stage.listener().onAcquired(leadership(WHEEL, 1), SwitchReason.FAILOVER);
            wheel.set(stage.registry().find(WHEEL).orElseThrow());
            wheel.get().add(entry(1, clock.millis()));
            stage.runUntilIdle();
            assertFalse(wheel.get().add(entry(3, clock.millis())));
        }
    }

    @Test
    void stopWaitsForATriggerInAnotherThread() throws Exception {
        CountDownLatch triggering = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(2);
                SimpleTimeWheels stage =
                        new SimpleTimeWheels(
                                storage,
                                entry -> {
                                    triggering.countDown();
                                    await(release);
                                    return true;
                                },
                                clock)) {
            stage.listener().onAcquired(leadership(WHEEL, 1), SwitchReason.FAILOVER);
            TimeWheel wheel = stage.registry().find(WHEEL).orElseThrow();
            wheel.add(entry(1, clock.millis()));
            Future<?> run = pool.submit(stage::runUntilIdle);
            await(triggering);
            Future<?> stop = pool.submit(wheel::stop);
            try {
                assertThrows(TimeoutException.class, () -> stop.get(100, TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            stop.get(10, TimeUnit.SECONDS);
            run.get(10, TimeUnit.SECONDS);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static <T> T get(Future<T> future) {
        try {
            return future.get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
