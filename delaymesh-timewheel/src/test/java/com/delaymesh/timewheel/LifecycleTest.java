// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Fixture.HOUR;
import static com.delaymesh.timewheel.Fixture.MINUTE;
import static com.delaymesh.timewheel.Fixture.SECOND;
import static com.delaymesh.timewheel.Fixture.START;
import static com.delaymesh.timewheel.Fixture.WHEEL;
import static com.delaymesh.timewheel.Fixture.entry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import com.delaymesh.timewheel.Fixture.Triggered;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Taking over, losing the leadership and closing. */
class LifecycleTest {
    private final Fixture fixture = new Fixture();

    @AfterEach
    void close() {
        fixture.close();
    }

    private void assertStopped(TimeWheel wheel) {
        assertTrue(fixture.manager.find(WHEEL).isEmpty());
        assertEquals(List.of(), List.copyOf(fixture.manager.all()));
        assertEquals(Map.of(), fixture.gauges);
        int before = fixture.triggered.size();
        assertFalse(wheel.add(entry(91, fixture.clock.millis())));
        assertFalse(wheel.add(entry(92, fixture.clock.millis() + SECOND)));
        fixture.advance(HOUR);
        assertEquals(before, fixture.triggered.size());
        wheel.stop();
    }

    @Test
    void isFoundFromTheTakeoverUntilTheLoss() {
        assertTrue(fixture.manager.find(WHEEL).isEmpty());
        TimeWheel wheel = fixture.acquire(5);
        assertEquals(WHEEL, wheel.id());
        assertEquals(5, wheel.epoch());
        assertEquals(List.of(wheel), List.copyOf(fixture.manager.all()));
        assertEquals(3, fixture.gauges.size());
        wheel.add(entry(1, START + SECOND));
        fixture.manager.onLost(WHEEL, 4);
        fixture.manager.fence(WHEEL, 4);
        fixture.manager.fence(WHEEL, 6);
        fixture.manager.onLost("8", 5);
        assertSame(wheel, fixture.wheel());
        fixture.manager.onLost(WHEEL, 6);
        assertStopped(wheel);
        fixture.manager.onLost(WHEEL, 6);
    }

    @Test
    void onlyAGreaterEpochReplacesATimeWheel() {
        TimeWheel first = fixture.acquire(2);
        assertSame(first, fixture.acquire(2));
        assertThrows(StaleEpochException.class, () -> fixture.acquire(1));
        assertSame(first, fixture.wheel());
        first.add(entry(1, START + SECOND));
        TimeWheel second = fixture.acquire(3);
        assertNotSame(first, second);
        assertFalse(first.add(entry(2, START + SECOND)));
        assertEquals(3, fixture.gauges.size());
        fixture.advance(MINUTE);
        assertEquals(List.of(), fixture.triggered);
        fixture.manager.fence(WHEEL, 3);
        assertStopped(second);
    }

    @Test
    void doesNotCreateATimeWheelWhenTheTakeoverFails() {
        fixture.storage.failNext(Operation.TAKE_OVER, Fault.UNAVAILABLE, 1);
        assertThrows(StorageUnavailableException.class, () -> fixture.acquire(1));
        assertTrue(fixture.manager.find(WHEEL).isEmpty());
        assertEquals(Map.of(), fixture.gauges);
        assertEquals(0, fixture.workers.size());
    }

    @Test
    void stopsWhenTheStorageRejectsItsEpoch() {
        TimeWheel wheel = fixture.acquire(1);
        fixture.storage.takeOver(WHEEL, 2);
        fixture.settle();
        assertStopped(wheel);
    }

    @Test
    void aLoadEndsWhenTheTimeWheelIsStopped() {
        for (int i = 1; i <= 4; i++) {
            fixture.store(i, START - 10 + i);
        }
        fixture.store(5, START + MINUTE);
        fixture.handler =
                entry -> {
                    fixture.manager.fence(WHEEL, 1);
                    return true;
                };
        TimeWheel wheel = fixture.acquire(1);
        fixture.settle();
        assertEquals(1, fixture.triggered.size());
        assertEquals(List.of(), fixture.takeovers);
        assertStopped(wheel);
    }

    @Test
    void canBeStoppedByItsOwnTimer() {
        TimeWheel wheel = fixture.acquireAndLoad();
        fixture.handler =
                entry -> {
                    fixture.manager.fence(WHEEL, 1);
                    return true;
                };
        wheel.add(entry(1, START + SECOND));
        wheel.add(entry(2, START + SECOND));
        fixture.advance(SECOND);
        assertEquals(1, fixture.triggered.size());
        assertStopped(wheel);
    }

    /** Whoever finds nothing left to stop relies on it that the time wheel does not trigger. */
    @Test
    void doesNotTriggerAfterAConcurrentStopHasReturned() throws Exception {
        CountDownLatch stopping = new CountDownLatch(1);
        CountDownLatch continues = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        TimerBackend timers =
                new TimerBackend() {
                    private final TimerBackend delegate =
                            new ManualTimerBackend(fixture.time, true);

                    @Override
                    public void start() {
                        delegate.start();
                    }

                    @Override
                    public Cancellable schedule(Runnable task, Duration delay) {
                        return delegate.schedule(task, delay);
                    }

                    @Override
                    public void stop() {
                        if (first.getAndSet(false)) {
                            stopping.countDown();
                            awaitIgnoringInterrupts(continues);
                        }
                        delegate.stop();
                    }
                };
        try (TimeWheelManager manager =
                new DefaultTimeWheelManager(
                        fixture.storage,
                        entry -> fixture.triggered.add(new Triggered(entry, START)),
                        DelayMeshMetrics.NOOP,
                        fixture.clock,
                        new TimeWheelConfig(100, 100),
                        new ManualWorkers(),
                        () -> timers)) {
            manager.onAcquired(Fixture.leadership(WHEEL, 1), SwitchReason.FAILOVER);
            manager.find(WHEEL).orElseThrow().add(entry(1, START + SECOND));
            Thread fencing = Thread.ofPlatform().start(() -> manager.fence(WHEEL, 1));
            try {
                stopping.await();
                manager.onLost(WHEEL, 1);
                fixture.jump(SECOND);
                assertEquals(List.of(), fixture.triggered);
            } finally {
                continues.countDown();
                fencing.join();
            }
        }
    }

    @Test
    void doesNotTakeOverAfterItHasBeenClosed() {
        TimeWheel wheel = fixture.acquire(1);
        fixture.manager.close();
        fixture.manager.close();
        assertTrue(fixture.workers.isShutdown());
        assertStopped(wheel);
        assertThrows(IllegalStateException.class, () -> fixture.acquire(2));
        assertEquals(1, fixture.storage.currentEpoch(WHEEL));
    }

    /** The time wheel is created although the manager was open when the takeover began. */
    @Test
    void canBeClosedDuringATakeover() {
        fixture.afterOperation =
                operation -> {
                    if (operation.equals("takeOver")) {
                        fixture.manager.close();
                    }
                };
        assertThrows(IllegalStateException.class, () -> fixture.acquire(1));
        assertTrue(fixture.manager.find(WHEEL).isEmpty());
        assertEquals(Map.of(), fixture.gauges);
    }

    @Test
    void closesWhileTheStorageDoesNotRespond() throws InterruptedException {
        CountDownLatch scanning = new CountDownLatch(1);
        CountDownLatch responds = new CountDownLatch(1);
        fixture.afterOperation =
                operation -> {
                    if (operation.equals("scanPending")) {
                        scanning.countDown();
                        awaitIgnoringInterrupts(responds);
                    }
                };
        try (ExecutorService workers = DefaultTimeWheelManager.createWorkers()) {
            TimeWheelManager manager =
                    new DefaultTimeWheelManager(
                            fixture.observed(),
                            fixture.handler,
                            fixture,
                            fixture.clock,
                            new TimeWheelConfig(1, 1),
                            workers,
                            NettyTimerBackend::new);
            manager.onAcquired(Fixture.leadership(WHEEL, 1), SwitchReason.PLANNED);
            scanning.await();
            try {
                assertTimeoutPreemptively(Duration.ofSeconds(5), manager::close);
            } finally {
                responds.countDown();
            }
        }
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        boolean interrupted = false;
        while (latch.getCount() > 0) {
            try {
                latch.await();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
