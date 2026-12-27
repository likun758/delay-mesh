// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Bench.WHEEL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Sections 4.3, 4.5 and 6: which thread does what, and what a slow storage must not hold up. */
class BackgroundTest {
    private final Bench bench = new Bench();
    private TimeWheelManager manager;

    @AfterEach
    void close() {
        manager.close();
        bench.close();
    }

    private TimeWheel start(
            DueMessageHandler handler, StoragePlugin storage, Supplier<TimerBackend> timers) {
        manager =
                new DefaultTimeWheelManager(
                        storage,
                        handler,
                        bench,
                        bench.clock,
                        new TimeWheelConfig(1_000, 5),
                        bench.work,
                        timers);
        manager.onAcquired(Bench.leadership(1), SwitchReason.FAILOVER);
        return manager.find(WHEEL).orElseThrow();
    }

    /** Tells the name of each operation to the test, after it has been executed. */
    private StoragePlugin observed(Consumer<String> observer) {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> {
                            try {
                                Object result = method.invoke(bench.storage, arguments);
                                observer.accept(method.getName());
                                return result;
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
    }

    /** A timer can start in the moment in which it is cancelled. */
    @Test
    void doesNotRelyOnCancelledTimers() {
        Supplier<TimerBackend> timers =
                () -> {
                    TimerBackend backend = bench.timers.create();
                    return new TimerBackend() {
                        @Override
                        public void start() {
                            backend.start();
                        }

                        @Override
                        public Cancellable schedule(Runnable task, Duration delay) {
                            backend.schedule(task, delay);
                            return () -> {};
                        }

                        @Override
                        public void stop() {
                            backend.stop();
                        }
                    };
                };
        TimeWheel wheel = start(bench, bench.storage, timers);
        long due = bench.now() + 1_000;
        wheel.add(new ScheduleEntry("1-1", due));
        wheel.remove("1-1");
        wheel.add(new ScheduleEntry("1-2", due));
        wheel.add(new ScheduleEntry("1-2", due + 1_000));
        bench.advance(Duration.ofSeconds(5));
        assertEquals(List.of(new Bench.Trigger("1-2", due + 1_000, due + 1_000)), bench.triggers);
    }

    @Test
    void stopsInTheMiddleOfALoad() {
        for (int i = 1; i <= 5; i++) {
            bench.store(i, bench.now() - 1_000 + i);
        }
        start(
                entry -> {
                    bench.onDue(entry);
                    manager.onLost(WHEEL, 1);
                    return true;
                },
                bench.storage,
                bench.timers::create);
        bench.settle();
        assertEquals(1, bench.triggers.size());
    }

    @Test
    void callsTheHandlerWithoutALock() {
        AtomicBoolean added = new AtomicBoolean();
        TimeWheel wheel =
                start(
                        entry -> {
                            TimeWheel own = manager.find(WHEEL).orElseThrow();
                            ScheduleEntry other = new ScheduleEntry("1-9", bench.now() + 60_000);
                            Thread thread = Thread.ofVirtual().start(() -> own.add(other));
                            try {
                                added.set(thread.join(Duration.ofSeconds(5)));
                            } catch (InterruptedException e) {
                                throw new IllegalStateException(e);
                            }
                            return true;
                        },
                        bench.storage,
                        bench.timers::create);
        for (int delay : List.of(0, 1_000)) {
            added.set(false);
            wheel.add(new ScheduleEntry("1-1", bench.now() + delay));
            bench.advance(Duration.ofMillis(delay));
            assertTrue(added.get(), "another thread cannot add a message");
        }
    }

    @Test
    void theTimerThreadDoesNotUseTheStorage() {
        AtomicBoolean inTimer = new AtomicBoolean();
        List<String> wrong = new CopyOnWriteArrayList<>();
        StoragePlugin storage =
                observed(operation -> {
                    if (inTimer.get()) {
                        wrong.add(operation);
                    }
                });
        start(bench, storage, bench.timers::create);
        bench.settle();
        for (int minute = 0; minute < 120; minute++) {
            for (Duration step : List.of(Duration.ofSeconds(1), Duration.ofSeconds(59))) {
                bench.clock.advance(step);
                inTimer.set(true);
                bench.timers.pass(step);
                inTimer.set(false);
                bench.work.runAll();
            }
        }
        assertEquals(List.of(), wrong);
    }

    /** All background threads may be waiting for the storage. */
    @Test
    void theHorizonMovesWithoutTheBackgroundThreads() {
        TimeWheel wheel = start(bench, bench.storage, bench.timers::create);
        bench.clock.advance(Duration.ofMinutes(52));
        bench.timers.pass(Duration.ofMinutes(52));
        long inTheNextHour = Bench.NINE + Bench.HOUR.toMillis() * 3 + 1;
        assertTrue(wheel.add(new ScheduleEntry("1-1", inTheNextHour)));
        assertEquals(1, bench.work.size(), "tasks in the queue");
    }

    @Test
    void countsWhatIsAddedDuringTheStatistics() {
        for (int i = 1; i <= 4; i++) {
            bench.store(i, bench.now() + Duration.ofDays(1).toMillis());
        }
        AtomicReference<TimeWheel> wheel = new AtomicReference<>();
        AtomicBoolean once = new AtomicBoolean();
        StoragePlugin storage =
                observed(operation -> {
                    if (operation.equals("stat") && once.compareAndSet(false, true)) {
                        long later = bench.now() + Duration.ofDays(1).toMillis();
                        wheel.get().add(bench.store(5, later));
                    }
                });
        wheel.set(start(bench, storage, bench.timers::create));
        bench.settle();
        assertTrue(once.get(), "no statistics");
        assertFalse(wheel.get().hasCapacity());
    }

    @Test
    void closesWhileTheStorageHangs() throws Exception {
        CountDownLatch scanning = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        StoragePlugin hanging =
                observed(operation -> {
                    if (operation.equals("scanPending")) {
                        scanning.countDown();
                        awaitUninterruptibly(release);
                    }
                });
        manager =
                TimeWheelManager.create(
                        hanging,
                        bench,
                        DelayMeshMetrics.NOOP,
                        Clock.systemUTC(),
                        new TimeWheelConfig(10, 10));
        try {
            manager.onAcquired(Bench.leadership(1), SwitchReason.FAILOVER);
            scanning.await();
            Thread closing = Thread.ofVirtual().start(manager::close);
            assertTrue(closing.join(Duration.ofSeconds(7)), "still closing");
        } finally {
            release.countDown();
        }
    }

    /** Like a client that ignores interruptions. */
    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
