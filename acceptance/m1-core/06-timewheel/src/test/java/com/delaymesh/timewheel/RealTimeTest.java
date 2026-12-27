// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Bench.WHEEL;
import static com.delaymesh.timewheel.Bench.id;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Checks 2, 10 and 11, with the real threads and timers. */
@Isolated("measures the time and the memory, and looks at all threads of the process")
class RealTimeTest {
    private static final TimeWheelConfig CONFIG = new TimeWheelConfig(3_000_000, 3_000_000);

    private final Clock clock = Clock.systemUTC();

    private TimeWheelManager start(DueMessageHandler handler) {
        InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
        Bench.open(storage, clock);
        TimeWheelManager manager =
                TimeWheelManager.create(storage, handler, DelayMeshMetrics.NOOP, clock, CONFIG);
        manager.onAcquired(Bench.leadership(1), SwitchReason.FAILOVER);
        return manager;
    }

    private static Set<String> threads() {
        return Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getName)
                .filter(name -> name.startsWith("dm-tw-"))
                .collect(Collectors.toSet());
    }

    private static Set<Thread> allThreads() {
        return Set.copyOf(Thread.getAllStackTraces().keySet());
    }

    @Test
    void triggersInTime() throws Exception {
        int count = 10_000;
        Map<String, Long> delays = new ConcurrentHashMap<>();
        CountDownLatch all = new CountDownLatch(count);
        DueMessageHandler handler =
                entry -> {
                    long delay = clock.millis() - entry.nextAttemptAt();
                    if (delays.put(entry.messageId(), delay) == null) {
                        all.countDown();
                    }
                    return true;
                };
        try (TimeWheelManager manager = start(handler)) {
            TimeWheel wheel = manager.find(WHEEL).orElseThrow();
            for (int i = 1; i <= count; i++) {
                long due = clock.millis() + ThreadLocalRandom.current().nextLong(10_000);
                assertTrue(wheel.add(new ScheduleEntry(id(i), due)));
            }
            assertTrue(all.await(20, TimeUnit.SECONDS), () -> all.getCount() + " are missing");
        }
        List<Long> sorted = delays.values().stream().sorted().toList();
        assertTrue(sorted.getFirst() >= 0, () -> "too early: " + sorted.getFirst());
        long percentile = sorted.get(count * 99 / 100);
        assertTrue(percentile <= 200, () -> "99%: " + percentile + " ms");
    }

    @Test
    void leavesNoThreadsBehind() throws Exception {
        Set<Thread> before = allThreads();
        Set<String> triggered = ConcurrentHashMap.newKeySet();
        TimeWheelManager manager = start(entry -> triggered.add(entry.messageId()));
        TimeWheel wheel = manager.find(WHEEL).orElseThrow();
        wheel.add(new ScheduleEntry("1-1", clock.millis() + 200));
        while (triggered.isEmpty()) {
            Thread.sleep(10);
        }
        Set<Thread> started =
                allThreads().stream()
                        .filter(thread -> !before.contains(thread))
                        .filter(thread -> !thread.getName().contains("Cleaner"))
                        .collect(Collectors.toSet());
        assertTrue(threads().size() >= 2, () -> "threads: " + threads());
        for (Thread thread : started) {
            assertTrue(thread.getName().startsWith("dm-tw-"), thread::getName);
        }
        wheel.add(new ScheduleEntry("1-2", clock.millis() + 1_000));
        long start = System.nanoTime();
        manager.close();
        manager.close();
        assertTrue(Duration.ofNanos(System.nanoTime() - start).toMillis() < 6_000);
        for (int i = 0; i < 100 && !threads().isEmpty(); i++) {
            Thread.sleep(20);
        }
        assertEquals(Set.of(), threads());
        Thread.sleep(1_500);
        assertEquals(Set.of("1-1"), triggered);
    }

    /** The handler may find out that this node is no longer the Leader. */
    @Test
    void canBeStoppedByItsOwnTimer() throws Exception {
        AtomicReference<TimeWheelManager> manager = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        manager.set(
                start(entry -> {
                    try {
                        manager.get().fence(WHEEL, 1);
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                    done.countDown();
                    return true;
                }));
        try (TimeWheelManager open = manager.get()) {
            open.find(WHEEL).orElseThrow().add(new ScheduleEntry("1-1", clock.millis() + 300));
            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertEquals(null, failure.get());
            assertTrue(open.find(WHEEL).isEmpty());
            for (int i = 0; i < 100 && timers() > 0; i++) {
                Thread.sleep(20);
            }
            assertEquals(0, timers());
        }
    }

    private static long timers() {
        return threads().stream().filter(name -> name.startsWith("dm-tw-timer")).count();
    }

    @Test
    void twoMillionEntriesFitIntoAGigabyte() throws Exception {
        int count = 2_000_000;
        long before = usedMemory();
        try (TimeWheelManager manager = start(entry -> true)) {
            TimeWheel wheel = manager.find(WHEEL).orElseThrow();
            long due = clock.millis() + Duration.ofMinutes(30).toMillis();
            List<Thread> threads = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                int first = t;
                threads.add(
                        Thread.ofPlatform()
                                .start(() -> {
                                    for (int i = first; i < count; i += 4) {
                                        long number = 7_312_094_817_263_616L + i;
                                        wheel.add(new ScheduleEntry(id(number), due + i / 4));
                                    }
                                }));
            }
            for (Thread thread : threads) {
                thread.join();
            }
            // The timer sorts new entries into its slots.
            Thread.sleep(5_000);
            long used = usedMemory() - before;
            System.out.println("Memory for 2,000,000 entries: " + (used >> 20) + " MB");
            assertTrue(used <= 1L << 30, () -> (used >> 20) + " MB");
            assertFalse(used < 50 << 20, "the entries are missing");
            assertTrue(wheel.hasCapacity());
        }
    }

    private static long usedMemory() throws InterruptedException {
        for (int i = 0; i < 3; i++) {
            System.gc();
            Thread.sleep(200);
        }
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }
}
