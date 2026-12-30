// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.DependencyObserver;
import com.delaymesh.server.RecordedLogs.Entry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import com.delaymesh.timewheel.TimeWheelConfig;
import com.delaymesh.timewheel.TimeWheelManager;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What modules log that have no logging system in their own tests. */
@Timeout(60)
class EventLogTest {
    private static final NodeEndpoint OWN = new NodeEndpoint("node-1", "127.0.0.1", 9_080);
    private static final TimeWheelConfig LIMITS = new TimeWheelConfig(100, 100);

    private final RecordedLogs logs = new RecordedLogs();
    private final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();

    @BeforeEach
    void createTimeWheel() {
        storage.saveTimeWheel(new TimeWheelMeta("1", "tag"), 2);
    }

    @AfterEach
    void close() {
        logs.close();
    }

    /**
     * Stands still until the test changes it. The timers of the time wheels do not depend on it.
     */
    private static final class SettableClock extends Clock {
        final AtomicReference<Instant> now = new AtomicReference<>(Instant.now());

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    }

    /** Each scan calls the supplier first, and fails with what it returns unless that is null. */
    private StoragePlugin failing(Supplier<RuntimeException> scan) {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> {
                            RuntimeException failure =
                                    method.getName().equals("scanPending") ? scan.get() : null;
                            if (failure != null) {
                                throw failure;
                            }
                            try {
                                return method.invoke(storage, arguments);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
    }

    private static TimeWheelManager timeWheels(StoragePlugin storage, Clock clock) {
        return TimeWheelManager.create(
                storage, entry -> true, DelayMeshMetrics.NOOP, clock, LIMITS);
    }

    private static void acquire(TimeWheelManager timeWheels, long epoch) {
        timeWheels.onAcquired(
                new Leadership("1", OWN, epoch, TimeWheelLifecycle.ACTIVE), SwitchReason.PLANNED);
    }

    @Test
    void aLoadThatFailsAgainAndAgainIsLoggedOnceInTenSeconds() {
        SettableClock clock = new SettableClock();
        AtomicInteger scans = new AtomicInteger();
        StoragePlugin failing =
                failing(() -> {
                    // A second passes until the second attempt, and 11 until the third one.
                    int attempt = scans.incrementAndGet();
                    clock.now.updateAndGet(now -> now.plusSeconds(attempt == 3 ? 10 : 1));
                    return new IllegalStateException("a failure of the test");
                });
        try (TimeWheelManager timeWheels = timeWheels(failing, clock)) {
            acquire(timeWheels, 3);
            TestNode.await(() -> scans.get() == 2);
            TestNode.await(() -> !logs.of("timewheel.load_failed").isEmpty());
            assertEquals(1, logs.of("timewheel.load_failed").size());

            TestNode.await(() -> logs.of("timewheel.load_failed").size() == 2);
            assertEquals(3, scans.get());
        }
        for (Entry entry : logs.of("timewheel.load_failed")) {
            assertEquals(Level.ERROR, entry.level());
            assertEquals("1", entry.field("tw_id"));
            assertEquals(3L, entry.field("epoch"));
            assertTrue(entry.hasException());
        }
    }

    @Test
    void aLoadThatFailsBecauseOfTheStorageIsNoEvent() {
        AtomicInteger scans = new AtomicInteger();
        StoragePlugin failing =
                failing(() ->
                        scans.incrementAndGet() == 1
                                ? new StorageUnavailableException("a failure of the test", null)
                                : null);
        try (TimeWheelManager timeWheels = timeWheels(failing, Clock.systemUTC())) {
            acquire(timeWheels, 3);
            TestNode.await(() -> scans.get() >= 2);
        }
        assertEquals(List.of(), logs.of("timewheel.load_failed"));
    }

    @Test
    void eachChangeOfALeaderIsLoggedOnce() {
        try (TimeWheelManager timeWheels = timeWheels(storage, Clock.systemUTC())) {
            acquire(timeWheels, 1);
            acquire(timeWheels, 1);
            timeWheels.fence("1", 1);
            timeWheels.fence("1", 1);
            timeWheels.onLost("1", 1);
            acquire(timeWheels, 2);
            timeWheels.onLost("1", 2);
            timeWheels.onLost("1", 2);
            timeWheels.fence("1", 2);
        }

        assertEquals(List.of(1L, 2L), epochs("timewheel.acquired"));
        assertEquals(List.of(1L), epochs("timewheel.fenced"));
        assertEquals(List.of(2L), epochs("timewheel.lost"));
    }

    private List<Object> epochs(String event) {
        return logs.of(event).stream()
                .peek(entry -> assertEquals(Level.INFO, entry.level()))
                .peek(entry -> assertEquals("1", entry.field("tw_id")))
                .map(entry -> entry.field("epoch"))
                .toList();
    }

    @Test
    void anOutageIsLoggedOnce() {
        StoragePlugin observed =
                new DependencyObserver(
                                "redis",
                                StorageUnavailableException.class::isInstance,
                                StaleEpochException.class::isInstance,
                                DelayMeshMetrics.NOOP)
                        .observe(StoragePlugin.class, storage, Set.of());
        storage.failNext(Operation.LOAD_META, Fault.UNAVAILABLE, 3);
        for (int i = 0; i < 3; i++) {
            assertThrows(StorageUnavailableException.class, observed::loadMeta);
        }
        observed.loadMeta();
        observed.loadMeta();

        List<Entry> failures = logs.of("dependency.unavailable");
        assertEquals(1, failures.size());
        assertEquals(Level.WARN, failures.getFirst().level());
        assertEquals(
                Map.of(
                        "event",
                        "dependency.unavailable",
                        "dependency",
                        "redis",
                        "operation",
                        "load_meta",
                        "error",
                        StorageUnavailableException.class.getName(),
                        "suppressed",
                        0L),
                failures.getFirst().fields());
        List<Entry> recoveries = logs.of("dependency.recovered");
        assertEquals(1, recoveries.size());
        assertEquals(Level.WARN, recoveries.getFirst().level());
        assertEquals("redis", recoveries.getFirst().field("dependency"));
    }

    /** A closed store throws such an exception without asking the dependency. */
    @Test
    void onlyAnAnswerEndsAnOutage() {
        AtomicReference<RuntimeException> next = new AtomicReference<>();
        Runnable observed =
                new DependencyObserver(
                                "redis",
                                StorageUnavailableException.class::isInstance,
                                StaleEpochException.class::isInstance,
                                DelayMeshMetrics.NOOP)
                        .observe(
                                Runnable.class,
                                () -> {
                                    throw next.get();
                                },
                                Set.of());

        next.set(new StorageUnavailableException("a failure of the test", null));
        assertThrows(StorageUnavailableException.class, observed::run);
        next.set(new IllegalStateException("closed"));
        assertThrows(IllegalStateException.class, observed::run);
        assertEquals(1, logs.of("dependency.unavailable").size());
        assertEquals(List.of(), logs.of("dependency.recovered"));

        next.set(new StaleEpochException("1", 2, 3));
        assertThrows(StaleEpochException.class, observed::run);
        assertEquals(1, logs.of("dependency.recovered").size());
    }
}
