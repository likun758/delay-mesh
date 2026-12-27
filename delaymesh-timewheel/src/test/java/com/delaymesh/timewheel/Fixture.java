// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Time wheels on an in-memory storage. The test moves the time and runs the background work. */
final class Fixture implements DelayMeshMetrics, AutoCloseable {
    /** Its load of the next hour starts 51 seconds after the full hour. */
    static final String WHEEL = "3";

    static final long LOAD_OFFSET = Duration.ofSeconds(51).toMillis();
    static final long SECOND = 1_000;
    static final long MINUTE = 60 * SECOND;
    static final long HOUR = 60 * MINUTE;
    static final long DAY = 24 * HOUR;

    /** The full hour before the start. */
    static final long BASE = Instant.parse("2030-05-06T08:00:00Z").toEpochMilli();

    static final long START = BASE + 30 * MINUTE;

    final MutableClock clock = new MutableClock(Instant.ofEpochMilli(START));
    final ManualTimerBackend.Time time = new ManualTimerBackend.Time();
    final ManualWorkers workers = new ManualWorkers();
    final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    final List<Triggered> triggered = new CopyOnWriteArrayList<>();
    final Map<Gauge, LongSupplier> gauges = new ConcurrentHashMap<>();
    final AtomicInteger recovered = new AtomicInteger();
    final List<Duration> takeovers = new CopyOnWriteArrayList<>();
    final TimeWheelManager manager;

    /** Called with the name of each storage operation after it has been executed. */
    volatile Consumer<String> afterOperation = operation -> {};

    /** Accepts all messages, like a delivery that has claimed them at once. */
    volatile DueMessageHandler handler =
            entry -> {
                claim(entry);
                return true;
            };

    /** A call of the handler, and the time of the clock. */
    record Triggered(ScheduleEntry entry, long at) {}

    Fixture() {
        this(new TimeWheelConfig(1_000_000, 1_000_000), true);
    }

    Fixture(TimeWheelConfig config, boolean timersCanBeCancelled) {
        prepare(storage, clock);
        manager =
                new DefaultTimeWheelManager(
                        observed(),
                        entry -> {
                            triggered.add(new Triggered(entry, clock.millis()));
                            return handler.onDue(entry);
                        },
                        this,
                        clock,
                        config,
                        workers,
                        () -> new ManualTimerBackend(time, timersCanBeCancelled));
    }

    static void prepare(StoragePlugin storage, Clock clock) {
        storage.init(new Context("test", Map.of(), clock));
        storage.saveTimeWheel(new TimeWheelMeta(WHEEL, "tw3-0"), 4);
    }

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {}

    StoragePlugin observed() {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        Fixture.class.getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> {
                            try {
                                Object result = method.invoke(storage, arguments);
                                afterOperation.accept(method.getName());
                                return result;
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
    }

    static Leadership leadership(String twId, long epoch) {
        NodeEndpoint node = new NodeEndpoint("node-1", "localhost", 1);
        return new Leadership(twId, node, epoch, TimeWheelLifecycle.ACTIVE);
    }

    /** Takes over, without running the first load. */
    TimeWheel acquire(long epoch) {
        manager.onAcquired(leadership(WHEEL, epoch), SwitchReason.FAILOVER);
        return wheel();
    }

    /** Takes over and loads. */
    TimeWheel acquireAndLoad() {
        TimeWheel wheel = acquire(1);
        settle();
        return wheel;
    }

    TimeWheel wheel() {
        return manager.find(WHEEL).orElseThrow();
    }

    static ScheduleEntry entry(int number, long due) {
        return new ScheduleEntry(WHEEL + "-" + number, due);
    }

    /** Stores a message like a submission that has not told the time wheel yet. */
    ScheduleEntry store(int number, long due) {
        ScheduleEntry entry = entry(number, due);
        storage.create(
                new CreateCommand(
                        MessageRef.parse(entry.messageId()),
                        "test",
                        "{}",
                        "destination",
                        new byte[0],
                        null,
                        clock.millis(),
                        due,
                        null,
                        null),
                storage.currentEpoch(WHEEL));
        return entry;
    }

    void claim(ScheduleEntry entry) {
        storage.claim(
                MessageRef.parse(entry.messageId()),
                new DeliveryLease("attempt", Long.MAX_VALUE),
                storage.currentEpoch(WHEEL));
    }

    /** Runs all work that can be done now. */
    void settle() {
        do {
            workers.runAll();
            time.runDue();
        } while (workers.size() > 0);
    }

    /** Lets the time pass, from one timer to the next, and does the work in between. */
    void advance(long millis) {
        settle();
        long remaining = millis;
        while (remaining > 0) {
            long step = Math.max(1, time.untilNext(Duration.ofMillis(remaining)).toMillis());
            jump(step);
            settle();
            remaining -= step;
        }
    }

    /** Lets the time pass in one step, without any background work. */
    void jump(long millis) {
        clock.advance(Duration.ofMillis(millis));
        time.pass(Duration.ofMillis(millis));
    }

    List<ScheduleEntry> triggeredEntries() {
        return triggered.stream().map(Triggered::entry).toList();
    }

    long value(Gauge gauge) {
        return gauges.get(gauge).getAsLong();
    }

    long entries() {
        return value(Gauge.TIMEWHEEL_ENTRIES);
    }

    @Override
    public Registration gauge(Gauge gauge, String label, LongSupplier value) {
        gauges.put(gauge, value);
        return () -> gauges.remove(gauge, value);
    }

    @Override
    public void reconcileRecovered(int count) {
        recovered.addAndGet(count);
    }

    @Override
    public void takeoverLoaded(Duration duration) {
        takeovers.add(duration);
    }

    @Override
    public void close() {
        manager.close();
    }
}
