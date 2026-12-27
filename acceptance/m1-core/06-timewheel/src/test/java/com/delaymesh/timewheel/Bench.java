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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/**
 * A manager with one time wheel in memory, in which nothing happens unless the test wants it: the
 * test moves the time, and runs the work of the background threads.
 */
final class Bench implements DueMessageHandler, DelayMeshMetrics, AutoCloseable {
    static final String WHEEL = "1";
    static final Duration HOUR = Duration.ofHours(1);

    /** 10:20, after the load of this hour. */
    static final Instant START = Instant.parse("2027-01-15T10:20:00Z");

    static final long NINE = START.minus(Duration.ofMinutes(80)).toEpochMilli();

    record Trigger(String messageId, long nextAttemptAt, long time) {}

    final MutableClock clock = new MutableClock(START);
    final ManualTimers timers = new ManualTimers();
    final Work work = new Work();
    final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    final List<Trigger> triggers = new CopyOnWriteArrayList<>();
    final Map<String, LongSupplier> gauges = new ConcurrentHashMap<>();
    final AtomicInteger recovered = new AtomicInteger();
    final List<Duration> loads = new CopyOnWriteArrayList<>();
    final TimeWheelManager manager;

    /** Whether {@link #onDue} accepts messages. */
    volatile boolean accepts = true;

    Bench() {
        this(new TimeWheelConfig(1_000_000, 1_000_000));
    }

    Bench(TimeWheelConfig config) {
        open(storage, clock);
        manager =
                new DefaultTimeWheelManager(
                        storage, this, this, clock, config, work, timers::create);
    }

    static void open(StoragePlugin storage, Clock clock) {
        storage.init(
                new PluginContext() {
                    @Override
                    public String clusterName() {
                        return "test";
                    }

                    @Override
                    public Map<String, String> config() {
                        return Map.of();
                    }

                    @Override
                    public Clock clock() {
                        return clock;
                    }
                });
        storage.saveTimeWheel(new TimeWheelMeta(WHEEL, "tw1-0"), 2);
    }

    static Leadership leadership(long epoch) {
        return new Leadership(
                WHEEL,
                new NodeEndpoint("node-1", "localhost", 1),
                epoch,
                TimeWheelLifecycle.ACTIVE);
    }

    void acquire(long epoch) {
        manager.onAcquired(leadership(epoch), SwitchReason.FAILOVER);
    }

    TimeWheel wheel() {
        return manager.find(WHEEL).orElseThrow();
    }

    static CreateCommand command(String messageId, long deliverAt) {
        return new CreateCommand(
                MessageRef.parse(messageId),
                "test",
                "{}",
                "d",
                new byte[0],
                null,
                deliverAt,
                deliverAt,
                null,
                null);
    }

    static String id(long number) {
        return WHEEL + "-" + number;
    }

    /** Writes a message without telling the time wheel. */
    ScheduleEntry store(long number, long deliverAt) {
        storage.create(command(id(number), deliverAt), storage.currentEpoch(WHEEL));
        return new ScheduleEntry(id(number), deliverAt);
    }

    long now() {
        return clock.millis();
    }

    /** Moves the clock and the timers forward, and runs everything that is due on the way. */
    void advance(Duration duration) {
        long end = now() + duration.toMillis();
        settle();
        while (now() < end) {
            // Never in one step to the end, because the background work also plans timers.
            long step = Math.min(end - now(), Math.max(1, timers.untilNext().toMillis()));
            clock.advance(Duration.ofMillis(step));
            timers.pass(Duration.ofMillis(step));
            settle();
        }
    }

    /** Runs what is due now. */
    void settle() {
        do {
            work.runAll();
            timers.runDue();
        } while (!work.isIdle());
    }

    List<String> triggered() {
        return triggers.stream().map(Trigger::messageId).toList();
    }

    long gauge(Gauge gauge) {
        return gauges.get(gauge + WHEEL).getAsLong();
    }

    @Override
    public boolean onDue(ScheduleEntry entry) {
        triggers.add(new Trigger(entry.messageId(), entry.nextAttemptAt(), clock.millis()));
        if (accepts) {
            // Like the delivery, so that the message is no longer pending.
            storage.claim(
                    MessageRef.parse(entry.messageId()),
                    new DeliveryLease("a", Long.MAX_VALUE),
                    storage.currentEpoch(WHEEL));
        }
        return accepts;
    }

    @Override
    public void reconcileRecovered(int count) {
        recovered.addAndGet(count);
    }

    @Override
    public void takeoverLoaded(Duration duration) {
        loads.add(duration);
    }

    @Override
    public Registration gauge(Gauge gauge, String label, LongSupplier value) {
        String name = gauge + label;
        gauges.put(name, value);
        return () -> gauges.remove(name, value);
    }

    @Override
    public void close() {
        manager.close();
    }

    /** Keeps the tasks until the test runs them. */
    static final class Work extends AbstractExecutorService {
        private final Queue<Runnable> tasks = new ArrayDeque<>();
        private boolean shutdown;

        @Override
        public synchronized void execute(Runnable task) {
            if (shutdown) {
                throw new java.util.concurrent.RejectedExecutionException();
            }
            tasks.add(task);
        }

        private synchronized Runnable next() {
            return tasks.poll();
        }

        synchronized boolean isIdle() {
            return tasks.isEmpty();
        }

        synchronized int size() {
            return tasks.size();
        }

        void runAll() {
            for (Runnable task = next(); task != null; task = next()) {
                task.run();
            }
        }

        @Override
        public synchronized void shutdown() {
            shutdown = true;
        }

        @Override
        public synchronized List<Runnable> shutdownNow() {
            shutdown = true;
            List<Runnable> left = List.copyOf(tasks);
            tasks.clear();
            return left;
        }

        @Override
        public synchronized boolean isShutdown() {
            return shutdown;
        }

        @Override
        public synchronized boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }
    }
}
