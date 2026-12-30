// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.timewheel.LeaderTimeWheel.Environment;
import java.time.Clock;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Creates and stops the time wheels, which share the threads for the background work. */
final class DefaultTimeWheelManager implements TimeWheelManager {
    private static final Logger log = LoggerFactory.getLogger(DefaultTimeWheelManager.class);

    private static final int WORKERS = 4;
    private static final long CLOSE_TIMEOUT_SECONDS = 4;

    private final StoragePlugin storage;
    private final Clock clock;
    private final ExecutorService workers;
    private final Supplier<TimerBackend> timers;
    private final Environment environment;
    private final ConcurrentMap<String, LeaderTimeWheel> wheels = new ConcurrentHashMap<>();
    private volatile boolean closed;

    /**
     * Creates a manager without time wheels.
     *
     * @param workers runs the background work, and is closed by {@link #close}
     * @param timers called for each takeover, returns a new timer
     */
    DefaultTimeWheelManager(
            StoragePlugin storage,
            DueMessageHandler handler,
            DelayMeshMetrics metrics,
            Clock clock,
            TimeWheelConfig config,
            ExecutorService workers,
            Supplier<TimerBackend> timers) {
        this.storage = storage;
        this.clock = clock;
        this.workers = workers;
        this.timers = timers;
        environment =
                new Environment(
                        storage, handler, metrics, clock, config, workers, this::countEntries);
    }

    /** As daemons, so that a storage that does not respond cannot keep the process alive. */
    static ExecutorService createWorkers() {
        return Executors.newFixedThreadPool(
                WORKERS, Thread.ofPlatform().daemon().name("dm-tw-worker-", 1).factory());
    }

    private long countEntries() {
        return wheels.values().stream().mapToLong(LeaderTimeWheel::size).sum();
    }

    @Override
    public Optional<TimeWheel> find(String twId) {
        return Optional.ofNullable(wheels.get(twId));
    }

    @Override
    public Collection<TimeWheel> all() {
        return List.copyOf(wheels.values());
    }

    @Override
    public void onAcquired(Leadership leadership, SwitchReason reason) {
        checkOpen();
        String twId = leadership.twId();
        long epoch = leadership.epoch();
        LeaderTimeWheel former = wheels.get(twId);
        if (former != null && former.epoch() == epoch) {
            return;
        }
        if (former != null && former.epoch() < epoch && stop(former)) {
            logEvent("timewheel.lost", former);
        }
        long acquiredAt = clock.millis();
        // Rejects an epoch that is smaller than the one of the time wheel.
        storage.takeOver(twId, epoch);
        LeaderTimeWheel wheel =
                new LeaderTimeWheel(
                        twId,
                        epoch,
                        acquiredAt,
                        environment,
                        timers.get(),
                        () -> fence(twId, epoch));
        wheels.put(twId, wheel);
        // Checked after the time wheel was added: either this sees that the manager is closed, or
        // close() sees the time wheel.
        if (closed) {
            stop(wheel);
        }
        checkOpen();
        wheel.start();
        logEvent("timewheel.acquired", wheel);
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("the time wheels are closed");
        }
    }

    @Override
    public void onLost(String twId, long epoch) {
        LeaderTimeWheel wheel = wheels.get(twId);
        if (wheel != null && wheel.epoch() <= epoch && stop(wheel)) {
            logEvent("timewheel.lost", wheel);
        }
    }

    @Override
    public void fence(String twId, long epoch) {
        LeaderTimeWheel wheel = wheels.get(twId);
        if (wheel != null && wheel.epoch() == epoch && stop(wheel)) {
            logEvent("timewheel.fenced", wheel);
        }
    }

    /**
     * Stops and removes a time wheel, in this order: when another thread does the same and finds
     * nothing left to stop, the time wheel must not trigger any more.
     *
     * @return whether this has removed it, which is true for only one of several threads
     */
    private boolean stop(LeaderTimeWheel wheel) {
        wheel.stop();
        return wheels.remove(wheel.id(), wheel);
    }

    private static void logEvent(String event, LeaderTimeWheel wheel) {
        log.atInfo()
                .addKeyValue("event", event)
                .addKeyValue("tw_id", wheel.id())
                .addKeyValue("epoch", wheel.epoch())
                .log("Time wheel {}, epoch {}", wheel.id(), wheel.epoch());
    }

    @Override
    public void close() {
        closed = true;
        wheels.values().forEach(this::stop);
        // The remaining work is only for time wheels that have been stopped.
        workers.shutdownNow();
        try {
            if (!workers.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("Closed, although the storage has not responded yet");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
