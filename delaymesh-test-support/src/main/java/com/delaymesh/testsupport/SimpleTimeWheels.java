// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Time wheels without background threads, for tests only: {@link #runUntilIdle} loads and triggers
 * messages in the calling thread. Thread-safe.
 */
public final class SimpleTimeWheels implements TimeWheelStage {
    private static final long HOUR = Duration.ofHours(1).toMillis();
    private static final long UNFINISHED_RETENTION = Duration.ofDays(7).toMillis();

    private final StoragePlugin storage;
    private final DueMessageHandler handler;
    private final Clock clock;
    private final ConcurrentMap<String, Wheel> wheels = new ConcurrentHashMap<>();
    private final Registry registry = new Registry();
    private final Listener listener = new Listener();

    public SimpleTimeWheels(StoragePlugin storage, DueMessageHandler handler, Clock clock) {
        this.storage = storage;
        this.handler = handler;
        this.clock = clock;
    }

    @Override
    public TimeWheelRegistry registry() {
        return registry;
    }

    @Override
    public LeadershipListener listener() {
        return listener;
    }

    @Override
    public void runUntilIdle() {
        for (Wheel wheel : wheels.values()) {
            wheel.advanceHorizon();
            wheel.load();
            wheel.triggerDue();
        }
    }

    @Override
    public void close() {
        wheels.values().forEach(this::stopAndRemove);
    }

    private void stopAndRemove(Wheel wheel) {
        // In this order, so that nobody finds the time wheel missing while it still triggers.
        wheel.stop();
        wheels.remove(wheel.id(), wheel);
    }

    /** Returns the end of the hour after the current one. */
    private long currentHorizon() {
        return (Math.floorDiv(clock.millis(), HOUR) + 2) * HOUR;
    }

    private final class Registry implements TimeWheelRegistry {
        @Override
        public Optional<TimeWheel> find(String twId) {
            return Optional.ofNullable(wheels.get(twId));
        }

        @Override
        public Collection<TimeWheel> all() {
            return List.copyOf(wheels.values());
        }

        @Override
        public void fence(String twId, long epoch) {
            Wheel wheel = wheels.get(twId);
            if (wheel != null && wheel.epoch() == epoch) {
                stopAndRemove(wheel);
            }
        }
    }

    private final class Listener implements LeadershipListener {
        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            String twId = leadership.twId();
            long epoch = leadership.epoch();
            Wheel former = wheels.get(twId);
            if (former != null && former.epoch() == epoch) {
                return;
            }
            if (former != null && former.epoch() < epoch) {
                stopAndRemove(former);
            }
            // Rejects an epoch that is smaller than the one of the time wheel.
            storage.takeOver(twId, epoch);
            Wheel wheel = new Wheel(twId, epoch);
            wheels.put(twId, wheel);
            try {
                wheel.load();
            } catch (RuntimeException e) {
                stopAndRemove(wheel);
                throw e;
            }
        }

        @Override
        public void onLost(String twId, long epoch) {
            Wheel wheel = wheels.get(twId);
            if (wheel != null && wheel.epoch() <= epoch) {
                stopAndRemove(wheel);
            }
        }
    }

    private final class Wheel implements TimeWheel {
        private final String id;
        private final long epoch;

        /** Protects all fields below. Never held while calling the storage or the handler. */
        private final ReentrantLock lock = new ReentrantLock();

        private final Condition triggered = lock.newCondition();
        private final Map<String, ScheduleEntry> entries = new HashMap<>();

        /** The threads that are calling the handler. */
        private final List<Thread> triggering = new ArrayList<>();

        /** Messages due from here on are not accepted, but loaded later. */
        private long horizon;

        /** The start of the next load. Before the horizon only until the load has begun. */
        private long nextLoadFrom;

        private boolean stopped;

        private Wheel(String id, long epoch) {
            this.id = id;
            this.epoch = epoch;
            horizon = currentHorizon();
            nextLoadFrom = clock.millis() - UNFINISHED_RETENTION;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public long epoch() {
            return epoch;
        }

        @Override
        public boolean hasCapacity() {
            return true;
        }

        @Override
        public boolean add(ScheduleEntry entry) {
            lock.lock();
            try {
                if (stopped || entry.nextAttemptAt() >= horizon) {
                    return false;
                }
                entries.put(entry.messageId(), entry);
                return true;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void remove(String messageId) {
            lock.lock();
            try {
                entries.remove(messageId);
            } finally {
                lock.unlock();
            }
        }

        /** Does nothing, because there is no background thread to start. */
        @Override
        public void start() {}

        @Override
        public void stop() {
            lock.lock();
            try {
                stopped = true;
                entries.clear();
                // Waiting for the own thread, which may stop the time wheel from the handler, would
                // never end.
                while (triggering.stream().anyMatch(t -> t != Thread.currentThread())) {
                    triggered.awaitUninterruptibly();
                }
            } finally {
                lock.unlock();
            }
        }

        private void advanceHorizon() {
            lock.lock();
            try {
                horizon = Math.max(horizon, currentHorizon());
            } finally {
                lock.unlock();
            }
        }

        /** Loads the messages up to the horizon that have not been loaded yet. */
        private void load() {
            TimeRange range = beginLoad();
            if (range.fromInclusive() == range.toExclusive()) {
                return;
            }
            try {
                storage.scanPending(id, range, this::addLoaded);
            } catch (RuntimeException e) {
                loadAgainFrom(range.fromInclusive());
                throw e;
            }
        }

        private TimeRange beginLoad() {
            lock.lock();
            try {
                TimeRange range = new TimeRange(nextLoadFrom, horizon);
                nextLoadFrom = horizon;
                return range;
            } finally {
                lock.unlock();
            }
        }

        private void loadAgainFrom(long time) {
            lock.lock();
            try {
                nextLoadFrom = Math.min(nextLoadFrom, time);
            } finally {
                lock.unlock();
            }
        }

        private void addLoaded(ScheduleEntry entry) {
            lock.lock();
            try {
                if (!stopped) {
                    // An entry that was added during the scan is newer than the scanned one.
                    entries.putIfAbsent(entry.messageId(), entry);
                }
            } finally {
                lock.unlock();
            }
        }

        private void triggerDue() {
            Optional<ScheduleEntry> due = beginTrigger();
            while (due.isPresent()) {
                try {
                    // If it returns false, the delivery already has the message.
                    handler.onDue(due.get());
                } finally {
                    endTrigger();
                }
                due = beginTrigger();
            }
        }

        /** Takes the earliest message that is due. {@link #stop} waits until its trigger ends. */
        private Optional<ScheduleEntry> beginTrigger() {
            lock.lock();
            try {
                long now = clock.millis();
                Optional<ScheduleEntry> due =
                        entries.values().stream()
                                .filter(entry -> entry.nextAttemptAt() <= now)
                                .min(Comparator.comparingLong(ScheduleEntry::nextAttemptAt));
                due.ifPresent(entry -> {
                    entries.remove(entry.messageId());
                    triggering.add(Thread.currentThread());
                });
                return due;
            } finally {
                lock.unlock();
            }
        }

        private void endTrigger() {
            lock.lock();
            try {
                triggering.remove(Thread.currentThread());
                triggered.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }
}
