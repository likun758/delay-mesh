// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Adds messages to the index of the list that are missing there. For each time wheel that this node
 * leads, it writes all messages again that are due soon: after taking over, then every hour, and
 * sooner if some are known to be missing.
 *
 * <p>The time that a scan returns differs from {@code deliver_at} after a retry. The list ignores
 * such entries, and existing ones are not changed.
 */
final class ListIndexRepair implements LeadershipListener, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ListIndexRepair.class);
    private static final long INTERVAL_MILLIS = Duration.ofHours(1).toMillis();
    private static final long RETRY_MILLIS = Duration.ofMinutes(1).toMillis();
    private static final long RANGE_MILLIS = Duration.ofHours(2).toMillis();
    private static final long CLOSE_TIMEOUT_SECONDS = 5;

    private final StoragePlugin storage;
    private final MessageQueries queries;
    private final Clock clock;
    private final ScheduledExecutorService thread =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("dm-server-list-repair").factory());

    /** The time wheels that this node leads. Guarded by itself. */
    private final Map<String, Schedule> schedules = new HashMap<>();

    /** When a time wheel is next. */
    private static final class Schedule {
        private final long epoch;
        private long nextAt;

        Schedule(long epoch, long nextAt) {
            this.epoch = epoch;
            this.nextAt = nextAt;
        }

        void notAfter(long time) {
            nextAt = Math.min(nextAt, time);
        }
    }

    ListIndexRepair(StoragePlugin storage, MessageQueries queries, Clock clock) {
        this.storage = storage;
        this.queries = queries;
        this.clock = clock;
    }

    void start() {
        thread.scheduleWithFixedDelay(this::repairDue, 1, 1, TimeUnit.SECONDS);
    }

    @Override
    public void onAcquired(Leadership leadership, SwitchReason reason) {
        synchronized (schedules) {
            schedules.put(leadership.twId(), new Schedule(leadership.epoch(), clock.millis()));
        }
    }

    @Override
    public void onLost(String twId, long epoch) {
        synchronized (schedules) {
            schedules.computeIfPresent(
                    twId, (id, schedule) -> epoch < schedule.epoch ? schedule : null);
        }
    }

    /**
     * Messages of this time wheel are missing. If another node leads it, that node adds them within
     * an hour.
     */
    void missing(String twId) {
        synchronized (schedules) {
            Schedule schedule = schedules.get(twId);
            if (schedule != null) {
                schedule.notAfter(clock.millis() + RETRY_MILLIS);
            }
        }
    }

    /** Repairs all time wheels whose time has come, one after the other. */
    void repairDue() {
        List<String> twIds;
        synchronized (schedules) {
            twIds = List.copyOf(schedules.keySet());
        }
        for (String twId : twIds) {
            Schedule schedule = begin(twId);
            if (schedule != null && !Thread.currentThread().isInterrupted()) {
                boolean complete = repair(twId);
                synchronized (schedules) {
                    if (!complete) {
                        schedule.notAfter(clock.millis() + RETRY_MILLIS);
                    }
                }
            }
        }
    }

    /**
     * Returns null if it is too early. Otherwise plans the next time already, so that messages that
     * are reported from now on lead to an earlier one.
     */
    private Schedule begin(String twId) {
        synchronized (schedules) {
            Schedule schedule = schedules.get(twId);
            long now = clock.millis();
            if (schedule == null || schedule.nextAt > now) {
                return null;
            }
            schedule.nextAt = now + INTERVAL_MILLIS;
            return schedule;
        }
    }

    private boolean repair(String twId) {
        long now = clock.millis();
        List<IndexEntry> batch = new ArrayList<>();
        try {
            storage.scanPending(
                    twId,
                    new TimeRange(now, now + RANGE_MILLIS),
                    found -> {
                        batch.add(new IndexEntry(found.messageId(), found.nextAttemptAt()));
                        if (batch.size() == ListIndexQueue.MAX_BATCH) {
                            queries.index(List.copyOf(batch));
                            batch.clear();
                        }
                    });
            if (!batch.isEmpty()) {
                queries.index(batch);
            }
            return true;
        } catch (StorageException e) {
            // Failures of the storage are logged where they are observed.
            LOG.debug("Repairing the index of the list has failed: {}", e.getClass().getName());
        } catch (RuntimeException e) {
            LOG.atError()
                    .addKeyValue("tw_id", twId)
                    .setCause(e)
                    .log("Repairing the index of the list has failed unexpectedly");
        }
        return false;
    }

    @Override
    public void close() {
        thread.shutdownNow();
        try {
            if (!thread.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                LOG.warn("Closed, although the index of the list is still being repaired");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
