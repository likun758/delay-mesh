// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Finds messages in the storage that should have been triggered long ago, and corrects the number
 * of pending messages.
 *
 * <p>The intervals are counted in minutes of the timer, so that they do not depend on adjustments
 * of the clock. What is due while the former run has not ended is made up for by the next one.
 *
 * <p>{@link #minutePassed} may be called at any time, the other methods only by one thread at a
 * time.
 */
final class Reconciler {
    private static final long MINUTES_PER_HOUR = Duration.ofHours(1).toMinutes();
    private static final long MINUTES_PER_DAY = Duration.ofDays(1).toMinutes();

    /** Messages that became due later may still be on their way to the delivery. */
    private static final long GRACE_MILLIS = Duration.ofSeconds(10).toMillis();

    private static final long RECENT_MILLIS = Duration.ofHours(2).toMillis();
    private static final long ALL_MILLIS = Duration.ofDays(7).toMillis();

    private final String twId;
    private final long epoch;
    private final StoragePlugin storage;
    private final Registrations registrations;
    private final DelayMeshMetrics metrics;
    private final Clock clock;

    private final AtomicLong minutes = new AtomicLong();
    private long lastFullScan;
    private long lastRecount;
    private boolean recounted;

    Reconciler(
            String twId,
            long epoch,
            StoragePlugin storage,
            Registrations registrations,
            DelayMeshMetrics metrics,
            Clock clock) {
        this.twId = twId;
        this.epoch = epoch;
        this.storage = storage;
        this.registrations = registrations;
        this.metrics = metrics;
        this.clock = clock;
    }

    void minutePassed() {
        minutes.incrementAndGet();
    }

    /** Triggers overdue messages: of the last 2 hours, and once per hour of the last 7 days. */
    void reconcile() {
        long minute = minutes.get();
        boolean full = minute - lastFullScan >= MINUTES_PER_HOUR;
        if (full) {
            lastFullScan = minute;
        }
        long now = clock.millis();
        TimeRange range =
                new TimeRange(now - (full ? ALL_MILLIS : RECENT_MILLIS), now - GRACE_MILLIS);
        AtomicInteger recovered = new AtomicInteger();
        try {
            storage.scanPending(
                    twId,
                    range,
                    entry -> {
                        if (registrations.recover(entry)) {
                            recovered.incrementAndGet();
                        }
                    });
        } finally {
            // Also counts what was found before a failure.
            if (recovered.get() > 0) {
                metrics.reconcileRecovered(recovered.get());
            }
        }
    }

    /** Lets the storage count again, once per day and until it has succeeded for the first time. */
    void recountIfDue() {
        long minute = minutes.get();
        if (!recounted || minute - lastRecount >= MINUTES_PER_DAY) {
            lastRecount = minute;
            storage.recount(twId, epoch);
            recounted = true;
        }
    }
}
