// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import java.time.Clock;
import java.time.Duration;
import java.util.function.LongSupplier;

/**
 * Loads the messages of a time wheel up to its horizon, hour by hour. The horizon has to move
 * before the storage is read: a message that is written too late to be found is then registered by
 * the one who submits it.
 *
 * <p>Only one thread at a time may call {@link #load}. The other methods are thread-safe.
 */
final class Loader {
    static final long HOUR_MILLIS = Duration.ofHours(1).toMillis();

    /** The storage keeps unfinished messages for this long after they were due. */
    private static final long RETENTION_MILLIS = Duration.ofDays(7).toMillis();

    private final String twId;
    private final StoragePlugin storage;
    private final Registrations registrations;
    private final DelayMeshMetrics metrics;
    private final Clock clock;
    private final LongSupplier horizon;
    private final long acquiredAt;

    /** Everything due before has been loaded. */
    private volatile long loadedUntil;

    /** Whether the horizon has been reached once. */
    private volatile boolean takeoverLoaded;

    private volatile boolean paused;

    Loader(
            String twId,
            StoragePlugin storage,
            Registrations registrations,
            DelayMeshMetrics metrics,
            Clock clock,
            LongSupplier horizon,
            long acquiredAt) {
        this.twId = twId;
        this.storage = storage;
        this.registrations = registrations;
        this.metrics = metrics;
        this.clock = clock;
        this.horizon = horizon;
        this.acquiredAt = acquiredAt;
        loadedUntil = acquiredAt - RETENTION_MILLIS;
    }

    /**
     * Loads what is missing. After a failure, the next call continues with the hour that failed.
     *
     * @return whether there was anything to load
     */
    boolean load() {
        if (paused || loadedUntil >= horizon.getAsLong()) {
            return false;
        }
        while (loadedUntil < horizon.getAsLong()) {
            if (registrations.isStopped()) {
                return false;
            }
            long endOfHour = (Math.floorDiv(loadedUntil, HOUR_MILLIS) + 1) * HOUR_MILLIS;
            storage.scanPending(
                    twId, new TimeRange(loadedUntil, endOfHour), registrations::addIfAbsent);
            loadedUntil = endOfHour;
        }
        if (!takeoverLoaded && !registrations.isStopped()) {
            takeoverLoaded = true;
            metrics.takeoverLoaded(Duration.ofMillis(Math.max(0, clock.millis() - acquiredAt)));
        }
        return true;
    }

    /** Makes {@link #load} do nothing until {@link #resume}. */
    void pause() {
        paused = true;
    }

    void resume() {
        paused = false;
    }

    /** Returns how far ahead messages are loaded, 0 until the first load is complete. */
    long secondsAhead() {
        return takeoverLoaded ? Math.max(0, loadedUntil - clock.millis()) / 1_000 : 0;
    }
}
