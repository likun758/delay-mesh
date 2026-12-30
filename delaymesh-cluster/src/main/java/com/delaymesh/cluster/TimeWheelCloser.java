// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Clock;

/** Closes time wheels forever in the storage, on behalf of their Leader. Thread-safe. */
final class TimeWheelCloser {
    private final StoragePlugin storage;
    private final Clock clock;

    TimeWheelCloser(StoragePlugin storage, Clock clock) {
        this.storage = storage;
        this.clock = clock;
    }

    /** Returns whether a time wheel has no messages, and nobody can ask for a former one. */
    static boolean isUnused(TimeWheelStat stat, Clock clock) {
        return stat.pending() == 0
                && stat.inflight() == 0
                && stat.latestStateExpiry() < clock.millis();
    }

    /**
     * Closes a time wheel if it is not used any more.
     *
     * @param epoch the epoch of the Leader
     * @return whether it is closed
     * @throws com.delaymesh.spi.storage.StorageException if it is not known, or if there is another
     *     Leader
     */
    boolean closeIfUnused(String twId, long epoch) {
        // The result of an earlier attempt may have been unknown.
        if (isClosed(twId)) {
            return true;
        }
        // The counts may be slightly off, unless they are corrected first.
        if (storage.recount(twId, epoch) > 0 || !isUnused(storage.stat(twId), clock)) {
            return false;
        }
        storage.takeOver(twId, StoragePlugin.CLOSED_EPOCH);
        return true;
    }

    /**
     * @throws com.delaymesh.spi.storage.StorageException if it is not known
     */
    boolean isClosed(String twId) {
        return storage.currentEpoch(twId) == StoragePlugin.CLOSED_EPOCH;
    }
}
