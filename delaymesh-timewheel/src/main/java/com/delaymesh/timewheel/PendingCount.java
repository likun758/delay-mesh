// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.spi.storage.StoragePlugin;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Estimates the number of pending messages of a time wheel: the last count of the storage, and what
 * has been added since. Thread-safe, except that only one thread at a time may call {@link
 * #refresh}.
 */
final class PendingCount {
    private final StoragePlugin storage;
    private final String twId;
    private final AtomicLong added = new AtomicLong();
    private volatile Count last = new Count(0, 0);

    /**
     * A count of the storage.
     *
     * @param addedBefore the value of {@link #added} when the count began
     */
    private record Count(long pending, long addedBefore) {}

    PendingCount(StoragePlugin storage, String twId) {
        this.storage = storage;
        this.twId = twId;
    }

    void messageAdded() {
        added.incrementAndGet();
    }

    /** Reads the count of the storage. If that fails, the former one stays in effect. */
    void refresh() {
        // Before the storage counts. A message that is added meanwhile may be counted twice until
        // the next time, but is never missing.
        long addedBefore = added.get();
        last = new Count(storage.stat(twId).pending(), addedBefore);
    }

    /** Returns the last count of the storage, 0 if there is none. */
    long last() {
        return last.pending();
    }

    long estimate() {
        Count count = last;
        return count.pending() + added.get() - count.addedBefore();
    }
}
