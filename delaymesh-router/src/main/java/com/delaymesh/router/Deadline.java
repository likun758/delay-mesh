// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import java.time.Duration;
import java.util.function.LongSupplier;

/**
 * Until when a request may begin another step: an access to the storage, a call to a Leader or the
 * change to another time wheel. A step that has begun is never interrupted, because this could only
 * turn a known result into an unknown one. A step takes up to 3 seconds, so a request ends within
 * 10 seconds.
 */
final class Deadline {
    private static final long LIMIT_NANOS = Duration.ofSeconds(6).toNanos();

    private final LongSupplier nanoTime;
    private final long start;

    /** The request begins now. */
    Deadline(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.start = nanoTime.getAsLong();
    }

    boolean hasPassed() {
        return nanoTime.getAsLong() - start >= LIMIT_NANOS;
    }
}
