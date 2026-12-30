// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import java.time.Duration;
import java.util.OptionalLong;

/**
 * Decides which failures of a dependency are logged: at most one in 10 seconds. The times are those
 * of {@link System#nanoTime}.
 */
final class Outages {

    private static final long INTERVAL = Duration.ofSeconds(10).toNanos();

    /** Whether a failure has been logged, but no recovery since then. */
    private volatile boolean reported;

    // Guarded by this.
    private boolean everReported;
    private long reportedAt;
    private long failedAt;
    private long suppressed;

    /**
     * A request has failed.
     *
     * @return if this has to be logged, the number of failures since the last one that was
     */
    synchronized OptionalLong failed(long now) {
        failedAt = now;
        if (everReported && now - reportedAt < INTERVAL) {
            suppressed++;
            return OptionalLong.empty();
        }
        everReported = true;
        reportedAt = now;
        reported = true;
        OptionalLong before = OptionalLong.of(suppressed);
        suppressed = 0;
        return before;
    }

    /**
     * A request has succeeded.
     *
     * @param start when it began. One that began before the last failure proves nothing
     * @return whether the recovery has to be logged
     */
    boolean succeeded(long start) {
        // This is the usual case, which should not wait for other threads.
        return reported && isRecovery(start);
    }

    private synchronized boolean isRecovery(long start) {
        if (!reported || start - failedAt < 0) {
            return false;
        }
        reported = false;
        return true;
    }
}
