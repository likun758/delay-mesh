// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

/**
 * Limits how often something that fails again and again is logged: once in 10 seconds. Not
 * thread-safe.
 */
final class FailureLimit {

    private static final long INTERVAL_MILLIS = 10_000;

    /** Null before the first failure. */
    private Long loggedAt;

    /**
     * Returns whether a failure may be logged, and expects that this happens then.
     *
     * @param now the current time in Unix milliseconds
     */
    boolean mayLog(long now) {
        // The clock may have been set back, even by hours.
        if (loggedAt != null && Math.abs(now - loggedAt) < INTERVAL_MILLIS) {
            return false;
        }
        loggedAt = now;
        return true;
    }
}
