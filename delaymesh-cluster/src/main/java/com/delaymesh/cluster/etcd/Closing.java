// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;

/** The time that is left for closing something. */
final class Closing {
    private final long end = System.nanoTime() + EtcdLimits.CLOSE_TIMEOUT.toNanos();

    /**
     * Waits for the end of a thread, unless it is the current one. Returns early if interrupted.
     */
    void awaitEnd(Thread thread) {
        if (thread == Thread.currentThread()) {
            return;
        }
        long left = end - System.nanoTime();
        if (left <= 0) {
            return;
        }
        try {
            thread.join(Duration.ofNanos(left));
        } catch (InterruptedException e) {
            // Do not wait any longer, also not for others.
            Thread.currentThread().interrupt();
        }
    }
}
