// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import java.util.concurrent.TimeUnit;

/**
 * Waits for the end of a forced close, which must not be cut short when a thread is interrupted.
 */
final class Uninterruptible {
    /** Waits up to the given number of nanoseconds, and returns whether it was successful. */
    interface Wait {
        boolean await(long nanos) throws InterruptedException;
    }

    private Uninterruptible() {}

    /** Waits even if the thread is interrupted. The interrupt is restored afterwards. */
    static boolean await(long limit, TimeUnit unit, Wait wait) {
        long end = System.nanoTime() + unit.toNanos(limit);
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    return wait.await(end - System.nanoTime());
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
