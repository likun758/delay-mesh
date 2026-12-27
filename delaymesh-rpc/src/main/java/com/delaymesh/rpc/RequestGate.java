// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** Limits how many operations run at the same time, and waits for them when closing. */
final class RequestGate {
    private final int capacity;
    private final Semaphore places;
    private volatile boolean closed;

    RequestGate(int capacity) {
        this.capacity = capacity;
        this.places = new Semaphore(capacity);
    }

    /** Returns whether an operation may run. If so, {@link #leave} has to follow. */
    boolean tryEnter() {
        if (!places.tryAcquire()) {
            return false;
        }
        // Checked with a place taken: either this sees that the gate is closed, or awaitEmpty
        // waits.
        if (closed) {
            places.release();
            return false;
        }
        return true;
    }

    void leave() {
        places.release();
    }

    /** Lets no further operation run. */
    void close() {
        closed = true;
    }

    /**
     * Waits until no operation runs. To be called after {@link #close}, and not again once it has
     * returned true.
     */
    boolean awaitEmpty(long nanos) throws InterruptedException {
        return places.tryAcquire(capacity, nanos, TimeUnit.NANOSECONDS);
    }
}
