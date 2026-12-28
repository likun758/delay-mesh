// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.spi.MessageRef;

/**
 * The registration of a message that is due. Compared by identity: after a recovery there may be a
 * newer one for the same message, which the end of the former delivery must not remove.
 */
final class DueMessage {
    private final MessageRef ref;
    private volatile boolean started;
    private volatile long epoch;

    DueMessage(MessageRef ref) {
        this.ref = ref;
    }

    MessageRef ref() {
        return ref;
    }

    /** Returns whether it is being delivered, and holds the permits for this. */
    boolean isStarted() {
        return started;
    }

    void setStarted(boolean started) {
        this.started = started;
    }

    /** Returns the epoch in which it was to be claimed, or 0 before this. */
    long epoch() {
        return epoch;
    }

    void setEpoch(long epoch) {
        this.epoch = epoch;
    }
}
