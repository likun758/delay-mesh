// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

/** A call to another node has failed without a result. */
public class LeaderCallException extends RuntimeException {
    private final boolean maybeExecuted;

    public LeaderCallException(boolean maybeExecuted, Throwable cause) {
        super("call to leader failed", cause);
        this.maybeExecuted = maybeExecuted;
    }

    /**
     * Returns false only if the operation has certainly not been executed. Otherwise it must not be
     * repeated with another {@code message_id}, because this could create a second message.
     */
    public boolean maybeExecuted() {
        return maybeExecuted;
    }
}
