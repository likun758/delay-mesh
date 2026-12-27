// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import java.util.Optional;

/** The node that was asked has rejected the operation. */
public class LeaderRejectedException extends RuntimeException {
    /** Why the operation was rejected. */
    public enum Reason {
        /** The node is not the Leader of the time wheel. */
        NOT_LEADER,
        /** The time wheel is being retired and accepts no new messages. */
        RETIRING,
        /** The time wheel is being deleted. */
        DELETING,
        /** The time wheel has been closed on this node. */
        CLOSED,
        /** The time wheel or the node is full. */
        CAPACITY_EXCEEDED,
        /** The storage cannot be reached. Nothing was written. */
        STORAGE_UNAVAILABLE,
        /** The storage did not answer in time, so the operation may have been executed. */
        STORAGE_TIMEOUT
    }

    private final Reason reason;
    private final transient Leadership leadership;
    private final transient HashRing ring;

    /**
     * @param reason why the operation was rejected
     * @param leadership the Leader that the rejecting node knows, nullable
     * @param ring the hash ring that the rejecting node knows, nullable
     */
    public LeaderRejectedException(Reason reason, Leadership leadership, HashRing ring) {
        super("rejected by leader: " + reason);
        this.reason = reason;
        this.leadership = leadership;
        this.ring = ring;
    }

    public Reason reason() {
        return reason;
    }

    /** Returns the Leader that the rejecting node knows. */
    public Optional<Leadership> leadership() {
        return Optional.ofNullable(leadership);
    }

    /** Returns the hash ring that the rejecting node knows. */
    public Optional<HashRing> ring() {
        return Optional.ofNullable(ring);
    }

    /** Returns false only if the operation has certainly not been executed. */
    public boolean maybeExecuted() {
        return reason == Reason.STORAGE_TIMEOUT;
    }
}
