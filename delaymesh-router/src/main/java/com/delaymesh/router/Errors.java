// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;

/** The errors that a request can end with. They tell the caller nothing about the cluster. */
final class Errors {
    private Errors() {}

    /** Converts the failure of an operation that is not tried any further. */
    static DelayMeshException of(HandoverException e) {
        return switch (e.failure()) {
            case NO_LEADER, RETIRING, DELETING, CLOSED -> leaderUnavailable();
            case CAPACITY_EXCEEDED -> capacityExceeded();
            case STORAGE_UNAVAILABLE -> storageUnavailable();
            case UNKNOWN ->
                    new DelayMeshException(
                            ErrorCode.STORAGE_UNAVAILABLE,
                            "the result is not known: the request may have been executed");
        };
    }

    static DelayMeshException leaderUnavailable() {
        return new DelayMeshException(
                ErrorCode.LEADER_UNAVAILABLE,
                "the node responsible for the message is not available at the moment");
    }

    static DelayMeshException controllerUnavailable() {
        return new DelayMeshException(
                ErrorCode.LEADER_UNAVAILABLE,
                "the Controller has not answered, or there is none: try again");
    }

    static DelayMeshException nodeCountMismatch(int actual) {
        return new DelayMeshException(
                ErrorCode.NODE_COUNT_MISMATCH,
                "the number of nodes that are ready is "
                        + actual
                        + "; node_count must be the same, and no other node may be registered");
    }

    static DelayMeshException capacityExceeded() {
        return new DelayMeshException(
                ErrorCode.CAPACITY_EXCEEDED, "too many messages are waiting for their delivery");
    }

    static DelayMeshException storageUnavailable() {
        return new DelayMeshException(
                ErrorCode.STORAGE_UNAVAILABLE, "the storage is not available at the moment");
    }

    static DelayMeshException invalidDeliverAt(String message) {
        return new DelayMeshException(ErrorCode.INVALID_DELIVER_AT, message);
    }

    /**
     * Returns an exception for the log with the type and the stack trace of another one. Its
     * message could contain the payload or the sink_config.
     */
    static Throwable withoutMessage(Throwable failure) {
        Throwable copy = new IllegalStateException(failure.getClass().getName());
        copy.setStackTrace(failure.getStackTrace());
        return copy;
    }
}
