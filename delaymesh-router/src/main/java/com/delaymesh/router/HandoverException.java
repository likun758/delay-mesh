// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

/** The Leader of a time wheel has not returned a result. */
final class HandoverException extends RuntimeException {
    /** What is known about the operation. Except for {@link #UNKNOWN}, it was not executed. */
    enum Failure {
        /** No Leader is known, or it cannot be reached. */
        NO_LEADER,
        /** The time wheel accepts no new messages. */
        RETIRING,
        /** The time wheel is being deleted. */
        DELETING,
        /** The time wheel has been deleted. */
        CLOSED,
        /** The time wheel or its Leader is full. */
        CAPACITY_EXCEEDED,
        /** The Leader cannot reach the storage. */
        STORAGE_UNAVAILABLE,
        /**
         * The operation may have been executed. It must not be repeated with another ID, because
         * this could create a second message.
         */
        UNKNOWN
    }

    private final Failure failure;

    HandoverException(Failure failure, Throwable cause) {
        super(failure.name(), cause);
        this.failure = failure;
    }

    Failure failure() {
        return failure;
    }
}
