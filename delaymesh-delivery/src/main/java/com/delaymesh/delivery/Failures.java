// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.spi.storage.StorageException;

/** Prepares exceptions for the log. */
final class Failures {
    private Failures() {}

    /** Returns whether the storage does not work, rather than something in this process. */
    static boolean isOfStorage(Throwable failure) {
        return failure instanceof StorageException;
    }

    /**
     * Returns an exception for the log with the type and the stack trace of another one. Its
     * message could contain the payload, the sink_config or a response.
     */
    static Throwable withoutMessage(Throwable failure) {
        Throwable copy = new IllegalStateException(failure.getClass().getName());
        copy.setStackTrace(failure.getStackTrace());
        return copy;
    }
}
