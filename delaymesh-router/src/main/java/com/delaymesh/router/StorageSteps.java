// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.spi.storage.StorageException;
import java.util.function.Supplier;

/** Accesses the storage as a step of a request. */
final class StorageSteps {
    private StorageSteps() {}

    /**
     * Runs an operation that may be repeated, so that it does not matter whether it has been
     * executed if it fails.
     *
     * @throws DelayMeshException if it fails, or if there is no time left to begin it
     */
    static <T> T run(Deadline deadline, Supplier<T> operation) {
        if (deadline.hasPassed()) {
            throw Errors.storageUnavailable();
        }
        try {
            return operation.get();
        } catch (StorageException e) {
            throw Errors.storageUnavailable();
        }
    }
}
