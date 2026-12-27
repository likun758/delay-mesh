// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/** The storage did not answer in time. The operation may or may not have been executed. */
public class StorageTimeoutException extends StorageException {
    /** Creates the exception. The cause is nullable. */
    public StorageTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
