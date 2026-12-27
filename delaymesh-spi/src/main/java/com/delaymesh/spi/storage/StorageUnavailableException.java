// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/** The storage cannot be reached. The operation was certainly not executed and can be repeated. */
public class StorageUnavailableException extends StorageException {
    /** Creates the exception. The cause is nullable. */
    public StorageUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
