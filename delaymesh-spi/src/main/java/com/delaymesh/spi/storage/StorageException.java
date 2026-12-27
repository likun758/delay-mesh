// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * An operation of the storage has failed. The subclass tells whether it may have been executed.
 *
 * <p>Messages of these exceptions contain neither payloads nor sink configurations nor passwords.
 */
public abstract class StorageException extends RuntimeException {
    /** Creates the exception. The cause is nullable. */
    protected StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
