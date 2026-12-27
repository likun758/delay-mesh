// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The epoch of a write is over, because another node has taken over the time wheel or because the
 * time wheel is closed. The operation was not executed, and the caller must stop the time wheel.
 */
public class StaleEpochException extends StorageException {
    private final long currentEpoch;

    /**
     * Creates the exception.
     *
     * @param twId the time wheel
     * @param epoch the epoch of the write
     * @param currentEpoch the epoch of the time wheel; {@link StoragePlugin#CLOSED_EPOCH} if it is
     *     closed or unknown
     */
    public StaleEpochException(String twId, long epoch, long currentEpoch) {
        super("time wheel " + twId + ": epoch " + epoch + " < " + currentEpoch, null);
        this.currentEpoch = currentEpoch;
    }

    /** Returns whether the time wheel is closed forever, so that no epoch is accepted any more. */
    public boolean isClosed() {
        return currentEpoch == StoragePlugin.CLOSED_EPOCH;
    }
}
