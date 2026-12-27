// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The result of {@link StoragePlugin#cancel}.
 *
 * @param type what happened
 * @param state the current state of the message, null for {@code NOT_FOUND}
 */
public record CancelResult(Type type, MessageState state) {
    /** What happened. */
    public enum Type {
        /** The message was cancelled by this call. */
        CANCELLED,
        /** The message is not pending. Nothing was changed. */
        STATE_CONFLICT,
        /** The message does not exist or has expired. */
        NOT_FOUND
    }
}
