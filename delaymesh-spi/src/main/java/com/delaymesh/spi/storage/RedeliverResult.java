// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The result of {@link StoragePlugin#redeliver}.
 *
 * @param type what happened
 * @param state the current state of the message, null for {@code NOT_FOUND}
 */
public record RedeliverResult(Type type, MessageState state) {
    /** What happened. */
    public enum Type {
        /** The message is pending again. */
        REDELIVERED,
        /** The message has not failed. Nothing was changed. */
        STATE_CONFLICT,
        /** The message does not exist or has expired. */
        NOT_FOUND
    }
}
