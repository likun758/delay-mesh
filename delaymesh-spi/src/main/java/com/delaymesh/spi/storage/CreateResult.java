// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

/**
 * The result of {@link StoragePlugin#create}.
 *
 * @param type what happened
 * @param state the state of the new or existing message, null for {@code ID_CONFLICT}
 */
public record CreateResult(Type type, MessageState state) {
    /** What happened. */
    public enum Type {
        /** The message was created. */
        CREATED,
        /** The message already exists, because the same request was submitted before. */
        DUPLICATE,
        /** The ID belongs to another message. */
        ID_CONFLICT
    }
}
