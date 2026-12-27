// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.MessageRef;
import java.util.Optional;
import java.util.Set;

/** Finds the time wheel of a message. Thread-safe. */
public interface Router {
    /**
     * Selects the time wheel of a new message.
     *
     * @param excluded time wheels that have been tried already or are full
     * @return the number of the time wheel, or empty if none is left
     */
    Optional<String> select(long snowflake, Set<String> excluded);

    /**
     * Reads the time wheel from a {@code message_id}, without using the hash ring.
     *
     * @throws IllegalArgumentException if the ID is malformed
     */
    MessageRef resolve(String messageId);
}
