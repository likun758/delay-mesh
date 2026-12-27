// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.storage.ScheduleEntry;

/** Receives the messages that are due. Thread-safe. */
public interface DueMessageHandler {
    /**
     * Accepts a message that is due. Must return immediately and not perform I/O.
     *
     * @return {@code false} if the message is already waiting or being delivered
     */
    boolean onDue(ScheduleEntry entry);
}
