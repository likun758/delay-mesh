// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.ScheduleEntry;

/**
 * Adds messages to their time wheels. Those are looked up each time: when this node is no longer
 * the Leader, the new one loads the message from the storage.
 */
record Schedule(TimeWheelRegistry timeWheels) {
    /**
     * Schedules a message. Its registration in {@link DueMessages} must have been removed before,
     * because the time wheel may trigger it before this returns.
     */
    void add(MessageRef ref, long nextAttemptAt) {
        ScheduleEntry entry = new ScheduleEntry(ref.messageId(), nextAttemptAt);
        timeWheels.find(ref.twId()).ifPresent(timeWheel -> timeWheel.add(entry));
    }
}
