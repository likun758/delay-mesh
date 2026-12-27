// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.util.ArrayList;
import java.util.List;

/** Records the messages that are due, whether it accepts them or not. Thread-safe. */
public final class RecordingDueMessageHandler implements DueMessageHandler {
    private final List<ScheduleEntry> entries = new ArrayList<>();
    private volatile boolean accepting = true;

    public RecordingDueMessageHandler() {}

    /** Returns a copy of all entries in the order in which they arrived. */
    public List<ScheduleEntry> entries() {
        synchronized (entries) {
            return List.copyOf(entries);
        }
    }

    /** Sets what {@link #onDue} returns, {@code true} by default. */
    public void setAccepting(boolean accepting) {
        this.accepting = accepting;
    }

    @Override
    public boolean onDue(ScheduleEntry entry) {
        synchronized (entries) {
            entries.add(entry);
        }
        return accepting;
    }
}
