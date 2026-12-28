// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.util.HashMap;
import java.util.Map;

/** Remembers what is scheduled. */
final class TestTimeWheel implements TimeWheel {
    static final long EPOCH = 7;

    final Map<String, Long> scheduled = new HashMap<>();
    boolean full;
    private final String id;

    TestTimeWheel(String id) {
        this.id = id;
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public long epoch() {
        return EPOCH;
    }

    @Override
    public boolean hasCapacity() {
        return !full;
    }

    @Override
    public boolean add(ScheduleEntry entry) {
        scheduled.put(entry.messageId(), entry.nextAttemptAt());
        return true;
    }

    @Override
    public void remove(String messageId) {
        scheduled.remove(messageId);
    }

    @Override
    public void start() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void stop() {
        throw new UnsupportedOperationException();
    }
}
