// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.ScheduleEntry;
import java.util.List;
import org.junit.jupiter.api.Test;

class RecordingDueMessageHandlerTest {

    @Test
    void recordsEntriesWhetherItAcceptsThemOrNot() {
        RecordingDueMessageHandler handler = new RecordingDueMessageHandler();
        ScheduleEntry first = new ScheduleEntry("1-1", 1);
        ScheduleEntry second = new ScheduleEntry("1-2", 2);
        assertTrue(handler.onDue(first));
        List<ScheduleEntry> entries = handler.entries();
        handler.setAccepting(false);
        assertFalse(handler.onDue(second));
        assertEquals(List.of(first), entries);
        assertEquals(List.of(first, second), handler.entries());
    }
}
