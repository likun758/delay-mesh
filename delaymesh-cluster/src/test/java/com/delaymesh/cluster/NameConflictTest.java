// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class NameConflictTest {
    private final ManualClock clock = new ManualClock();
    private final NameConflict conflict = new NameConflict(clock);

    @Test
    void lastsTooLongAfterThirtySeconds() {
        clock.advance(Duration.ofMinutes(1));
        assertFalse(conflict.lastsTooLong());
        clock.advance(Duration.ofSeconds(30));
        assertFalse(conflict.lastsTooLong());
        clock.advance(Duration.ofMillis(1));
        assertTrue(conflict.lastsTooLong());
    }

    @Test
    void theTimeWithoutAConnectionDoesNotCount() {
        assertFalse(conflict.lastsTooLong());
        clock.advance(Duration.ofSeconds(20));
        assertFalse(conflict.lastsTooLong());
        conflict.pause();
        clock.advance(Duration.ofHours(1));
        assertFalse(conflict.lastsTooLong());
        clock.advance(Duration.ofSeconds(11));
        assertTrue(conflict.lastsTooLong());
    }

    @Test
    void aClockThatIsSetBackDoesNoHarm() {
        assertFalse(conflict.lastsTooLong());
        clock.advance(Duration.ofHours(-1));
        assertFalse(conflict.lastsTooLong());
        clock.advance(Duration.ofSeconds(31));
        assertTrue(conflict.lastsTooLong());
    }
}
