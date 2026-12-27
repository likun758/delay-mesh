// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

class MutableClockTest {

    private final MutableClock clock = new MutableClock(Instant.EPOCH);

    @Test
    void movesForwardsAndBackwards() {
        assertEquals(Instant.EPOCH, clock.instant());
        clock.advance(Duration.ofSeconds(2));
        assertEquals(2_000, clock.millis());
        clock.set(Instant.EPOCH.minusMillis(1));
        assertEquals(-1, clock.millis());
    }

    @Test
    void aClockInAnotherTimeZoneMovesTogetherWithIt() {
        ZoneId zone = ZoneId.of("Asia/Shanghai");
        Clock other = clock.withZone(zone);
        clock.advance(Duration.ofSeconds(1));
        assertEquals(1_000, other.millis());
        assertEquals(zone, other.getZone());
        assertEquals(ZoneOffset.UTC, clock.getZone());
    }
}
