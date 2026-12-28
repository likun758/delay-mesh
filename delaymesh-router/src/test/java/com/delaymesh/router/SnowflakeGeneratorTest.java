// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.LocalNode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SnowflakeGeneratorTest {
    private static final long EPOCH = 1_767_225_600_000L;

    private final Fixture fixture = new Fixture();
    private final SnowflakeGenerator generator =
            new SnowflakeGenerator(fixture.cluster, fixture.clock);

    private long next() {
        return generator.next(fixture.deadline());
    }

    @Test
    void consistsOfTimeWorkerAndSequence() {
        long base = (Fixture.NOW - EPOCH) << 22 | 5 << 12;
        assertEquals(base, next());
        assertEquals(base + 1, next());

        fixture.clock.advance(Duration.ofMillis(1));
        assertEquals(base + (1 << 22), next());
    }

    @Test
    void usesTheCurrentWorkerId() {
        next();
        fixture.cluster.setLocalNode(new LocalNode(Fixture.node("local"), "other", 1023));
        assertEquals(1023, next() >> 12 & 1023);
    }

    @Test
    void needsARegisteredNode() {
        fixture.cluster.setLocalNode(null);
        Fixture.assertFails(ErrorCode.NODE_NOT_READY, this::next);
    }

    @Test
    void waitsForTheNextMillisecondWhenTheSequenceIsUsedUp() {
        TickingClock clock = new TickingClock(Fixture.NOW);
        SnowflakeGenerator ticking = new SnowflakeGenerator(fixture.cluster, clock);
        Set<Long> ids = new HashSet<>();
        for (int i = 0; i < 4_096; i++) {
            ids.add(ticking.next(fixture.deadline()));
        }
        clock.step = 1;
        long following = ticking.next(fixture.deadline());
        ids.add(following);
        assertEquals(4_097, ids.size());
        assertEquals(0, following & 4_095);
        assertTrue((following >> 22) + EPOCH > Fixture.NOW);
    }

    @Test
    void waitsWhenTheClockHasGoneBackALittle() {
        TickingClock clock = new TickingClock(Fixture.NOW);
        SnowflakeGenerator ticking = new SnowflakeGenerator(fixture.cluster, clock);
        long before = ticking.next(fixture.deadline());
        clock.now -= 500;
        clock.step = 10;
        assertTrue(ticking.next(fixture.deadline()) > before);
    }

    @Test
    void givesUpWaitingAtTheDeadline() {
        next();
        fixture.clock.advance(Duration.ofMillis(-500));
        Deadline deadline = fixture.deadline();
        fixture.nanoTime.advance(Duration.ofSeconds(6));
        Fixture.assertFails(ErrorCode.NODE_NOT_READY, () -> generator.next(deadline));
    }

    @Test
    void rejectsWhileTheClockIsFarBehind() {
        long before = next();
        fixture.clock.advance(Duration.ofSeconds(-5));
        Fixture.assertFails(ErrorCode.NODE_NOT_READY, this::next);
        Fixture.assertFails(ErrorCode.NODE_NOT_READY, this::next);

        fixture.clock.advance(Duration.ofSeconds(5));
        assertTrue(next() > before);
    }

    /** Moves on whenever it is read. */
    private static final class TickingClock extends Clock {
        private long now;
        private long step;

        TickingClock(long now) {
            this.now = now;
        }

        @Override
        public Instant instant() {
            now += step;
            return Instant.ofEpochMilli(now);
        }

        @Override
        public ZoneId getZone() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    }
}
