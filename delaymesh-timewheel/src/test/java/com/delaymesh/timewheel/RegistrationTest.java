// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Fixture.BASE;
import static com.delaymesh.timewheel.Fixture.HOUR;
import static com.delaymesh.timewheel.Fixture.LOAD_OFFSET;
import static com.delaymesh.timewheel.Fixture.MINUTE;
import static com.delaymesh.timewheel.Fixture.SECOND;
import static com.delaymesh.timewheel.Fixture.START;
import static com.delaymesh.timewheel.Fixture.entry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.timewheel.Fixture.Triggered;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Adding, replacing, removing and triggering messages, and the horizon. */
class RegistrationTest {
    private Fixture fixture = new Fixture();

    @AfterEach
    void close() {
        fixture.close();
    }

    @Test
    void triggersAMessageOnceWhenItIsDue() {
        TimeWheel wheel = fixture.acquireAndLoad();
        ScheduleEntry entry = entry(1, START + 1_234);
        assertTrue(wheel.add(entry));
        fixture.advance(1_233);
        assertEquals(List.of(), fixture.triggered);
        assertEquals(1, fixture.entries());
        fixture.advance(1);
        assertEquals(List.of(new Triggered(entry, START + 1_234)), fixture.triggered);
        assertEquals(0, fixture.entries());
        fixture.advance(HOUR);
        assertEquals(1, fixture.triggered.size());
    }

    @Test
    void triggersAnOverdueMessageInTheCallingThread() {
        TimeWheel wheel = fixture.acquireAndLoad();
        ScheduleEntry now = entry(1, START);
        ScheduleEntry old = entry(2, START - HOUR);
        assertTrue(wheel.add(now));
        assertTrue(wheel.add(old));
        assertEquals(List.of(now, old), fixture.triggeredEntries());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void onlyTheLastRegistrationCounts(boolean timersCanBeCancelled) {
        fixture.close();
        fixture = new Fixture(new TimeWheelConfig(100, 100), timersCanBeCancelled);
        TimeWheel wheel = fixture.acquireAndLoad();
        ScheduleEntry later = entry(1, START + 20 * SECOND);
        wheel.add(entry(1, START + 10 * SECOND));
        wheel.add(later);
        ScheduleEntry earlier = entry(2, START + 5 * SECOND);
        wheel.add(entry(2, START + 10 * SECOND));
        wheel.add(earlier);
        ScheduleEntry overdue = entry(3, START - 1);
        wheel.add(entry(3, START + 10 * SECOND));
        wheel.add(overdue);
        wheel.add(entry(4, START + 10 * SECOND));
        assertFalse(wheel.add(entry(4, START + 10 * HOUR)));
        wheel.add(entry(5, START + 10 * SECOND));
        wheel.remove(entry(5, 0).messageId());
        wheel.remove("3-99");
        fixture.advance(MINUTE);
        assertEquals(List.of(overdue, earlier, later), fixture.triggeredEntries());
        assertEquals(0, fixture.entries());
    }

    @Test
    void aFailingHandlerDoesNotAffectOtherMessages() {
        TimeWheel wheel = fixture.acquireAndLoad();
        fixture.handler =
                entry -> {
                    throw new IllegalStateException("a failure of the test");
                };
        assertTrue(wheel.add(entry(1, START)));
        assertTrue(wheel.add(entry(2, START + SECOND)));
        assertTrue(wheel.add(entry(3, START + SECOND)));
        fixture.advance(SECOND);
        assertEquals(3, fixture.triggered.size());
    }

    @Test
    void theHandlerMayUseTheTimeWheel() {
        TimeWheel wheel = fixture.acquireAndLoad();
        ScheduleEntry retry = entry(1, START + 3 * SECOND);
        fixture.handler = entry -> entry.equals(retry) || wheel.add(retry);
        wheel.add(entry(1, START + SECOND));
        fixture.advance(MINUTE);
        assertEquals(List.of(entry(1, START + SECOND), retry), fixture.triggeredEntries());
    }

    @Test
    void theHorizonMovesAfterTheOffsetOfTheTimeWheel() {
        TimeWheel wheel = fixture.acquireAndLoad();
        // The hour from 10:00 to 11:00 follows at 9:00:51.
        ScheduleEntry next = entry(1, BASE + 2 * HOUR);
        assertTrue(wheel.add(entry(2, BASE + 2 * HOUR - 1)));
        assertFalse(wheel.add(next));
        fixture.advance(BASE + HOUR + LOAD_OFFSET - 1 - START);
        assertFalse(wheel.add(next));
        fixture.advance(SECOND);
        assertTrue(wheel.add(next));
        assertFalse(wheel.add(entry(3, BASE + 3 * HOUR)));
    }

    @Test
    void theHorizonMovesWhileTheBackgroundThreadsAreBusy() {
        TimeWheel wheel = fixture.acquire(1);
        fixture.jump(HOUR);
        assertTrue(wheel.add(entry(1, BASE + 3 * HOUR - 1)));
        assertEquals(1, fixture.workers.size());
    }

    @Test
    void theHorizonDoesNotFollowTheClockBackwards() {
        TimeWheel wheel = fixture.acquireAndLoad();
        fixture.clock.advance(Duration.ofHours(-5));
        fixture.advance(MINUTE);
        assertTrue(wheel.add(entry(1, BASE + 2 * HOUR - 1)));
    }

    @Test
    void looksAtTheClockAgainWithinAnHour() {
        TimeWheel wheel = fixture.acquireAndLoad();
        ScheduleEntry entry = entry(1, START + 85 * MINUTE);
        wheel.add(entry);
        fixture.clock.advance(Duration.ofMinutes(5));
        fixture.advance(HOUR + 20 * MINUTE - 1);
        assertEquals(List.of(), fixture.triggered);
        fixture.advance(1);
        assertEquals(List.of(new Triggered(entry, entry.nextAttemptAt())), fixture.triggered);
    }

    @Test
    void isNotEarlyWhenTheClockIsSetBack() {
        TimeWheel wheel = fixture.acquireAndLoad();
        ScheduleEntry entry = entry(1, START + 10 * MINUTE);
        wheel.add(entry);
        fixture.clock.advance(Duration.ofMinutes(-5));
        fixture.advance(HOUR);
        assertEquals(List.of(new Triggered(entry, entry.nextAttemptAt())), fixture.triggered);
    }
}
