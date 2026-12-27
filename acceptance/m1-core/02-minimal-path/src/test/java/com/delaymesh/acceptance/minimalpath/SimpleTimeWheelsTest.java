// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static com.delaymesh.acceptance.minimalpath.Fixture.WHEEL;
import static com.delaymesh.acceptance.minimalpath.Fixture.leadership;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.testsupport.RecordingDueMessageHandler;
import com.delaymesh.testsupport.SimpleTimeWheels;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The rules for {@code SimpleTimeWheels} in section 4 of the spec. */
class SimpleTimeWheelsTest {
    private final Fixture fixture = new Fixture();
    private final RecordingDueMessageHandler due = new RecordingDueMessageHandler();
    private final SimpleTimeWheels stage =
            new SimpleTimeWheels(fixture.storage, due, fixture.clock);

    private void acquire(long epoch) {
        stage.listener().onAcquired(leadership(epoch), SwitchReason.FAILOVER);
    }

    private TimeWheel wheel() {
        return stage.registry().find(WHEEL).orElseThrow();
    }

    private void advance(Duration duration) {
        fixture.clock.advance(duration);
        stage.runUntilIdle();
    }

    @Test
    void takesOverWithTheEpochOfTheLeadership() {
        assertTrue(stage.registry().find(WHEEL).isEmpty());
        acquire(3);
        assertEquals(3, fixture.storage.currentEpoch(WHEEL));
        assertEquals(WHEEL, wheel().id());
        assertEquals(3, wheel().epoch());
        assertTrue(wheel().hasCapacity());
        assertEquals(1, stage.registry().all().size());
    }

    @Test
    void aFailedTakeoverLeavesNoTimeWheel() {
        fixture.storage.takeOver(WHEEL, 5);
        assertThrows(StaleEpochException.class, () -> acquire(4));
        assertTrue(stage.registry().find(WHEEL).isEmpty());
    }

    @Test
    void triggersOnlyWhenItRunsAndNotBeforeTheMessageIsDue() {
        acquire(1);
        ScheduleEntry entry = fixture.create(1, Duration.ofSeconds(30), 1);
        assertTrue(wheel().add(entry));
        advance(Duration.ofSeconds(30).minusMillis(1));
        assertEquals(List.of(), due.entries());
        fixture.clock.advance(Duration.ofMillis(1));
        assertEquals(List.of(), due.entries());
        stage.runUntilIdle();
        stage.runUntilIdle();
        assertEquals(List.of(entry), due.entries());
    }

    @Test
    void loadsWhatIsStoredFromSevenDaysAgoUpToTheHorizon() {
        fixture.storage.takeOver(WHEEL, 1);
        ScheduleEntry old = fixture.create(1, Duration.ofDays(-6), 1);
        ScheduleEntry soon = fixture.create(2, Duration.ofMinutes(90), 1);
        acquire(2);
        stage.runUntilIdle();
        assertEquals(List.of(old), due.entries());
        advance(Duration.ofMinutes(90));
        assertEquals(Set.of(old, soon), Set.copyOf(due.entries()));
    }

    @Test
    void theHorizonIsTheEndOfTheNextHourAndMoves() {
        acquire(1);
        // It is 10:10, so the horizon is 12:00.
        assertTrue(wheel().add(fixture.create(1, Duration.ofMinutes(109), 1)));
        ScheduleEntry later = fixture.create(2, Duration.ofMinutes(111), 1);
        assertFalse(wheel().add(later));

        // At 11:05 it is 13:00: the message has been loaded, and new ones can be added.
        advance(Duration.ofMinutes(55));
        assertTrue(wheel().add(fixture.create(3, Duration.ofMinutes(114), 1)));
        assertFalse(wheel().add(fixture.create(4, Duration.ofMinutes(116), 1)));
        advance(Duration.ofMinutes(56));
        assertTrue(due.entries().contains(later));
    }

    @Test
    void addReplacesAndRemoveRemovesAnEntry() {
        acquire(1);
        ScheduleEntry first = fixture.create(1, Duration.ofSeconds(10), 1);
        ScheduleEntry second = new ScheduleEntry(first.messageId(), first.nextAttemptAt() + 20_000);
        wheel().add(first);
        assertTrue(wheel().add(second));
        ScheduleEntry removed = fixture.create(2, Duration.ofSeconds(10), 1);
        wheel().add(removed);
        wheel().remove(removed.messageId());
        advance(Duration.ofSeconds(10));
        assertEquals(List.of(), due.entries());
        advance(Duration.ofSeconds(20));
        assertEquals(List.of(second), due.entries());
    }

    @Test
    void ignoresARepeatedTakeoverAndReplacesAnOlderOne() {
        acquire(1);
        TimeWheel first = wheel();
        ScheduleEntry entry = fixture.create(1, Duration.ofSeconds(10), 1);
        first.add(entry);
        acquire(1);
        assertSame(first, wheel());
        assertEquals(1, stage.registry().all().size());
        acquire(2);
        assertEquals(2, wheel().epoch());
        assertFalse(first.add(entry), "the former time wheel still accepts messages");
        advance(Duration.ofSeconds(10));
        assertEquals(List.of(entry), due.entries());
    }

    @Test
    void onLostStopsTheTimeWheelUnlessItIsOutdated() {
        acquire(2);
        TimeWheel lost = wheel();
        ScheduleEntry entry = fixture.create(1, Duration.ofSeconds(10), 2);
        lost.add(entry);
        stage.listener().onLost(WHEEL, 1);
        assertTrue(stage.registry().find(WHEEL).isPresent());
        stage.listener().onLost(WHEEL, 2);
        stage.listener().onLost(WHEEL, 2);
        assertStopped(lost, entry);
    }

    @Test
    void fenceStopsTheTimeWheelOfThatEpochOnly() {
        acquire(2);
        TimeWheel fenced = wheel();
        ScheduleEntry entry = fixture.create(1, Duration.ofSeconds(10), 2);
        fenced.add(entry);
        stage.registry().fence(WHEEL, 1);
        assertTrue(stage.registry().find(WHEEL).isPresent());
        stage.registry().fence(WHEEL, 2);
        assertStopped(fenced, entry);
    }

    /** Iteration 09 schedules retries in threads of its own. */
    @Test
    void acceptsMessagesFromManyThreads() throws InterruptedException {
        acquire(1);
        List<ScheduleEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 20_000; i++) {
            entries.add(new ScheduleEntry(Fixture.ref(i).messageId(), fixture.clock.millis()));
        }
        Concurrently.run(entries, entry -> assertTrue(wheel().add(entry)), stage::runUntilIdle);
        assertEquals(entries.size(), due.entries().size());
        assertEquals(Set.copyOf(entries), Set.copyOf(due.entries()));
    }

    private void assertStopped(TimeWheel wheel, ScheduleEntry entry) {
        assertTrue(stage.registry().find(WHEEL).isEmpty());
        assertEquals(0, stage.registry().all().size());
        assertFalse(wheel.add(entry));
        advance(Duration.ofSeconds(10));
        assertEquals(List.of(), due.entries());
    }
}
