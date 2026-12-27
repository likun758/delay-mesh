// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Fixture.BASE;
import static com.delaymesh.timewheel.Fixture.DAY;
import static com.delaymesh.timewheel.Fixture.HOUR;
import static com.delaymesh.timewheel.Fixture.MINUTE;
import static com.delaymesh.timewheel.Fixture.SECOND;
import static com.delaymesh.timewheel.Fixture.START;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import com.delaymesh.timewheel.Fixture.Triggered;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Loading messages from the storage, and the limits. */
class LoadTest {
    private Fixture fixture = new Fixture();

    @AfterEach
    void close() {
        fixture.close();
    }

    @Test
    void loadsInTheBackgroundFromTheOldestMessageOn() {
        ScheduleEntry future = fixture.store(1, START + MINUTE);
        ScheduleEntry recent = fixture.store(2, START - MINUTE);
        ScheduleEntry old = fixture.store(3, START - 6 * DAY);
        TimeWheel wheel = fixture.acquire(1);
        assertEquals(List.of(), fixture.triggered);
        ScheduleEntry submitted = Fixture.entry(4, START);
        assertTrue(wheel.add(submitted));
        fixture.jump(2 * SECOND);
        assertEquals(0, fixture.value(Gauge.LOAD_HORIZON_SECONDS));
        assertEquals(List.of(), fixture.takeovers);

        fixture.settle();
        assertEquals(List.of(submitted, old, recent), fixture.triggeredEntries());
        assertEquals(1, fixture.entries());
        assertEquals(90 * 60 - 2, fixture.value(Gauge.LOAD_HORIZON_SECONDS));
        assertEquals(List.of(Duration.ofSeconds(2)), fixture.takeovers);
        fixture.advance(MINUTE);
        assertEquals(future, fixture.triggeredEntries().getLast());
    }

    @Test
    void loadsEachHourInTime() {
        List<Triggered> expected = new ArrayList<>();
        for (int i = 1; i <= 50; i++) {
            long due = START + i * HOUR + i;
            expected.add(new Triggered(fixture.store(i, due), due));
        }
        fixture.acquire(1);
        fixture.advance(51 * HOUR);
        assertEquals(expected, fixture.triggered);
        assertEquals(1, fixture.takeovers.size());
        assertEquals(0, fixture.recovered.get());
    }

    @Test
    void catchesUpWhenTheClockSkipsHours() {
        fixture.acquireAndLoad();
        // From the first hour that has not been loaded yet.
        for (int i = 2; i <= 9; i++) {
            fixture.store(i, START + i * HOUR);
        }
        fixture.clock.advance(Duration.ofHours(5));
        fixture.advance(SECOND);
        assertEquals(4, fixture.triggered.size());
        assertEquals(1, fixture.entries());
    }

    @Test
    void keepsRegistrationsThatExistAlready() {
        fixture.store(1, START + MINUTE);
        fixture.store(2, START - MINUTE);
        TimeWheel wheel = fixture.acquire(1);
        ScheduleEntry first = Fixture.entry(1, START + 2 * MINUTE);
        ScheduleEntry second = Fixture.entry(2, START + 3 * MINUTE);
        wheel.add(first);
        wheel.add(second);
        fixture.advance(4 * MINUTE);
        assertEquals(List.of(first, second), fixture.triggeredEntries());
    }

    @Test
    void repeatsAFailedLoadEveryFiveSeconds() {
        ScheduleEntry entry = fixture.store(1, START - MINUTE);
        fixture.storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, 2);
        fixture.acquire(1);
        fixture.advance(10 * SECOND - 1);
        assertEquals(List.of(), fixture.triggered);
        // The statistics do not wait for the load.
        assertEquals(1, fixture.value(Gauge.PENDING_MESSAGES));
        fixture.advance(1);
        assertEquals(List.of(new Triggered(entry, START + 10 * SECOND)), fixture.triggered);
        assertEquals(List.of(Duration.ofSeconds(10)), fixture.takeovers);
    }

    @Test
    void continuesWithTheHourThatFailed() {
        fixture.acquireAndLoad();
        List<String> scans = new ArrayList<>();
        fixture.clock.advance(Duration.ofHours(3));
        fixture.afterOperation =
                operation -> {
                    if (operation.equals("scanPending")) {
                        scans.add(operation);
                        if (scans.size() == 2) {
                            throw new IllegalStateException("a failure of the test");
                        }
                    }
                };
        fixture.advance(SECOND);
        assertEquals(2, scans.size());
        // One of the three hours is complete.
        assertEquals(0, fixture.value(Gauge.LOAD_HORIZON_SECONDS));
        fixture.advance(5 * SECOND);
        assertEquals(4, scans.size());
        assertEquals(90 * 60 - 6, fixture.value(Gauge.LOAD_HORIZON_SECONDS));
    }

    @Test
    void theHorizonMovesAlthoughLoadsFail() {
        TimeWheel wheel = fixture.acquireAndLoad();
        fixture.storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, Integer.MAX_VALUE);
        long before = fixture.value(Gauge.LOAD_HORIZON_SECONDS);
        fixture.advance(HOUR);
        assertEquals(before - 3_600, fixture.value(Gauge.LOAD_HORIZON_SECONDS));
        assertTrue(wheel.add(Fixture.entry(1, BASE + 3 * HOUR - 1)));
    }

    @Test
    void limitsTheEntriesOfTheNodeButNotTheLoad() {
        fixture.close();
        fixture = new Fixture(new TimeWheelConfig(2, 100), true);
        for (int i = 1; i <= 3; i++) {
            fixture.store(i, START + MINUTE);
        }
        TimeWheel wheel = fixture.acquire(1);
        assertTrue(wheel.hasCapacity());
        fixture.settle();
        assertEquals(3, fixture.entries());
        assertFalse(wheel.hasCapacity());
        assertTrue(wheel.add(Fixture.entry(4, START + MINUTE)));
        fixture.advance(MINUTE);
        assertEquals(4, fixture.triggered.size());
        assertTrue(wheel.hasCapacity());
    }

    @Test
    void limitsThePendingMessages() {
        fixture.close();
        fixture = new Fixture(new TimeWheelConfig(100, 3), true);
        fixture.store(1, START + DAY);
        fixture.store(2, START + DAY);
        TimeWheel wheel = fixture.acquireAndLoad();
        assertEquals(2, fixture.value(Gauge.PENDING_MESSAGES));
        assertTrue(wheel.hasCapacity());
        // Counts at once, although it is beyond the horizon.
        assertFalse(wheel.add(fixture.store(3, START + DAY)));
        assertFalse(wheel.hasCapacity());
        fixture.storage.failNext(Operation.STAT, Fault.UNAVAILABLE, 1);
        fixture.claim(Fixture.entry(1, START + DAY));
        fixture.advance(SECOND);
        assertEquals(2, fixture.value(Gauge.PENDING_MESSAGES));
        assertFalse(wheel.hasCapacity());
        fixture.advance(SECOND);
        assertTrue(wheel.hasCapacity());
    }

    @Test
    void countsWhatIsAddedWhileTheStorageCounts() {
        fixture.close();
        fixture = new Fixture(new TimeWheelConfig(100, 1), true);
        TimeWheel wheel = fixture.acquire(1);
        fixture.afterOperation =
                operation -> {
                    if (operation.equals("stat")) {
                        wheel.add(Fixture.entry(1, START + DAY));
                    }
                };
        fixture.settle();
        assertEquals(0, fixture.value(Gauge.PENDING_MESSAGES));
        assertFalse(wheel.hasCapacity());
    }
}
