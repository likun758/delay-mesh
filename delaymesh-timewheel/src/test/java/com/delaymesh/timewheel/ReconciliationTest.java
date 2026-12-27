// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Fixture.DAY;
import static com.delaymesh.timewheel.Fixture.HOUR;
import static com.delaymesh.timewheel.Fixture.MINUTE;
import static com.delaymesh.timewheel.Fixture.SECOND;
import static com.delaymesh.timewheel.Fixture.START;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ReconciliationTest {
    private final Fixture fixture = new Fixture();
    private TimeWheel wheel;

    @BeforeEach
    void acquire() {
        wheel = fixture.acquireAndLoad();
    }

    @AfterEach
    void close() {
        fixture.close();
    }

    @Test
    void triggersWhatIsMissingInMemory() {
        ScheduleEntry old = fixture.store(1, START + 50 * SECOND - 1);
        fixture.store(2, START + 50 * SECOND);
        fixture.advance(MINUTE - 1);
        assertEquals(List.of(), fixture.triggered);
        fixture.advance(1);
        // The other one is not late enough yet.
        assertEquals(List.of(old), fixture.triggeredEntries());
        assertEquals(1, fixture.recovered.get());
        fixture.advance(MINUTE);
        assertEquals(2, fixture.recovered.get());
    }

    @Test
    void doesNotCountMessagesThatTheDeliveryHas() {
        fixture.handler = entry -> false;
        fixture.store(1, START);
        fixture.advance(2 * MINUTE);
        assertEquals(2, fixture.triggered.size());
        assertEquals(0, fixture.recovered.get());
    }

    @Test
    void checksAWeekOncePerHour() {
        fixture.handler = entry -> false;
        ScheduleEntry old = fixture.store(1, START - 5 * DAY);
        fixture.advance(HOUR - 1);
        assertEquals(List.of(), fixture.triggered);
        fixture.advance(1);
        assertEquals(List.of(old), fixture.triggeredEntries());
        fixture.advance(HOUR - 1);
        assertEquals(1, fixture.triggered.size());
        fixture.advance(1);
        assertEquals(2, fixture.triggered.size());
    }

    @Test
    void leavesALaterRegistrationAlone() {
        fixture.store(1, START);
        ScheduleEntry retry = Fixture.entry(1, START + 3 * MINUTE);
        wheel.add(retry);
        fixture.advance(4 * MINUTE);
        assertEquals(List.of(retry), fixture.triggeredEntries());
        assertEquals(0, fixture.recovered.get());
    }

    @Test
    void isNotEarlyWhenTheClockIsSetBackDuringTheScan() {
        ScheduleEntry first = fixture.store(1, START);
        ScheduleEntry second = fixture.store(2, START + 1);
        fixture.handler =
                entry -> {
                    if (entry.equals(first)) {
                        fixture.clock.advance(Duration.ofMinutes(-5));
                    }
                    fixture.claim(entry);
                    return true;
                };
        fixture.advance(MINUTE);
        assertEquals(List.of(first), fixture.triggeredEntries());
        fixture.advance(10 * MINUTE);
        assertEquals(List.of(first, second), fixture.triggeredEntries());
        assertTrue(fixture.triggered.getLast().at() >= second.nextAttemptAt());
    }

    @Test
    void replacesTheRegistrationOfAnOverdueMessage() {
        ScheduleEntry entry = fixture.store(1, START + 40 * MINUTE);
        wheel.add(entry);
        // Its timer would still wait for 40 minutes.
        fixture.clock.advance(Duration.ofMinutes(41));
        fixture.advance(MINUTE);
        assertEquals(List.of(entry), fixture.triggeredEntries());
        assertEquals(0, fixture.entries());
        fixture.advance(HOUR);
        assertEquals(1, fixture.triggered.size());
    }

    @Test
    void skipsRunsWhileTheFormerOneHasNotEnded() {
        List<Integer> waiting = new ArrayList<>();
        fixture.jump(MINUTE);
        fixture.afterOperation =
                operation -> {
                    if (operation.equals("scanPending") && waiting.isEmpty()) {
                        for (int i = 0; i < 5; i++) {
                            fixture.jump(MINUTE);
                        }
                        waiting.add(fixture.workers.size());
                    } else if (operation.equals("scanPending")) {
                        waiting.add(-1);
                    }
                };
        fixture.settle();
        assertEquals(List.of(0), waiting);
        fixture.advance(MINUTE);
        assertEquals(List.of(0, -1), waiting);
    }

    @Test
    void waitsForTheNextRunAfterAFailure() {
        fixture.store(1, START);
        fixture.storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, 1);
        fixture.advance(2 * MINUTE - 1);
        assertEquals(0, fixture.recovered.get());
        fixture.advance(1);
        assertEquals(1, fixture.recovered.get());
    }

    @Test
    void recountsAfterTheTakeoverAndOncePerDay() {
        List<Long> recounts = new ArrayList<>();
        fixture.afterOperation =
                operation -> {
                    if (operation.equals("recount")) {
                        recounts.add(fixture.clock.millis());
                    }
                };
        fixture.acquire(2);
        fixture.storage.failNext(Operation.RECOUNT, Fault.UNAVAILABLE, 2);
        fixture.advance(DAY + HOUR);
        assertEquals(List.of(START + 2 * MINUTE, START + 2 * MINUTE + DAY), recounts);
    }
}
