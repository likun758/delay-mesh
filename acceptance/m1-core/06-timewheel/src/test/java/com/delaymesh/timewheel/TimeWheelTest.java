// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Bench.HOUR;
import static com.delaymesh.timewheel.Bench.WHEEL;
import static com.delaymesh.timewheel.Bench.id;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Checks 5 to 10, step by step: the test controls the time and the background work. */
class TimeWheelTest {
    private static final Duration SECOND = Duration.ofSeconds(1);
    private static final Duration MINUTE = Duration.ofMinutes(1);

    private final Bench bench = new Bench();

    @AfterEach
    void close() {
        bench.close();
    }

    private ScheduleEntry entry(long number, Duration delay) {
        return new ScheduleEntry(id(number), bench.now() + delay.toMillis());
    }

    private boolean add(long number, Duration delay) {
        return bench.wheel().add(entry(number, delay));
    }

    private void assertTriggered(String... expected) {
        assertEquals(List.of(expected), bench.triggered());
    }

    // Registration

    @Test
    void triggersWhenAMessageIsDue() {
        bench.acquire(1);
        assertTrue(add(1, Duration.ofSeconds(90)));
        assertTrue(add(2, Duration.ZERO));
        assertTrue(add(3, Duration.ofDays(-1)));
        assertTriggered("1-2", "1-3");
        long due = bench.now() + 90_000;
        bench.advance(Duration.ofMillis(89_999));
        assertTriggered("1-2", "1-3");
        bench.advance(Duration.ofMillis(1));
        assertEquals(new Bench.Trigger("1-1", due, due), bench.triggers.getLast());
        assertEquals(0, bench.gauge(Gauge.TIMEWHEEL_ENTRIES));
        bench.advance(HOUR);
        assertEquals(3, bench.triggers.size());
    }

    @Test
    void theLastRegistrationCounts() {
        bench.acquire(1);
        add(1, MINUTE);
        add(1, MINUTE.multipliedBy(3));
        add(2, MINUTE.multipliedBy(3));
        add(2, MINUTE);
        add(3, MINUTE);
        bench.wheel().remove("1-3");
        bench.wheel().remove("1-3");
        bench.wheel().remove("1-9");
        // These two end the former registration as well.
        add(4, MINUTE);
        assertFalse(add(4, HOUR.multipliedBy(3)));
        add(5, MINUTE);
        add(5, Duration.ZERO);
        assertTriggered("1-5");
        assertEquals(2, bench.gauge(Gauge.TIMEWHEEL_ENTRIES));
        bench.advance(MINUTE);
        assertTriggered("1-5", "1-2");
        bench.advance(MINUTE.multipliedBy(2));
        assertTriggered("1-5", "1-2", "1-1");
        bench.advance(HOUR);
        assertEquals(3, bench.triggers.size());
    }

    @Test
    void acceptsMessagesBeforeTheHorizon() {
        bench.acquire(1);
        // It is 10:20, so the horizon is 12:00.
        long horizon = Bench.NINE + HOUR.toMillis() * 3;
        assertTrue(bench.wheel().add(new ScheduleEntry("1-1", horizon - 1)));
        assertFalse(bench.wheel().add(new ScheduleEntry("1-2", horizon)));
        bench.settle();
        assertEquals(100 * 60, bench.gauge(Gauge.LOAD_HORIZON_SECONDS));
        bench.advance(Duration.ofMinutes(39));
        assertFalse(bench.wheel().add(new ScheduleEntry("1-2", horizon)));
        // The load of the next hour starts between 11:00 and 11:11.
        bench.advance(Duration.ofMinutes(12));
        assertTrue(bench.wheel().add(new ScheduleEntry("1-2", horizon)));
        assertFalse(bench.wheel().add(new ScheduleEntry("1-3", horizon + HOUR.toMillis())));
        bench.advance(HOUR.multipliedBy(1));
        assertTriggered("1-1", "1-2");
    }

    @Test
    void loadsAtADifferentTimePerTimeWheel() {
        Set<Long> starts = new HashSet<>();
        for (String twId : List.of("1", "2", "77", "100")) {
            bench.storage.saveTimeWheel(new TimeWheelMeta(twId, "tw" + twId + "-0"), 200);
            bench.manager.onAcquired(
                    new com.delaymesh.common.Leadership(
                            twId, Bench.leadership(1).leader(), 1, Bench.leadership(1).lifecycle()),
                    SwitchReason.FAILOVER);
        }
        bench.advance(Duration.ofMinutes(40));
        long hour = bench.now();
        long next = hour + HOUR.toMillis();
        for (String twId : List.of("1", "2", "77", "100")) {
            assertFalse(find(twId).add(new ScheduleEntry(twId + "-1", next)));
        }
        for (int second = 0; second <= 660; second++) {
            for (String twId : List.of("1", "2", "77", "100")) {
                long offset = Math.floorMod(twId.hashCode(), 600);
                boolean moved = find(twId).add(new ScheduleEntry(twId + "-1", next));
                int now = second;
                if (second < offset || second > offset + 60) {
                    assertEquals(second > offset, moved, () -> twId + " after " + now + " s");
                }
                if (moved) {
                    starts.add(offset);
                }
            }
            bench.advance(SECOND);
        }
        assertEquals(4, starts.size());
    }

    private TimeWheel find(String twId) {
        return bench.manager.find(twId).orElseThrow();
    }

    @Test
    void aBrokenHandlerDoesNotAffectOthers() {
        Bench own = new Bench();
        TimeWheelManager manager =
                new DefaultTimeWheelManager(
                        own.storage,
                        entry -> {
                            own.onDue(entry);
                            throw new IllegalStateException("a broken handler");
                        },
                        own,
                        own.clock,
                        new TimeWheelConfig(1_000, 1_000),
                        own.work,
                        own.timers::create);
        try (own;
                manager) {
            own.store(1, own.now() - 60_000);
            own.store(2, own.now() - 50_000);
            manager.onAcquired(Bench.leadership(1), SwitchReason.FAILOVER);
            own.settle();
            assertEquals(List.of("1-1", "1-2"), own.triggered());
            TimeWheel wheel = manager.find(WHEEL).orElseThrow();
            assertTrue(wheel.add(new ScheduleEntry("1-3", own.now())));
            assertTrue(wheel.add(new ScheduleEntry("1-4", own.now() + 1_000)));
            assertTrue(wheel.add(new ScheduleEntry("1-5", own.now() + 1_000)));
            own.advance(SECOND);
            assertEquals(5, own.triggers.size());
        }
    }

    // Time

    @Test
    void longDelaysStayExact() {
        long due = bench.now() + Duration.ofDays(30).toMillis() + 1_234;
        bench.acquire(1);
        bench.store(1, due);
        bench.advance(Duration.ofDays(30));
        assertTriggered();
        bench.advance(Duration.ofSeconds(2));
        assertEquals(List.of(new Bench.Trigger("1-1", due, due)), bench.triggers);
        assertEquals(0, bench.recovered.get());
    }

    @Test
    void followsAnAdjustmentOfTheClock() {
        bench.acquire(1);
        bench.settle();
        long due = bench.now() + Duration.ofMinutes(90).toMillis();
        add(1, Duration.ofMinutes(90));
        // Backwards: the timer ends too early, and the message has to wait.
        bench.clock.advance(Duration.ofMinutes(-5));
        bench.advance(Duration.ofMinutes(94));
        assertTriggered();
        bench.advance(MINUTE);
        assertEquals(List.of(new Bench.Trigger("1-1", due, due)), bench.triggers);

        // Forwards: noticed after an hour at the latest, when the rest is computed again.
        long later = bench.now() + Duration.ofMinutes(65).toMillis();
        assertTrue(add(2, Duration.ofMinutes(65)));
        bench.clock.advance(Duration.ofMinutes(5));
        bench.advance(HOUR);
        assertEquals(new Bench.Trigger("1-2", later, later), bench.triggers.getLast());
    }

    @Test
    void theHorizonNeverMovesBack() {
        bench.acquire(1);
        bench.settle();
        bench.advance(Duration.ofMinutes(60));
        long last = bench.now() + Duration.ofMinutes(99).toMillis();
        assertTrue(bench.wheel().add(new ScheduleEntry("1-1", last)));
        bench.clock.advance(Duration.ofHours(-2));
        bench.advance(Duration.ofMinutes(70));
        assertTrue(bench.wheel().add(new ScheduleEntry("1-1", last)));
        // Several hours at once.
        bench.store(2, last + Duration.ofHours(1).toMillis());
        bench.store(3, last + Duration.ofHours(3).toMillis());
        bench.store(4, last + Duration.ofHours(5).toMillis());
        bench.clock.advance(Duration.ofHours(7));
        bench.advance(Duration.ofMinutes(62));
        assertTrue(bench.triggered().containsAll(List.of("1-1", "1-2", "1-3")));
        bench.advance(Duration.ofHours(4));
        assertTrue(bench.triggered().contains("1-4"));
    }

    // Loading

    @Test
    void doesNotWaitForTheLoad() {
        bench.store(1, bench.now() - Duration.ofDays(6).toMillis());
        bench.store(2, bench.now() - 1);
        bench.store(3, bench.now() + 5_000);
        bench.store(4, bench.now() + Duration.ofMinutes(99).toMillis());
        bench.store(5, bench.now() + Duration.ofMinutes(100).toMillis());
        bench.acquire(1);
        assertEquals(1, bench.storage.currentEpoch(WHEEL));
        assertTriggered();
        assertEquals(1, bench.work.size());
        assertEquals(0, bench.gauge(Gauge.LOAD_HORIZON_SECONDS));
        assertTrue(add(6, SECOND));
        bench.clock.advance(SECOND);
        bench.timers.pass(SECOND);
        assertTriggered("1-6");
        assertEquals(1, bench.work.size(), "tasks in the queue");
        assertEquals(List.of(), bench.loads);

        bench.settle();
        assertTriggered("1-6", "1-1", "1-2");
        assertEquals(2, bench.gauge(Gauge.TIMEWHEEL_ENTRIES));
        assertEquals(List.of(SECOND), bench.loads);
        bench.advance(Duration.ofHours(2));
        assertTriggered("1-6", "1-1", "1-2", "1-3", "1-4", "1-5");
        assertEquals(1, bench.loads.size());
        assertEquals(0, bench.recovered.get());
    }

    @Test
    void aLoadDoesNotReplaceANewerRegistration() {
        ScheduleEntry old = bench.store(1, bench.now() + 60_000);
        bench.store(2, bench.now() - 60_000);
        bench.acquire(1);
        // Retries that were planned while the load was still waiting.
        assertTrue(add(1, Duration.ofMinutes(5)));
        assertTrue(add(2, Duration.ofMinutes(5)));
        bench.settle();
        bench.advance(Duration.ofMinutes(4));
        assertTrue(old.nextAttemptAt() < bench.now());
        assertTriggered();
        bench.advance(MINUTE);
        assertEquals(Set.of("1-1", "1-2"), Set.copyOf(bench.triggered()));
        assertEquals(2, bench.triggers.size());
    }

    @Test
    void repeatsAFailedLoad() {
        bench.store(1, bench.now() - 60_000);
        bench.store(2, bench.now() + Duration.ofMinutes(30).toMillis());
        bench.storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, 3);
        bench.acquire(1);
        bench.advance(Duration.ofSeconds(9));
        assertTriggered();
        assertEquals(0, bench.gauge(Gauge.LOAD_HORIZON_SECONDS));
        bench.advance(Duration.ofSeconds(8));
        assertTriggered("1-1");
        assertEquals(List.of(Duration.ofSeconds(15)), seconds(bench.loads));
        long horizon = bench.now() + bench.gauge(Gauge.LOAD_HORIZON_SECONDS) * 1_000;

        // The load of the next hour fails for a long time.
        bench.advance(Duration.ofMinutes(30));
        bench.store(3, horizon + 10_000);
        bench.storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, Integer.MAX_VALUE);
        long before = bench.gauge(Gauge.LOAD_HORIZON_SECONDS);
        for (int i = 0; i < 40; i++) {
            bench.advance(MINUTE);
            assertTrue(bench.gauge(Gauge.LOAD_HORIZON_SECONDS) <= before - 60 * i, "grows");
        }
        // The horizon itself has moved, so new messages are not affected.
        assertTrue(bench.wheel().add(new ScheduleEntry("1-4", horizon + 5_000)));
        bench.storage.failNext(Operation.SCAN_PENDING, Fault.UNAVAILABLE, 0);
        bench.advance(Duration.ofSeconds(7));
        assertTrue(bench.gauge(Gauge.LOAD_HORIZON_SECONDS) > before);
        bench.advance(HOUR);
        assertTriggered("1-1", "1-2", "1-4", "1-3");
        assertEquals(1, bench.loads.size());
        assertEquals(0, bench.recovered.get());
    }

    private static List<Duration> seconds(List<Duration> durations) {
        return durations.stream().map(d -> Duration.ofSeconds(d.toSeconds() / 5 * 5)).toList();
    }

    // Reconciliation

    @Test
    void findsMessagesThatAreMissingInMemory() {
        bench.acquire(1);
        bench.advance(MINUTE);
        for (int i = 1; i <= 3; i++) {
            bench.wheel().add(bench.store(i, bench.now() + 5_000));
            bench.wheel().remove(id(i));
        }
        bench.advance(Duration.ofSeconds(14));
        assertTriggered();
        bench.advance(Duration.ofSeconds(62));
        assertEquals(Set.of("1-1", "1-2", "1-3"), Set.copyOf(bench.triggered()));
        assertEquals(3, bench.recovered.get());

        // The delivery has them already.
        bench.accepts = false;
        bench.store(4, bench.now() - 20_000);
        bench.advance(MINUTE.multipliedBy(3));
        assertEquals(3, bench.triggered().stream().filter("1-4"::equals).count());
        assertEquals(6, bench.triggers.size());
        assertEquals(3, bench.recovered.get());
    }

    /** A message that has just become due may still be on its way to the delivery. */
    @Test
    void reconcilingLeavesTheLatestMessagesAlone() {
        bench.acquire(1);
        bench.advance(MINUTE);
        for (int i = 1; i <= 120; i++) {
            bench.store(i, bench.now() + i * 1_000);
        }
        bench.advance(MINUTE.multipliedBy(4));
        assertEquals(120, bench.triggers.size());
        for (Bench.Trigger trigger : bench.triggers) {
            long delay = trigger.time() - trigger.nextAttemptAt();
            assertTrue(delay >= 10_000 && delay <= 72_000, () -> trigger + ": " + delay + " ms");
        }
    }

    @Test
    void checksOldMessagesOncePerHour() {
        bench.acquire(1);
        bench.advance(MINUTE);
        bench.store(1, bench.now() - Duration.ofHours(3).toMillis());
        bench.store(2, bench.now() - Duration.ofDays(6).toMillis());
        bench.store(3, bench.now() - Duration.ofMinutes(119).toMillis());
        bench.accepts = false;
        bench.advance(MINUTE);
        assertTriggered("1-3");
        bench.advance(Duration.ofMinutes(62));
        assertTrue(bench.triggered().containsAll(List.of("1-1", "1-2")));
        assertEquals(2, bench.triggered().stream().filter(id -> !id.equals("1-3")).count());
        assertEquals(0, bench.recovered.get());
    }

    @Test
    void reconcilingRespectsANewerRegistration() {
        bench.acquire(1);
        bench.advance(MINUTE);
        bench.store(1, bench.now() - 60_000);
        assertTrue(add(1, Duration.ofMinutes(5)));
        bench.advance(Duration.ofMinutes(4));
        assertTriggered();
        // After the clock was moved, a message is overdue but still waits for its timer.
        bench.wheel().add(bench.store(2, bench.now() + Duration.ofMinutes(30).toMillis()));
        bench.wheel().remove("1-1");
        bench.clock.advance(Duration.ofMinutes(31));
        bench.advance(Duration.ofSeconds(61));
        assertTrue(bench.triggered().contains("1-2"));
        // The former registration has ended.
        assertEquals(0, bench.gauge(Gauge.TIMEWHEEL_ENTRIES));
    }

    // Limits

    @Test
    void limitsTheEntriesOfTheNode() {
        try (Bench small = new Bench(new TimeWheelConfig(3, 1_000))) {
            small.storage.saveTimeWheel(new TimeWheelMeta("2", "tw2-0"), 3);
            small.acquire(1);
            small.manager.onAcquired(
                    new com.delaymesh.common.Leadership(
                            "2", Bench.leadership(1).leader(), 1, Bench.leadership(1).lifecycle()),
                    SwitchReason.FAILOVER);
            TimeWheel other = small.manager.find("2").orElseThrow();
            for (int i = 1; i <= 2; i++) {
                small.wheel().add(new ScheduleEntry(id(i), small.now() + 60_000));
                small.wheel().add(new ScheduleEntry(id(i), small.now() + 60_000));
            }
            assertTrue(small.wheel().hasCapacity());
            assertTrue(other.hasCapacity());
            other.add(new ScheduleEntry("2-1", small.now() + 60_000));
            assertFalse(small.wheel().hasCapacity());
            assertFalse(other.hasCapacity());
            // Retries are always accepted.
            assertTrue(other.add(new ScheduleEntry("2-2", small.now() + 60_000)));
            other.remove("2-2");
            other.remove("2-2");
            other.remove("2-1");
            assertTrue(other.hasCapacity());
            other.add(new ScheduleEntry("2-1", small.now() + 60_000));
            assertFalse(small.wheel().hasCapacity());
            small.manager.onLost("2", 1);
            assertTrue(small.wheel().hasCapacity());
            small.advance(MINUTE);
            assertEquals(Set.of("1-1", "1-2"), Set.copyOf(small.triggered()));
            assertTrue(small.wheel().hasCapacity());
        }
    }

    @Test
    void limitsThePendingMessagesOfATimeWheel() {
        try (Bench small = new Bench(new TimeWheelConfig(1_000, 5))) {
            for (int i = 1; i <= 4; i++) {
                small.store(i, small.now() + Duration.ofDays(1).toMillis());
            }
            small.acquire(1);
            small.settle();
            assertEquals(4, small.gauge(Gauge.PENDING_MESSAGES));
            assertTrue(small.wheel().hasCapacity());
            // Counted immediately, although it is beyond the horizon.
            assertFalse(small.wheel().add(small.store(5, small.now() + HOUR.toMillis() * 9)));
            assertFalse(small.wheel().hasCapacity());
            small.advance(Duration.ofSeconds(3));
            assertEquals(5, small.gauge(Gauge.PENDING_MESSAGES));
            assertFalse(small.wheel().hasCapacity());
            small.storage.cancel(com.delaymesh.spi.MessageRef.parse("1-5"), 1);
            small.advance(Duration.ofSeconds(3));
            assertTrue(small.wheel().hasCapacity());

            small.storage.failNext(Operation.STAT, Fault.UNAVAILABLE, Integer.MAX_VALUE);
            small.store(6, small.now() + HOUR.toMillis() * 9);
            small.advance(Duration.ofSeconds(3));
            assertEquals(4, small.gauge(Gauge.PENDING_MESSAGES));
            assertTrue(small.wheel().hasCapacity());
            small.wheel().add(new ScheduleEntry("1-6", small.now() + HOUR.toMillis() * 9));
            assertFalse(small.wheel().hasCapacity());
            small.advance(Duration.ofSeconds(3));
            assertFalse(small.wheel().hasCapacity());
        }
    }

    @Test
    void loadsMoreThanTheLimits() {
        try (Bench small = new Bench(new TimeWheelConfig(5, 5))) {
            for (int i = 1; i <= 20; i++) {
                small.store(i, small.now() + 30_000);
            }
            small.acquire(1);
            small.settle();
            assertEquals(20, small.gauge(Gauge.TIMEWHEEL_ENTRIES));
            assertFalse(small.wheel().hasCapacity());
            small.advance(MINUTE);
            assertEquals(20, small.triggers.size());
        }
    }

    // Start and stop

    private void assertStopped(TimeWheel wheel) {
        assertTrue(bench.manager.find(WHEEL).isEmpty());
        assertTrue(bench.manager.all().isEmpty());
        assertEquals(Set.of(), bench.gauges.keySet());
        assertFalse(wheel.add(entry(50, Duration.ZERO)));
        assertFalse(wheel.add(entry(51, SECOND)));
        wheel.remove("1-51");
        int before = bench.triggers.size();
        bench.advance(HOUR.multipliedBy(2));
        assertEquals(before, bench.triggers.size());
        wheel.stop();
    }

    @Test
    void stopsWhenTheLeadershipIsLost() {
        bench.store(1, bench.now() - 1);
        bench.acquire(3);
        TimeWheel wheel = bench.wheel();
        assertEquals(WHEEL, wheel.id());
        assertEquals(3, wheel.epoch());
        assertEquals(List.of(wheel), List.copyOf(bench.manager.all()));
        assertEquals(3, bench.gauges.size());
        add(2, SECOND);
        bench.manager.onLost(WHEEL, 2);
        bench.manager.onLost("2", 3);
        bench.manager.fence(WHEEL, 2);
        bench.manager.fence(WHEEL, 4);
        bench.manager.fence("2", 3);
        assertEquals(wheel, bench.wheel());

        // With the load still to come.
        bench.manager.onLost(WHEEL, 3);
        assertStopped(wheel);
        assertTriggered();
        bench.manager.onLost(WHEEL, 3);
        bench.manager.fence(WHEEL, 3);

        bench.acquire(4);
        bench.advance(SECOND);
        assertTriggered("1-1");
        TimeWheel next = bench.wheel();
        next.add(entry(3, SECOND));
        bench.manager.fence(WHEEL, 4);
        assertStopped(next);
        bench.acquire(5);
        bench.manager.onLost(WHEEL, 9);
        assertTrue(bench.manager.find(WHEEL).isEmpty());
    }

    @Test
    void onlyANewerEpochReplacesATimeWheel() {
        bench.acquire(2);
        TimeWheel wheel = bench.wheel();
        add(1, SECOND);
        bench.acquire(2);
        assertEquals(wheel, bench.wheel());
        assertThrows(StaleEpochException.class, () -> bench.acquire(1));
        assertEquals(wheel, bench.wheel());
        bench.acquire(3);
        assertEquals(3, bench.wheel().epoch());
        assertFalse(wheel.add(entry(2, SECOND)));
        // It was only in the memory of the former one.
        bench.advance(MINUTE);
        assertTriggered();
        assertEquals(3, bench.gauges.size());
    }

    @Test
    void aFailedTakeoverLeavesNothingBehind() {
        bench.storage.failNext(Operation.TAKE_OVER, Fault.UNAVAILABLE, 1);
        assertThrows(StorageUnavailableException.class, () -> bench.acquire(1));
        assertTrue(bench.manager.find(WHEEL).isEmpty());
        assertEquals(Set.of(), bench.gauges.keySet());
        assertEquals(0, bench.work.size());
        bench.acquire(1);
        assertEquals(1, bench.wheel().epoch());
    }

    /** The recount after the takeover is the first write that notices a newer Leader. */
    @Test
    void stopsItselfWhenItsEpochIsRejected() {
        bench.storage.failNext(Operation.RECOUNT, Fault.UNAVAILABLE, 1);
        bench.acquire(1);
        TimeWheel wheel = bench.wheel();
        bench.settle();
        assertEquals(wheel, bench.wheel());
        bench.storage.takeOver(WHEEL, 2);
        bench.advance(Duration.ofSeconds(125));
        assertStopped(wheel);
    }

    @Test
    void recountsOncePerDay() {
        bench.acquire(1);
        TimeWheel wheel = bench.wheel();
        bench.advance(MINUTE.multipliedBy(5));
        bench.storage.takeOver(WHEEL, 2);
        bench.advance(HOUR.multipliedBy(23));
        assertEquals(wheel, bench.wheel());
        bench.advance(HOUR.multipliedBy(2));
        assertStopped(wheel);
    }

    @Test
    void acceptsNoTimeWheelsAfterItHasBeenClosed() {
        bench.acquire(1);
        TimeWheel wheel = bench.wheel();
        bench.manager.close();
        bench.manager.close();
        assertTrue(bench.work.isShutdown());
        assertStopped(wheel);
        assertThrows(IllegalStateException.class, () -> bench.acquire(2));
        assertEquals(1, bench.storage.currentEpoch(WHEEL));
    }
}
