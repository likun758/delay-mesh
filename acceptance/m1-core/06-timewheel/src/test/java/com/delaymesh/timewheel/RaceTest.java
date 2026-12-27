// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Bench.HOUR;
import static com.delaymesh.timewheel.Bench.id;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Checks 3 and 4: submissions, loads, triggers and removals at the same time. */
class RaceTest {
    private static final int ROUNDS = 1_000;
    private static final int THREADS = 4;

    /**
     * Whoever comes later has to register the message: the load, if it finds the message in the
     * storage, or else the one who submits it, who then sees the new horizon.
     */
    @Test
    void noMessageIsLostBetweenSubmissionAndLoad() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(THREADS)) {
            for (int round = 0; round < ROUNDS; round++) {
                try (Bench bench = new Bench()) {
                    bench.acquire(1);
                    bench.settle();
                    // 11:09, a moment before the load of the hour from 12:00 to 13:00.
                    bench.advance(Duration.ofMinutes(39));
                    TimeWheel wheel = bench.wheel();
                    long horizon = Bench.NINE + HOUR.toMillis() * 3;
                    CyclicBarrier start = new CyclicBarrier(THREADS + 1);
                    List<Future<?>> submitters = new ArrayList<>();
                    for (int t = 0; t < THREADS; t++) {
                        int first = t * 100 + 1;
                        submitters.add(
                                pool.submit(() -> {
                                    start.await();
                                    for (int i = first; i < first + 25; i++) {
                                        wheel.add(bench.store(i, horizon + i));
                                    }
                                    return null;
                                }));
                    }
                    bench.clock.advance(Duration.ofMinutes(12));
                    start.await();
                    bench.timers.pass(Duration.ofMinutes(12));
                    bench.settle();
                    for (Future<?> submitter : submitters) {
                        submitter.get();
                    }
                    int current = round;
                    assertEquals(
                            THREADS * 25,
                            bench.gauge(Gauge.TIMEWHEEL_ENTRIES),
                            () -> "registered in round " + current);
                    if (round % 100 == 0) {
                        bench.advance(HOUR);
                        assertEquals(THREADS * 25, bench.triggers.size());
                        assertEquals(0, bench.recovered.get());
                    }
                }
            }
        }
    }

    /** Each registration is triggered at most once, and the last one is not lost. */
    @Test
    void registrationsAreTriggeredAtMostOnce() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < ROUNDS; round++) {
                try (Bench bench = new Bench()) {
                    bench.acquire(1);
                    bench.settle();
                    TimeWheel wheel = bench.wheel();
                    long due = bench.now() + 1_000;
                    int count = 20;
                    for (int i = 1; i <= count; i++) {
                        wheel.add(new ScheduleEntry(id(i), due));
                    }
                    CyclicBarrier start = new CyclicBarrier(3);
                    // Numbers 1 to 10 get a later time, from 11 on they are removed.
                    Future<?> replacing =
                            pool.submit(() -> {
                                start.await();
                                for (int i = 1; i <= 10; i++) {
                                    wheel.add(new ScheduleEntry(id(i), due + 500));
                                }
                                return null;
                            });
                    Future<?> removing =
                            pool.submit(() -> {
                                start.await();
                                for (int i = 11; i <= count; i++) {
                                    wheel.remove(id(i));
                                }
                                return null;
                            });
                    bench.clock.advance(Duration.ofSeconds(1));
                    start.await();
                    bench.timers.pass(Duration.ofSeconds(1));
                    replacing.get();
                    removing.get();
                    bench.advance(Duration.ofSeconds(1));

                    Map<Bench.Trigger, Long> counts =
                            bench.triggers.stream()
                                    .map(t ->
                                            new Bench.Trigger(t.messageId(), t.nextAttemptAt(), 0))
                                    .collect(
                                            Collectors.groupingBy(
                                                    Function.identity(), Collectors.counting()));
                    counts.forEach((trigger, n) -> assertEquals(1, n, trigger::toString));
                    for (int i = 1; i <= 10; i++) {
                        assertTrue(
                                counts.containsKey(new Bench.Trigger(id(i), due + 500, 0)),
                                "the last registration is lost");
                    }
                    assertEquals(0, bench.gauge(Gauge.TIMEWHEEL_ENTRIES));
                }
            }
        }
    }

    /** The reconciliation finds messages in the storage whose retry is planned at this moment. */
    @Test
    void reconcilingDoesNotRemoveANewerRegistration() throws Exception {
        int count = 50;
        try (ExecutorService pool = Executors.newFixedThreadPool(1)) {
            for (int round = 0; round < ROUNDS / 2; round++) {
                try (Bench bench = new Bench()) {
                    bench.acquire(1);
                    bench.advance(Duration.ofSeconds(59));
                    bench.accepts = false;
                    for (int i = 1; i <= count; i++) {
                        bench.store(i, bench.now() - 60_000);
                    }
                    TimeWheel wheel = bench.wheel();
                    long later = bench.now() + Duration.ofMinutes(5).toMillis();
                    CyclicBarrier start = new CyclicBarrier(2);
                    Future<?> retries =
                            pool.submit(() -> {
                                start.await();
                                for (int i = 1; i <= count; i++) {
                                    wheel.add(new ScheduleEntry(id(i), later));
                                }
                                return null;
                            });
                    start.await();
                    bench.advance(Duration.ofSeconds(2));
                    retries.get();
                    int current = round;
                    assertEquals(
                            count,
                            bench.gauge(Gauge.TIMEWHEEL_ENTRIES),
                            () -> "registered in round " + current);
                }
            }
        }
    }
}
