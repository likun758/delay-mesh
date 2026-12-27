// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static com.delaymesh.timewheel.Fixture.BASE;
import static com.delaymesh.timewheel.Fixture.HOUR;
import static com.delaymesh.timewheel.Fixture.MINUTE;
import static com.delaymesh.timewheel.Fixture.SECOND;
import static com.delaymesh.timewheel.Fixture.START;
import static com.delaymesh.timewheel.Fixture.entry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConcurrencyTest {
    private static final int ROUNDS = 1_000;

    private final ExecutorService threads = Executors.newCachedThreadPool();

    @AfterEach
    void close() {
        threads.close();
    }

    /** Runs all actions at the same time, the first one in this thread. */
    private void together(Runnable first, List<Runnable> others) throws Exception {
        CyclicBarrier start = new CyclicBarrier(others.size() + 1);
        List<Future<?>> running = new ArrayList<>();
        for (Runnable other : others) {
            running.add(
                    threads.submit(() -> {
                        start.await();
                        other.run();
                        return null;
                    }));
        }
        start.await();
        first.run();
        for (Future<?> future : running) {
            future.get();
        }
    }

    @Test
    void noMessageIsLostWhileTheHorizonMoves() throws Exception {
        for (int round = 0; round < ROUNDS; round++) {
            try (Fixture fixture = new Fixture()) {
                TimeWheel wheel = fixture.acquireAndLoad();
                List<Runnable> submitters = new ArrayList<>();
                for (int thread = 0; thread < 4; thread++) {
                    int first = thread * 10 + 1;
                    submitters.add(() -> {
                        for (int i = first; i < first + 10; i++) {
                            wheel.add(fixture.store(i, BASE + 2 * HOUR + i));
                        }
                    });
                }
                fixture.clock.advance(Duration.ofMinutes(40));
                together(
                        () -> {
                            fixture.time.pass(Duration.ofMinutes(40));
                            fixture.settle();
                        },
                        submitters);
                assertEquals(40, fixture.entries(), "round " + round);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void eachRegistrationTriggersAtMostOnce(boolean timersCanBeCancelled) throws Exception {
        TimeWheelConfig config = new TimeWheelConfig(100, 100);
        for (int round = 0; round < ROUNDS; round++) {
            try (Fixture fixture = new Fixture(config, timersCanBeCancelled)) {
                TimeWheel wheel = fixture.acquireAndLoad();
                List<ScheduleEntry> replacements = new ArrayList<>();
                for (int i = 1; i <= 20; i++) {
                    wheel.add(entry(i, START + SECOND));
                    if (i <= 10) {
                        replacements.add(entry(i, START + 2 * SECOND));
                    }
                }
                // Before the threads start, so that no delay is computed with the former time but
                // begins at the new one.
                fixture.clock.advance(Duration.ofSeconds(1));
                together(
                        () -> fixture.time.pass(Duration.ofSeconds(1)),
                        List.of(
                                () -> replacements.forEach(wheel::add),
                                () -> {
                                    for (int i = 11; i <= 20; i++) {
                                        wheel.remove(entry(i, 0).messageId());
                                    }
                                }));
                fixture.jump(SECOND);
                List<ScheduleEntry> triggered = fixture.triggeredEntries();
                assertEquals(triggered.size(), new HashSet<>(triggered).size(), "round " + round);
                assertTrue(triggered.containsAll(replacements), "round " + round);
                assertEquals(0, fixture.entries());
            }
        }
    }

    @Test
    void theReconciliationKeepsARetryThatIsPlannedMeanwhile() throws Exception {
        for (int round = 0; round < ROUNDS; round++) {
            try (Fixture fixture = new Fixture()) {
                TimeWheel wheel = fixture.acquireAndLoad();
                fixture.handler = entry -> false;
                for (int i = 1; i <= 20; i++) {
                    wheel.add(fixture.store(i, START + 30 * MINUTE));
                }
                // Overdue, but the timers still wait.
                fixture.clock.advance(Duration.ofMinutes(31));
                fixture.time.pass(Duration.ofMinutes(1));
                together(
                        fixture.workers::runAll,
                        List.of(() -> {
                            for (int i = 1; i <= 20; i++) {
                                wheel.add(entry(i, START + HOUR));
                            }
                        }));
                assertEquals(20, fixture.entries(), "round " + round);
            }
        }
    }

    @Test
    void nothingIsRegisteredAfterAStop() throws Exception {
        for (int round = 0; round < ROUNDS; round++) {
            try (Fixture fixture = new Fixture()) {
                LeaderTimeWheel wheel = (LeaderTimeWheel) fixture.acquireAndLoad();
                together(
                        wheel::stop,
                        List.of(() -> {
                            for (int i = 1; i <= 20; i++) {
                                wheel.add(entry(i, START + MINUTE));
                            }
                        }));
                assertEquals(0, wheel.size(), "round " + round);
            }
        }
    }
}
