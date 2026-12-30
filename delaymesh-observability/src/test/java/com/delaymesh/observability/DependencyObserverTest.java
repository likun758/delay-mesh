// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class DependencyObserverTest {

    /** What a module calls. */
    public interface Store {

        String findState(String id);

        void close();
    }

    private static final class Unavailable extends RuntimeException {
        private static final long serialVersionUID = 1;
    }

    private final List<String> calls = new ArrayList<>();

    /** Seconds, which the test sets. */
    private long now;

    private Supplier<String> behavior = () -> "found";

    private final DelayMeshMetrics metrics =
            new DelayMeshMetrics() {
                @Override
                public void dependencyCalled(
                        String dependency, String operation, String result, Duration duration) {
                    calls.add(
                            String.join(" ", dependency, operation, result)
                                    + " "
                                    + duration.toSeconds());
                }
            };

    private final DependencyObserver observer =
            new DependencyObserver(
                    "redis",
                    Unavailable.class::isInstance,
                    NoSuchElementException.class::isInstance,
                    metrics,
                    () -> Duration.ofSeconds(now).toNanos());

    private final Store store =
            observer.observe(
                    Store.class,
                    new Store() {
                        @Override
                        public String findState(String id) {
                            return behavior.get() + " " + id;
                        }

                        @Override
                        public void close() {
                            behavior.get();
                        }
                    },
                    Set.of("close"));

    @Test
    void measuresRequestsAndNothingElse() {
        behavior =
                () -> {
                    now += 2;
                    return "found";
                };

        assertEquals("found 1", store.findState("1"));
        store.close();

        assertEquals(List.of("redis find_state success 2"), calls);
    }

    @Test
    void anAnswerIsNoFailure() {
        behavior =
                () -> {
                    throw new NoSuchElementException("an answer");
                };

        assertThrows(NoSuchElementException.class, () -> store.findState("1"));

        assertEquals(List.of("redis find_state success 0"), calls);
    }

    @Test
    void whatSaysNothingAboutTheDependencyIsNotMeasured() {
        behavior =
                () -> {
                    throw new IllegalStateException("closed");
                };

        assertThrows(IllegalStateException.class, () -> store.findState("1"));

        assertEquals(List.of(), calls);
    }

    @Test
    void aFailureIsCountedAndPassedOn() {
        behavior =
                () -> {
                    throw new Unavailable();
                };

        assertThrows(Unavailable.class, () -> store.findState("1"));

        assertEquals(List.of("redis find_state failure 0"), calls);
    }

    @Test
    void whatBelongsToEveryObjectIsNoRequest() {
        assertTrue(store.toString().contains("DependencyObserverTest"));

        assertEquals(List.of(), calls);
    }
}
