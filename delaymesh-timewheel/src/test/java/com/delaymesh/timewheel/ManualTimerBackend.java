// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Timers whose time only passes when a test tells it to, and whose tasks run in the thread of the
 * test. All timers of one {@link Time} move together. Thread-safe.
 */
final class ManualTimerBackend implements TimerBackend {
    private final Time time;

    /** Whether timers can be cancelled. Otherwise it is always too late, which may happen. */
    private final boolean cancels;

    private boolean started;
    private boolean stopped;

    ManualTimerBackend(Time time, boolean cancels) {
        this.time = time;
        this.cancels = cancels;
    }

    private record Task(ManualTimerBackend owner, Runnable action, long at) {}

    /** The time of the timers. It is independent of the clock, like the real one. */
    static final class Time {
        private final List<Task> tasks = new ArrayList<>();
        private long now;

        /** Moves the time forward, and then runs what is due. */
        void pass(Duration duration) {
            synchronized (this) {
                now += duration.toMillis();
            }
            runDue();
        }

        void runDue() {
            for (Optional<Task> task = takeDue(); task.isPresent(); task = takeDue()) {
                task.get().action().run();
            }
        }

        private synchronized Optional<Task> takeDue() {
            Optional<Task> due =
                    tasks.stream()
                            .filter(task -> task.owner().started && task.at() <= now)
                            .min(Comparator.comparingLong(Task::at));
            due.ifPresent(this::discard);
            return due;
        }

        private synchronized void discard(Task task) {
            tasks.removeIf(other -> other == task);
        }

        /** Returns the time until the next task, or the maximum if it is later. */
        synchronized Duration untilNext(Duration maximum) {
            long next = tasks.stream().mapToLong(Task::at).min().orElse(Long.MAX_VALUE);
            return Duration.ofMillis(Math.clamp(next - now, 0, maximum.toMillis()));
        }
    }

    @Override
    public void start() {
        synchronized (time) {
            started = !stopped;
        }
    }

    @Override
    public Cancellable schedule(Runnable action, Duration delay) {
        synchronized (time) {
            Task task = new Task(this, action, time.now + delay.toMillis());
            if (!stopped) {
                time.tasks.add(task);
            }
            return () -> {
                if (cancels) {
                    time.discard(task);
                }
            };
        }
    }

    @Override
    public void stop() {
        synchronized (time) {
            stopped = true;
            started = false;
            time.tasks.removeIf(task -> task.owner() == this);
        }
    }
}
