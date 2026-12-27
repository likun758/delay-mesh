// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import java.time.Duration;
import java.util.Comparator;
import java.util.concurrent.PriorityBlockingQueue;

/** Timers that run in the thread of the test when it says so, and otherwise like the real ones. */
final class ManualTimers {
    private final PriorityBlockingQueue<Task> tasks =
            new PriorityBlockingQueue<>(100, Comparator.comparingLong(task -> task.time));

    /** The time of the timers, which does not follow adjustments of the clock. */
    private volatile long elapsed;

    private static final class Task {
        private final Backend owner;
        private final Runnable action;
        private final long time;
        private volatile boolean cancelled;

        Task(Backend owner, Runnable action, long time) {
            this.owner = owner;
            this.action = action;
            this.time = time;
        }
    }

    TimerBackend create() {
        return new Backend();
    }

    /** Lets time pass and runs what is due by then. The clock is not changed. */
    void pass(Duration duration) {
        elapsed += duration.toMillis();
        runDue();
    }

    void runDue() {
        for (Task task = tasks.peek(); task != null && task.time <= elapsed; task = tasks.peek()) {
            tasks.remove(task);
            if (!task.cancelled && task.owner.running) {
                task.action.run();
            }
        }
    }

    /** Returns when the next task is due, from now on. */
    Duration untilNext() {
        tasks.removeIf(task -> task.cancelled || task.owner.stopped);
        Task next = tasks.peek();
        return next == null
                ? Duration.ofDays(1)
                : Duration.ofMillis(Math.max(0, next.time - elapsed));
    }

    private final class Backend implements TimerBackend {
        private volatile boolean running;
        private volatile boolean stopped;

        @Override
        public void start() {
            running = true;
        }

        @Override
        public Cancellable schedule(Runnable action, Duration delay) {
            if (stopped) {
                return () -> {};
            }
            if (delay.compareTo(Duration.ofHours(1)) > 0) {
                throw new AssertionError("longer than an hour: " + delay);
            }
            Task task = new Task(this, action, elapsed + Math.max(0, delay.toMillis()));
            tasks.add(task);
            return () -> task.cancelled = true;
        }

        @Override
        public void stop() {
            running = false;
            stopped = true;
        }
    }
}
