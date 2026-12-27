// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import java.time.Duration;

/** The timer of one time wheel. Thread-safe. */
interface TimerBackend {
    void start();

    /** Runs a task once in the timer thread. Does nothing after {@link #stop}. */
    Cancellable schedule(Runnable task, Duration delay);

    /**
     * Ends the timer thread, possibly only after this method has returned. May be called
     * repeatedly, and by a task of this timer.
     */
    void stop();

    /** A scheduled task. */
    interface Cancellable {
        /** Prevents the task from running, unless it is starting at this moment. */
        void cancel();
    }
}
