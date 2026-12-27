// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import java.time.Duration;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/** Timers with a resolution of 100 milliseconds, which are never early. */
final class NettyTimerBackend implements TimerBackend {
    private static final long TICK_MILLIS = 100;
    private static final int SLOTS = 512;
    private static final String THREAD_NAME = "dm-tw-timer-";
    private static final ThreadFactory THREADS =
            Thread.ofPlatform().daemon().name(THREAD_NAME, 1).factory();

    private final HashedWheelTimer timer =
            new HashedWheelTimer(THREADS, TICK_MILLIS, TimeUnit.MILLISECONDS, SLOTS);

    private volatile boolean stopped;

    /** Synchronized with {@link #stop}, because a stopped Netty timer refuses to start. */
    @Override
    public synchronized void start() {
        if (!stopped) {
            timer.start();
        }
    }

    @Override
    public Cancellable schedule(Runnable task, Duration delay) {
        try {
            Timeout timeout =
                    timer.newTimeout(
                            ignored -> task.run(), delay.toMillis(), TimeUnit.MILLISECONDS);
            return timeout::cancel;
        } catch (IllegalStateException e) {
            if (!stopped) {
                throw e;
            }
            return () -> {};
        }
    }

    /**
     * Always uses another thread. Netty waits until the current task has ended, so it does not
     * allow a task to stop its own timer, and two timers whose tasks stop each other would wait
     * forever.
     */
    @Override
    public synchronized void stop() {
        if (!stopped) {
            stopped = true;
            Thread.ofPlatform().daemon().name(THREAD_NAME + "stop").start(timer::stop);
        }
    }
}
