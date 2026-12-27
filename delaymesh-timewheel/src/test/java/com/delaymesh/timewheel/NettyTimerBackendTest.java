// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * With real timers, so these tests have to wait. The limit needs a separate thread, because {@link
 * CompletableFuture#join} cannot be interrupted.
 */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NettyTimerBackendTest {
    private final NettyTimerBackend timers = new NettyTimerBackend();

    @AfterEach
    void stop() {
        timers.stop();
    }

    private Thread timerThread() {
        CompletableFuture<Thread> thread = new CompletableFuture<>();
        timers.schedule(() -> thread.complete(Thread.currentThread()), Duration.ZERO);
        return thread.join();
    }

    @Test
    void runsATaskInTheTimerThreadAfterTheDelay() {
        timers.start();
        CompletableFuture<Long> end = new CompletableFuture<>();
        long start = System.nanoTime();
        timers.schedule(() -> end.complete(System.nanoTime()), Duration.ofMillis(250));
        assertTrue(end.join() - start >= Duration.ofMillis(250).toNanos(), "too early");
        assertTrue(timerThread().getName().startsWith("dm-tw-timer"));
    }

    @Test
    void doesNotRunACancelledTask() throws InterruptedException {
        timers.start();
        AtomicBoolean cancelled = new AtomicBoolean();
        CountDownLatch later = new CountDownLatch(1);
        timers.schedule(() -> cancelled.set(true), Duration.ofMillis(200)).cancel();
        timers.schedule(later::countDown, Duration.ofMillis(500));
        later.await();
        assertFalse(cancelled.get());
    }

    @Test
    void canBeStoppedByItsOwnTask() throws InterruptedException {
        timers.start();
        Thread thread = timerThread();
        AtomicBoolean ranLater = new AtomicBoolean();
        timers.schedule(() -> ranLater.set(true), Duration.ofSeconds(1));
        timers.schedule(timers::stop, Duration.ZERO);
        thread.join();
        assertFalse(ranLater.get());
    }

    /** Netty itself would wait for the task, and the two of them for each other. */
    @Test
    void twoTimersCanStopEachOther() throws InterruptedException {
        NettyTimerBackend other = new NettyTimerBackend();
        CountDownLatch both = new CountDownLatch(2);
        CountDownLatch stopped = new CountDownLatch(2);
        timers.schedule(() -> stopTogether(other, both, stopped), Duration.ZERO);
        other.schedule(() -> stopTogether(timers, both, stopped), Duration.ZERO);
        assertTrue(stopped.await(20, TimeUnit.SECONDS));
    }

    private static void stopTogether(
            TimerBackend other, CountDownLatch both, CountDownLatch stopped) {
        both.countDown();
        try {
            both.await();
        } catch (InterruptedException e) {
            // Netty interrupts the task when its timer is stopped, which the other one may do
            // first.
            Thread.currentThread().interrupt();
        }
        other.stop();
        stopped.countDown();
    }

    @Test
    void ignoresCallsAfterTheStop() throws InterruptedException {
        timers.start();
        Thread thread = timerThread();
        timers.stop();
        timers.stop();
        thread.join();
        timers.start();
        AtomicBoolean ran = new AtomicBoolean();
        timers.schedule(() -> ran.set(true), Duration.ZERO).cancel();
        assertFalse(ran.get());
    }
}
