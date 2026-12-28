// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class SerialTaskTest {
    private final ScheduledThreadPoolExecutor pool = ClusterThreads.pool("test", 4);
    private final AtomicInteger runs = new AtomicInteger();

    @AfterEach
    void close() {
        pool.shutdownNow();
    }

    @Test
    void combinesRequestsAndNeverRunsTwiceAtOnce() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        Semaphore started = new Semaphore(0);
        AtomicBoolean running = new AtomicBoolean();
        AtomicBoolean overlapped = new AtomicBoolean();
        SerialTask task =
                new SerialTask(
                        pool,
                        () -> {
                            overlapped.compareAndSet(false, !running.compareAndSet(false, true));
                            started.release();
                            awaitUninterrupted(release);
                            runs.incrementAndGet();
                            running.set(false);
                            return true;
                        });
        task.request();
        assertTrue(started.tryAcquire(10, TimeUnit.SECONDS));
        for (int i = 0; i < 100; i++) {
            task.request();
        }
        release.countDown();
        Await.until("the second run", () -> runs.get() == 2 && pool.getActiveCount() == 0);
        assertTrue(pool.getQueue().isEmpty());
        assertFalse(overlapped.get());
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void repeatsWhatIsNotDone() {
        long start = System.nanoTime();
        SerialTask task =
                new SerialTask(
                        pool,
                        () -> {
                            if (runs.incrementAndGet() == 1) {
                                throw new IllegalStateException("a failure of the test");
                            }
                            return runs.get() == 3;
                        });
        task.request();
        Await.until("the third run", () -> runs.get() == 3);
        assertTrue(System.nanoTime() - start >= Duration.ofSeconds(2).toNanos());
        Await.until("the end of it", () -> pool.getActiveCount() == 0);
        assertTrue(pool.getQueue().isEmpty());
        assertEquals(3, runs.get());
    }
}
