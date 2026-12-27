// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;

/** Processes elements in several threads while the calling thread does something else. */
final class Concurrently {
    private static final int THREADS = 4;

    private Concurrently() {}

    static <T> void run(List<T> elements, Consumer<T> action, Runnable meanwhile)
            throws InterruptedException {
        Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < THREADS; t++) {
            int first = t;
            threads.add(
                    Thread.ofPlatform()
                            .start(() -> {
                                try {
                                    start.await();
                                    for (int i = first; i < elements.size(); i += THREADS) {
                                        action.accept(elements.get(i));
                                    }
                                } catch (Throwable e) {
                                    failures.add(e);
                                }
                            }));
        }
        start.countDown();
        while (threads.stream().anyMatch(Thread::isAlive)) {
            meanwhile.run();
        }
        for (Thread thread : threads) {
            thread.join();
        }
        meanwhile.run();
        assertEquals(List.of(), List.copyOf(failures));
    }
}
