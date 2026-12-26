// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** Runs actions at the same moment. */
final class Concurrently {

    private Concurrently() {}

    interface RoundAction<T> {
        T run(int round, int thread) throws Exception;
    }

    interface Round<T> {
        void check(int round, List<T> results);
    }

    /** Each round starts when the check of the previous one is done. */
    static <T> void run(int rounds, int threads, RoundAction<T> action, Round<T> round)
            throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            for (int r = 0; r < rounds; r++) {
                int current = r;
                CyclicBarrier start = new CyclicBarrier(threads);
                List<Callable<T>> tasks = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    int thread = t;
                    tasks.add(() -> {
                        start.await(30, TimeUnit.SECONDS);
                        return action.run(current, thread);
                    });
                }
                List<T> results = new ArrayList<>();
                for (Future<T> future : executor.invokeAll(tasks, 60, TimeUnit.SECONDS)) {
                    results.add(future.get());
                }
                round.check(r, results);
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
