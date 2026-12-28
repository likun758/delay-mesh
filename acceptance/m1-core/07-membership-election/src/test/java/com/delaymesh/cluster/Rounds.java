// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.IntConsumer;

/** Repeats a test, several times at once. Each round has its own cluster. */
final class Rounds {
    private static final int AT_ONCE = 3;

    private Rounds() {}

    static void run(int count, IntConsumer round) {
        try (ExecutorService pool = Executors.newFixedThreadPool(AT_ONCE)) {
            List<Future<?>> rounds = new ArrayList<>();
            for (int i = 1; i <= count; i++) {
                int number = i;
                rounds.add(pool.submit(() -> round.accept(number)));
            }
            for (int i = 0; i < count; i++) {
                rounds.get(i).get();
            }
        } catch (ExecutionException e) {
            throw new AssertionError("a round failed: " + e.getCause().getMessage(), e.getCause());
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
