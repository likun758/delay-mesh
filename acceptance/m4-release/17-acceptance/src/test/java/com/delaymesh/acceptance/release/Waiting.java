// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Waits for the real time, or for something that happens in the background. */
final class Waiting {
    private Waiting() {}

    static void until(int seconds, BooleanSupplier condition) {
        until(seconds, condition, () -> "");
    }

    /**
     * @param state what a failure reports
     */
    static void until(int seconds, BooleanSupplier condition, Supplier<String> state) {
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(
                    System.nanoTime() < end,
                    () -> "not within " + seconds + " seconds " + state.get());
            // Some conditions read a long log, and must not slow down what is measured.
            sleep(100);
        }
    }

    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
