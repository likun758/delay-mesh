// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StorageException;
import java.time.Duration;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/** Waits for something that happens in another process, by asking again and again. */
final class Await {
    private static final Duration LIMIT = Duration.ofSeconds(30);

    private Await() {}

    static void until(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + LIMIT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, () -> "not within " + LIMIT + ": " + what);
            LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
        }
    }

    /** Repeats an operation until the storage works again. */
    static void untilItWorks(Runnable operation) {
        until(
                "the storage works",
                () -> {
                    try {
                        operation.run();
                        return true;
                    } catch (StorageException e) {
                        return false;
                    }
                });
    }
}
