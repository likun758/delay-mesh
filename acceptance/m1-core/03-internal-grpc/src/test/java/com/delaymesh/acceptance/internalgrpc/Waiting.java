// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/** Waits for something that happens in the background. */
final class Waiting {
    private Waiting() {}

    static void until(Duration limit, BooleanSupplier condition, String description) {
        long end = System.nanoTime() + limit.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, () -> "not within " + limit + ": " + description);
            Leader.sleep(10);
        }
    }
}
