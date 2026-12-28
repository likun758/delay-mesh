// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class StorageFailuresTest {
    @Test
    void warnsOncePerMinute() {
        AtomicLong time = new AtomicLong(Long.MAX_VALUE - 5);
        StorageFailures failures = new StorageFailures("Testing", time::get);
        assertTrue(failures.mayWarn());
        assertFalse(failures.mayWarn());
        time.addAndGet(Duration.ofMinutes(1).toNanos() - 1);
        assertFalse(failures.mayWarn());
        time.incrementAndGet();
        assertTrue(failures.mayWarn());
        assertFalse(failures.mayWarn());
    }
}
