// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logs that a step fails because of the storage. Thousands of messages can be affected at the same
 * time, and a single one again and again, so there is at most one warning per minute. Thread-safe.
 */
final class StorageFailures {
    private static final Logger LOG = LoggerFactory.getLogger(StorageFailures.class);
    private static final long INTERVAL_NANOS = Duration.ofMinutes(1).toNanos();

    private final String step;
    private final LongSupplier nanoTime;
    private final AtomicLong nextWarning;

    StorageFailures(String step) {
        this(step, System::nanoTime);
    }

    /** Creates an instance with another source for the elapsed time. */
    StorageFailures(String step, LongSupplier nanoTime) {
        this.step = step;
        this.nanoTime = nanoTime;
        nextWarning = new AtomicLong(nanoTime.getAsLong());
    }

    void report(Throwable failure) {
        if (mayWarn()) {
            LOG.warn("{} has failed and is repeated", step, Failures.withoutMessage(failure));
        } else {
            LOG.debug("{} has failed: {}", step, failure.getClass().getName());
        }
    }

    /** Returns whether the last warning is long enough ago. The next one has to wait then. */
    boolean mayWarn() {
        long now = nanoTime.getAsLong();
        long next = nextWarning.get();
        return now - next >= 0 && nextWarning.compareAndSet(next, now + INTERVAL_NANOS);
    }
}
