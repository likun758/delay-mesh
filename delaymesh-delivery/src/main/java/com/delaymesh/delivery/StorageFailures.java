// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logs that a step fails because of the storage. Thousands of messages can be affected at the same
 * time, so only the first failure is a warning, until the step succeeds again. Thread-safe.
 */
final class StorageFailures {
    private static final Logger LOG = LoggerFactory.getLogger(StorageFailures.class);

    private final String step;
    private final AtomicBoolean failing = new AtomicBoolean();

    StorageFailures(String step) {
        this.step = step;
    }

    void report(Throwable failure) {
        if (failing.compareAndSet(false, true)) {
            LOG.warn("{} has failed and is repeated", step, Failures.withoutMessage(failure));
        } else {
            LOG.debug("{} still fails: {}", step, failure.getClass().getName());
        }
    }

    /** The step has succeeded. */
    void end() {
        if (failing.get() && failing.compareAndSet(true, false)) {
            LOG.info("{} succeeds again", step);
        }
    }
}
