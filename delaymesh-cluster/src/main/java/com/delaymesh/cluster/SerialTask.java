// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.time.Duration;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/**
 * Runs an action in a pool, but never twice at the same time. Requests during a run lead to one
 * more run, so that the last run always begins after the last request. At any time there are at
 * most one task and one delayed task in the pool.
 */
final class SerialTask {
    private static final Logger LOG = LoggerFactory.getLogger(SerialTask.class);

    /** When to try again what has failed. */
    static final Duration RETRY_DELAY = Duration.ofSeconds(1);

    private final ScheduledThreadPoolExecutor pool;
    private final BooleanSupplier action;

    // Guarded by this.
    private boolean submitted;
    private boolean requested;
    private boolean retryScheduled;

    /**
     * @param action returns false if it has to run again after {@link #RETRY_DELAY}, even if nobody
     *     requests it. The same happens if it throws
     */
    SerialTask(ScheduledThreadPoolExecutor pool, BooleanSupplier action) {
        this.pool = pool;
        this.action = action;
    }

    /** Runs the action soon. */
    synchronized void request() {
        requested = true;
        if (!submitted) {
            submitted = true;
            pool.execute(this::run);
        }
    }

    /** Allows the next delayed task first: the run may fail before this method has returned. */
    private synchronized void retry() {
        retryScheduled = false;
        request();
    }

    private void run() {
        synchronized (this) {
            requested = false;
        }
        boolean done = false;
        try {
            done = action.getAsBoolean();
        } catch (RuntimeException | Error e) {
            if (pool.isShutdown()) {
                LOG.debug("Interrupted by closing", e);
            } else {
                LOG.atLevel(DependencyFailures.levelOf(e, Level.ERROR))
                        .log("A task has failed and will be repeated", e);
            }
        }
        finish(done);
    }

    private synchronized void finish(boolean done) {
        if (!done && !retryScheduled) {
            retryScheduled = true;
            pool.schedule(this::retry, RETRY_DELAY.toMillis(), TimeUnit.MILLISECONDS);
        }
        submitted = requested;
        if (submitted) {
            // As a new task, so that others get their turn in between.
            pool.execute(this::run);
        }
    }
}
