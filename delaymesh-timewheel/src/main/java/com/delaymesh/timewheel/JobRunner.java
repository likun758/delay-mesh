// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Runs the background jobs of one time wheel, one after the other. At any time it has at most one
 * task in the pool, so the queue of the pool is never longer than the number of time wheels.
 * Thread-safe.
 */
final class JobRunner {
    /** The jobs, in the order in which they run. */
    enum Job {
        LOAD,
        RECONCILE,
        STAT,
        RECOUNT
    }

    private final Executor workers;
    private final Consumer<Job> action;
    private final BooleanSupplier stopped;

    /** The jobs that wait or run. Guarded by this, like {@link #submitted}. */
    private final Set<Job> outstanding = EnumSet.noneOf(Job.class);

    private boolean submitted;

    /**
     * Creates a runner.
     *
     * @param stopped whether the pool may refuse tasks because the time wheel has been stopped
     */
    JobRunner(Executor workers, Consumer<Job> action, BooleanSupplier stopped) {
        this.workers = workers;
        this.action = action;
        this.stopped = stopped;
    }

    /**
     * Runs the jobs in the background. Those that have not finished since last time are skipped.
     */
    void request(Set<Job> jobs) {
        synchronized (this) {
            outstanding.addAll(jobs);
            if (submitted) {
                return;
            }
            submitted = true;
        }
        submit();
    }

    private void submit() {
        try {
            workers.execute(this::runOutstanding);
        } catch (RejectedExecutionException e) {
            // The pool is only closed after all time wheels have been stopped.
            if (!stopped.getAsBoolean()) {
                throw e;
            }
        }
    }

    private void runOutstanding() {
        Set<Job> jobs;
        synchronized (this) {
            jobs = EnumSet.copyOf(outstanding);
        }
        try {
            jobs.forEach(action);
        } finally {
            finish(jobs);
        }
    }

    /** Continues with a new task, so that other time wheels get their turn in between. */
    private void finish(Set<Job> jobs) {
        synchronized (this) {
            outstanding.removeAll(jobs);
            submitted = !outstanding.isEmpty();
            if (!submitted) {
                return;
            }
        }
        submit();
    }
}
