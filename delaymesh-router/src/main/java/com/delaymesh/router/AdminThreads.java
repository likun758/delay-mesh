// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.spi.storage.StorageException;
import io.opentelemetry.context.Context;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs what administrators request. Not more than a fixed number of accesses to the storage run at
 * the same time, and a caller never waits longer than the limit, even if an access hangs.
 */
final class AdminThreads implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(AdminThreads.class);

    /** Includes the time that is spent waiting for others. */
    private static final Duration LIMIT = Duration.ofSeconds(5);

    /** Queries can read a lot. */
    private static final int MAX_QUERIES = 4;

    /** Reading the counts of a time wheel is a small request. */
    private static final int MAX_READS = 32;

    private final ExecutorService executor =
            Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("dm-router-admin-", 1).factory());
    private final Semaphore queries = new Semaphore(MAX_QUERIES, true);
    private final Semaphore reads = new Semaphore(MAX_READS, true);

    /**
     * Runs a query.
     *
     * @throws DelayMeshException if the storage fails, or the limit has passed
     */
    <T> T query(Supplier<T> query) {
        long end = System.nanoTime() + LIMIT.toNanos();
        return await(start(queries, query), end);
    }

    /**
     * Reads several values at the same time. Those that cannot be read within the limit are empty.
     */
    <T> List<Optional<T>> readAll(List<Supplier<T>> values) {
        long end = System.nanoTime() + LIMIT.toNanos();
        List<Future<T>> running = values.stream().map(value -> start(reads, value)).toList();
        List<Optional<T>> results = new ArrayList<>();
        for (Future<T> value : running) {
            try {
                results.add(Optional.of(await(value, end)));
            } catch (DelayMeshException e) {
                results.add(Optional.empty());
            }
        }
        return results;
    }

    /**
     * Runs the same task in several threads, and waits until all of them have ended. There are
     * fewer threads, or none, if this node is stopping.
     */
    void runInParallel(int threads, Runnable task) {
        List<Future<?>> running = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                running.add(executor.submit(Context.current().wrap(task)));
            }
        } catch (RejectedExecutionException e) {
            LOG.debug("The node is stopping: {} of {} threads run", running.size(), threads);
        }
        try {
            for (Future<?> ended : running) {
                ended.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            throw new IllegalStateException(e.getCause());
        } finally {
            // Has no effect on those that have ended.
            running.forEach(future -> future.cancel(true));
        }
    }

    private <T> Future<T> start(Semaphore places, Supplier<T> task) {
        Callable<T> limited =
                () -> {
                    places.acquire();
                    try {
                        return task.get();
                    } finally {
                        places.release();
                    }
                };
        try {
            return executor.submit(Context.current().wrap(limited));
        } catch (RejectedExecutionException e) {
            // This node is stopping.
            throw Errors.storageUnavailable();
        }
    }

    /** Gives up when the limit has passed. The place of a task that hangs remains taken. */
    private static <T> T await(Future<T> task, long end) {
        try {
            return task.get(Math.max(0, end - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            task.cancel(true);
            throw Errors.storageUnavailable();
        } catch (InterruptedException e) {
            task.cancel(true);
            Thread.currentThread().interrupt();
            throw Errors.storageUnavailable();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failure
                    && !(failure instanceof StorageException)) {
                throw failure;
            }
            throw Errors.storageUnavailable();
        }
    }

    /** Interrupts everything that is still running. */
    @Override
    public void close() {
        executor.shutdownNow();
    }
}
