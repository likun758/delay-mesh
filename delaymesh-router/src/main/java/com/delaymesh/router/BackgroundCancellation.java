// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import io.opentelemetry.context.Context;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cancels messages that may have been created although their request has failed. The creation may
 * even happen later than the first attempt, so NOT_FOUND does not end the attempts. They end when
 * the message was found, or when its time wheel has been deleted.
 */
final class BackgroundCancellation implements AutoCloseable {
    /** When to try it, counted from the moment at which the result turned out to be unknown. */
    static final List<Duration> DELAYS =
            List.of(Duration.ofSeconds(1), Duration.ofSeconds(5), Duration.ofSeconds(15));

    static final int MAX_MESSAGES = 10_000;

    private static final Logger LOG = LoggerFactory.getLogger(BackgroundCancellation.class);
    private static final int THREADS = 8;
    private static final long CLOSE_TIMEOUT_SECONDS = 3;

    /** One warning for so many messages that were dropped. */
    private static final int DROPS_PER_WARNING = 1_000;

    private final Function<MessageRef, CancelResult> cancel;
    private final List<Duration> delays;
    private final int maxMessages;
    private final ScheduledThreadPoolExecutor pool;

    // Guarded by this.
    /** The next attempt of each message, the oldest message first. */
    private final Map<MessageRef, Future<?>> pending = new LinkedHashMap<>();

    private long dropped;
    private boolean closed;

    /**
     * @param cancel hands the cancellation to the Leader, and throws an exception without a result
     */
    BackgroundCancellation(
            Function<MessageRef, CancelResult> cancel, List<Duration> delays, int maxMessages) {
        this.cancel = cancel;
        this.delays = delays;
        this.maxMessages = maxMessages;
        // Its queue has at most one task for each pending message.
        pool =
                new ScheduledThreadPoolExecutor(
                        THREADS,
                        Thread.ofPlatform().daemon().name("dm-router-cancel-", 1).factory());
        pool.setRemoveOnCancelPolicy(true);
        pool.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    /** Begins to cancel a message. */
    void add(MessageRef ref) {
        long failedAt = System.nanoTime();
        boolean warn = false;
        synchronized (this) {
            if (closed) {
                return;
            }
            if (pending.size() >= maxMessages) {
                dropOldest();
                warn = dropped++ % DROPS_PER_WARNING == 0;
            }
            schedule(ref, 0, failedAt);
        }
        if (warn) {
            LOG.warn(
                    "More than {} messages have to be cancelled. The oldest ones are given up, and"
                            + " may be delivered",
                    maxMessages);
        }
    }

    /** Requires the lock. */
    private void dropOldest() {
        Iterator<Future<?>> oldest = pending.values().iterator();
        oldest.next().cancel(false);
        oldest.remove();
    }

    /** Requires the lock. */
    private void schedule(MessageRef ref, int attempt, long failedAt) {
        long delay = failedAt + delays.get(attempt).toNanos() - System.nanoTime();
        // The attempts belong to the trace of the request that has failed.
        Runnable task = Context.current().wrap(() -> run(ref, attempt, failedAt));
        pending.put(ref, pool.schedule(task, delay, TimeUnit.NANOSECONDS));
    }

    private void run(MessageRef ref, int attempt, long failedAt) {
        boolean done = isCancelled(ref);
        boolean last = attempt + 1 == delays.size();
        synchronized (this) {
            // It may have been dropped, or everything has been closed.
            if (closed || !pending.containsKey(ref)) {
                return;
            }
            if (!done && !last) {
                schedule(ref, attempt + 1, failedAt);
                return;
            }
            pending.remove(ref);
        }
        if (!done) {
            // At DEBUG: when the storage fails, this happens to every request. Each caller has been
            // told that the message may exist.
            LOG.debug(
                    "Message {} was not found or could not be cancelled. It may be delivered,"
                            + " although its request has failed",
                    ref.messageId());
        }
    }

    /** Returns whether the message does not wait for its delivery, and never will. */
    private boolean isCancelled(MessageRef ref) {
        try {
            CancelResult.Type result = cancel.apply(ref).type();
            LOG.debug("Message {}: cancelled in the background: {}", ref.messageId(), result);
            return result != CancelResult.Type.NOT_FOUND;
        } catch (HandoverException e) {
            if (e.failure() == HandoverException.Failure.CLOSED) {
                LOG.debug("Message {}: its time wheel has been deleted", ref.messageId());
                return true;
            }
            LOG.debug("Message {}: not cancelled yet: {}", ref.messageId(), e.failure());
        } catch (RuntimeException e) {
            LOG.error(
                    "Message {}: the cancellation has failed",
                    ref.messageId(),
                    Errors.withoutMessage(e));
        }
        return false;
    }

    /** Gives up all messages. Waits a moment for the attempts that are running. */
    @Override
    public void close() {
        int remaining;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            remaining = pending.size();
            pending.clear();
        }
        if (remaining > 0) {
            LOG.warn("{} messages are not cancelled, because of the stop", remaining);
        }
        pool.shutdown();
        try {
            if (!pool.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                LOG.warn("Closed, although a cancellation has not ended yet");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
