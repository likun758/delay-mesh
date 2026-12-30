// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageQueries.IndexEntry;
import com.delaymesh.spi.storage.StorageException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes new messages to the index of the list, in batches and in a thread of its own. It gives up
 * instead of delaying anything: {@link ListIndexRepair} adds what is missing.
 */
final class ListIndexQueue implements AutoCloseable {
    static final int CAPACITY = 10_000;
    static final int MAX_BATCH = 500;
    private static final Logger LOG = LoggerFactory.getLogger(ListIndexQueue.class);
    private static final long INTERVAL_MILLIS = 200;
    private static final int MAX_ATTEMPTS = 4;
    private static final long CLOSE_TIMEOUT_MILLIS = 5_000;

    private final MessageQueries queries;
    private final Consumer<String> dropped;
    private final BlockingQueue<IndexEntry> waiting = new ArrayBlockingQueue<>(CAPACITY);
    private final Thread thread =
            Thread.ofPlatform().daemon().name("dm-server-list-index").unstarted(this::run);

    /** Whether the last batch has failed for another reason. Only used by the thread. */
    private boolean failedUnexpectedly;

    /**
     * @param dropped is told the time wheel of messages that are not written. It must return
     *     immediately, and not throw anything
     */
    ListIndexQueue(MessageQueries queries, Consumer<String> dropped) {
        this.queries = queries;
        this.dropped = dropped;
    }

    void start() {
        thread.start();
    }

    /** Adds a message, or drops it if there are too many. Never waits. */
    void offer(IndexEntry entry) {
        if (!waiting.offer(entry)) {
            drop(List.of(entry));
        }
    }

    private void drop(List<IndexEntry> entries) {
        entries.stream()
                .map(entry -> MessageRef.parse(entry.messageId()).twId())
                .collect(Collectors.toSet())
                .forEach(dropped);
    }

    private void run() {
        try {
            while (true) {
                write(nextBatch());
            }
        } catch (InterruptedException e) {
            LOG.debug("The index of the list is no longer written");
        }
    }

    /** Waits for a message, and then a moment for others. */
    private List<IndexEntry> nextBatch() throws InterruptedException {
        List<IndexEntry> batch = new ArrayList<>();
        batch.add(waiting.take());
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(INTERVAL_MILLIS);
        while (batch.size() < MAX_BATCH) {
            IndexEntry next = waiting.poll(end - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (next == null) {
                break;
            }
            batch.add(next);
        }
        return batch;
    }

    private void write(List<IndexEntry> batch) throws InterruptedException {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            if (attempt > 1) {
                Thread.sleep(INTERVAL_MILLIS);
            }
            try {
                queries.index(batch);
                failedUnexpectedly = false;
                return;
            } catch (StorageException e) {
                // Failures of the storage are logged where they are observed.
                LOG.debug("Writing the index of the list has failed: {}", e.getClass().getName());
            } catch (RuntimeException e) {
                // Once, because it could happen to every message.
                if (!failedUnexpectedly) {
                    failedUnexpectedly = true;
                    LOG.error("Writing the index of the list has failed unexpectedly", e);
                }
            }
        }
        drop(batch);
    }

    /** Does not wait until everything is written. */
    @Override
    public void close() {
        thread.interrupt();
        try {
            thread.join(CLOSE_TIMEOUT_MILLIS);
            if (thread.isAlive()) {
                LOG.warn("Closed, although the index of the list is still being written");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
