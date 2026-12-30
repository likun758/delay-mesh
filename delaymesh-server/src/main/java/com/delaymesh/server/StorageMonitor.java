// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.spi.storage.StoragePlugin;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Checks whether the storage can be used, in a thread of its own. A check begins every second. They
 * never overlap: if one takes longer, the next one begins as soon as it has ended.
 */
final class StorageMonitor implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(StorageMonitor.class);

    /** One failure may be an accident. */
    private static final int FAILURES_UNTIL_UNAVAILABLE = 2;

    private static final long CLOSE_TIMEOUT_SECONDS = 5;

    private final StoragePlugin storage;
    private final ScheduledExecutorService thread =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("dm-server-storage-monitor").factory());

    // Only used by the thread.
    /** Null until something is known. */
    private Boolean available;

    private int failures;

    StorageMonitor(StoragePlugin storage) {
        this.storage = storage;
    }

    /**
     * Begins with the checks.
     *
     * @param listener is told the first result and every change
     */
    void start(Consumer<Boolean> listener) {
        thread.scheduleAtFixedRate(() -> check(listener), 0, 1, TimeUnit.SECONDS);
    }

    /** Checks once. */
    void check(Consumer<Boolean> listener) {
        try {
            storage.loadMeta();
            failures = 0;
            report(true, listener);
        } catch (RuntimeException e) {
            failures++;
            // Without the message, which could contain addresses.
            LOG.debug("The storage cannot be used: {}", e.getClass().getName());
            if (failures >= FAILURES_UNTIL_UNAVAILABLE) {
                report(false, listener);
            }
        }
    }

    private void report(boolean result, Consumer<Boolean> listener) {
        if (available != null && available == result) {
            return;
        }
        available = result;
        // At DEBUG, because the failures of the storage are logged with the requests themselves.
        LOG.debug("The storage is {}", result ? "available" : "not available");
        listener.accept(result);
    }

    @Override
    public void close() {
        thread.shutdownNow();
        try {
            if (!thread.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                LOG.warn("Closed, although a check of the storage has not ended yet");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
