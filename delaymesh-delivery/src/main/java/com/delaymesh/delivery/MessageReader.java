// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the state of the messages that are due, and passes those that really are to the queue of
 * their downstream. Thread-safe.
 */
final class MessageReader implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(MessageReader.class);
    private static final int THREADS = 32;
    private static final long MIN_DELAY_MILLIS = 1_000;
    private static final long MAX_DELAY_MILLIS = 5_000;

    private final StoragePlugin storage;
    private final DueMessages dueMessages;
    private final DownstreamQueues downstreams;
    private final Schedule schedule;
    private final Clock clock;
    private final ScheduledExecutorService timer;
    private final ReadQueue queue = new ReadQueue();
    private final StorageFailures failures = new StorageFailures("Reading a message that is due");

    /**
     * Creates a reader without threads.
     *
     * @param timer for {@link #readLater}. Refuses tasks only after {@link #close}
     */
    MessageReader(
            StoragePlugin storage,
            DueMessages dueMessages,
            DownstreamQueues downstreams,
            Schedule schedule,
            Clock clock,
            ScheduledExecutorService timer) {
        this.storage = storage;
        this.dueMessages = dueMessages;
        this.downstreams = downstreams;
        this.schedule = schedule;
        this.clock = clock;
        this.timer = timer;
    }

    void start() {
        ThreadFactory threads = Thread.ofVirtual().name("dm-delivery-read-", 1).factory();
        for (int i = 0; i < THREADS; i++) {
            threads.newThread(this::readAll).start();
        }
    }

    /** Reads a message in the background. Returns false if the reader is closed. */
    boolean read(DueMessage message) {
        return queue.offer(message);
    }

    /** Reads a message after 1 to 5 seconds, because the storage has failed. */
    void readLater(DueMessage message) {
        long delay = ThreadLocalRandom.current().nextLong(MIN_DELAY_MILLIS, MAX_DELAY_MILLIS + 1);
        try {
            timer.schedule(() -> read(message), delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            LOG.debug("Message {} is not read again: closed", message.ref().messageId());
            dueMessages.remove(message);
        }
    }

    /** Removes the messages of a time wheel that wait to be read. */
    void removeTimeWheel(String twId) {
        queue.removeIf(message -> message.ref().twId().equals(twId));
    }

    private void readAll() {
        for (DueMessage message = queue.take(); message != null; message = queue.take()) {
            try {
                readNow(message);
            } catch (RuntimeException | Error e) {
                // The thread must go on. The reconciliation finds the message again.
                dueMessages.remove(message);
                LOG.error(
                        "Message {} could not be prepared for its delivery",
                        message.ref().messageId(),
                        Failures.withoutMessage(e));
            }
        }
    }

    private void readNow(DueMessage message) {
        if (!dueMessages.contains(message)) {
            return;
        }
        Optional<MessageState> found;
        try {
            found = storage.findState(message.ref());
        } catch (RuntimeException | Error e) {
            failures.report(e);
            readLater(message);
            return;
        }
        failures.end();
        if (found.isEmpty() || found.get().status() != MessageStatus.PENDING) {
            dueMessages.remove(message);
            return;
        }
        MessageState state = found.get();
        if (state.nextAttemptAt() > clock.millis()) {
            // A retry was planned while the message was triggered. Claiming does not check this.
            if (dueMessages.remove(message)) {
                schedule.add(message.ref(), state.nextAttemptAt());
            }
            return;
        }
        downstreams.add(message, state.sinkType(), state.destination());
    }

    /** Ends the threads. One that waits for the storage ends after its answer. */
    @Override
    public void close() {
        queue.close();
    }
}
