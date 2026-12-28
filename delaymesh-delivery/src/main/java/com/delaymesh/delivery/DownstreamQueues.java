// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.delivery.SinkTypeGauges.Counts;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.SequencedSet;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lets messages wait until their downstream and the node have a permit for them.
 *
 * <p>Only downstreams below their own limit take part in the distribution of the permits of the
 * node, so messages of a slow downstream never occupy those while they wait. The downstreams take
 * turns, with one message each. Thread-safe.
 */
final class DownstreamQueues {
    private static final Logger LOG = LoggerFactory.getLogger(DownstreamQueues.class);

    private final DeliveryConfig limits;
    private final DueMessages dueMessages;
    private final SinkTypeGauges gauges;
    private final Consumer<Slot> starter;

    /** Never held while waiting, or while calling the storage, a sink or the metrics. */
    private final Lock lock = new ReentrantLock();

    private final Condition idle = lock.newCondition();

    // Guarded by the lock.
    /** Those with messages that wait or are being delivered. Requests can name any number. */
    private final Map<String, Downstream> downstreams = new HashMap<>();

    /** Those which could start a message if the node had a permit, in the order of their turns. */
    private final SequencedSet<Downstream> turns = new LinkedHashSet<>();

    private final Map<String, Integer> inflightByTimeWheel = new HashMap<>();
    private int inflight;
    private boolean closed;

    private static final class Downstream {
        private final String destination;
        private final Deque<Slot> waiting = new ArrayDeque<>();
        private int inflight;

        private Downstream(String destination) {
            this.destination = destination;
        }
    }

    /** A place in a queue, and after the start the permits of the message. */
    static final class Slot {
        private final DueMessage message;
        private final Downstream downstream;
        private final Counts counts;

        private Slot(DueMessage message, Downstream downstream, Counts counts) {
            this.message = message;
            this.downstream = downstream;
            this.counts = counts;
        }

        DueMessage message() {
            return message;
        }
    }

    /**
     * Creates queues without messages.
     *
     * @param starter begins the delivery of a message that has got its permits, in a thread of its
     *     own. It has to call {@link #release} at the end. It is called while the lock is held, so
     *     that the messages of a downstream start in their order
     */
    DownstreamQueues(
            DeliveryConfig limits,
            DueMessages dueMessages,
            SinkTypeGauges gauges,
            Consumer<Slot> starter) {
        this.limits = limits;
        this.dueMessages = dueMessages;
        this.gauges = gauges;
        this.starter = starter;
    }

    /** Adds a message, unless its registration has been removed or the queues are closed. */
    void add(DueMessage message, String sinkType, String destination) {
        Counts counts = gauges.of(sinkType);
        Throwable failure;
        lock.lock();
        try {
            // Whoever removes the registration cleans the queues afterwards, so it finds this one.
            if (closed || !dueMessages.contains(message)) {
                return;
            }
            Downstream downstream = downstreams.computeIfAbsent(destination, Downstream::new);
            downstream.waiting.add(new Slot(message, downstream, counts));
            counts.waiting.incrementAndGet();
            joinTurns(downstream);
            failure = startNext();
        } finally {
            lock.unlock();
        }
        report(failure);
    }

    /** Returns the permits of a message, and starts others with them. */
    void release(Slot slot) {
        Throwable failure;
        lock.lock();
        try {
            returnPermits(slot);
            failure = startNext();
            if (inflight == 0) {
                idle.signalAll();
            }
        } finally {
            lock.unlock();
        }
        report(failure);
    }

    private void returnPermits(Slot slot) {
        slot.message.setStarted(false);
        slot.counts.inflight.decrementAndGet();
        slot.downstream.inflight--;
        inflight--;
        inflightByTimeWheel.computeIfPresent(
                slot.message.ref().twId(), (id, count) -> count == 1 ? null : count - 1);
        joinTurns(slot.downstream);
        removeIfUnused(slot.downstream);
    }

    /** Puts a downstream at the end if it can start a message and does not have a turn yet. */
    private void joinTurns(Downstream downstream) {
        if (!downstream.waiting.isEmpty()
                && downstream.inflight < limits.maxInflightPerDestination()) {
            turns.add(downstream);
        }
    }

    private void removeIfUnused(Downstream downstream) {
        if (downstream.waiting.isEmpty() && downstream.inflight == 0) {
            downstreams.remove(downstream.destination);
        }
    }

    /**
     * Starts messages as long as there are permits.
     *
     * @return why messages could not be started, null if there was no problem. The caller logs it
     *     after it has released the lock
     */
    private Throwable startNext() {
        Throwable failure = null;
        while (inflight < limits.maxInflight() && !turns.isEmpty()) {
            Downstream downstream = turns.removeFirst();
            Slot slot = downstream.waiting.removeFirst();
            slot.message.setStarted(true);
            slot.counts.waiting.decrementAndGet();
            slot.counts.inflight.incrementAndGet();
            downstream.inflight++;
            inflight++;
            inflightByTimeWheel.merge(slot.message.ref().twId(), 1, Integer::sum);
            joinTurns(downstream);
            try {
                starter.accept(slot);
            } catch (RuntimeException | Error e) {
                // Forgotten, so that the reconciliation can trigger the message again.
                dueMessages.remove(slot.message);
                returnPermits(slot);
                failure = e;
            }
        }
        return failure;
    }

    private static void report(Throwable failure) {
        if (failure != null) {
            LOG.error(
                    "Deliveries could not be started. Their messages are triggered again later",
                    Failures.withoutMessage(failure));
        }
    }

    /** Removes the messages of a time wheel that wait. Those that have started are not affected. */
    void removeTimeWheel(String twId) {
        lock.lock();
        try {
            for (Downstream downstream : downstreams.values()) {
                downstream.waiting.removeIf(slot -> {
                    boolean matches = slot.message.ref().twId().equals(twId);
                    if (matches) {
                        slot.counts.waiting.decrementAndGet();
                    }
                    return matches;
                });
            }
            removeEmptyQueues();
        } finally {
            lock.unlock();
        }
    }

    private void removeEmptyQueues() {
        turns.removeIf(downstream -> downstream.waiting.isEmpty());
        downstreams
                .values()
                .removeIf(downstream -> downstream.waiting.isEmpty() && downstream.inflight == 0);
    }

    /** Removes all messages that wait, and accepts no others. */
    void close() {
        lock.lock();
        try {
            closed = true;
            for (Downstream downstream : downstreams.values()) {
                downstream.waiting.forEach(slot -> slot.counts.waiting.decrementAndGet());
                downstream.waiting.clear();
            }
            removeEmptyQueues();
        } finally {
            lock.unlock();
        }
    }

    /** Returns the number of messages that have got their permits and not returned them yet. */
    int inflight() {
        lock.lock();
        try {
            return inflight;
        } finally {
            lock.unlock();
        }
    }

    int inflight(String twId) {
        lock.lock();
        try {
            return inflightByTimeWheel.getOrDefault(twId, 0);
        } finally {
            lock.unlock();
        }
    }

    /** Returns the number of downstreams in memory. */
    int size() {
        lock.lock();
        try {
            return downstreams.size();
        } finally {
            lock.unlock();
        }
    }

    /** Waits until no message holds a permit. Returns whether this happened in time. */
    boolean awaitIdle(Duration timeout) throws InterruptedException {
        long remaining = timeout.toNanos();
        lock.lockInterruptibly();
        try {
            while (inflight > 0) {
                if (remaining <= 0) {
                    return false;
                }
                remaining = idle.awaitNanos(remaining);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }
}
