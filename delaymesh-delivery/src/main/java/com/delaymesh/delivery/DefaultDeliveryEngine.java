// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.delivery.DownstreamQueues.Slot;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Puts the steps of the delivery together. A message is registered in {@link DueMessages}, read by
 * {@link MessageReader}, waits in {@link DownstreamQueues} and is delivered by {@link
 * MessageDelivery} in a virtual thread of its own.
 */
final class DefaultDeliveryEngine implements DeliveryEngine {
    private static final Logger LOG = LoggerFactory.getLogger(DefaultDeliveryEngine.class);
    private static final int MAX_LIMIT = 100_000;
    private static final long RECOVERY_SECONDS = 5;
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);

    private final TimeWheelRegistry timeWheels;
    private final DueMessages dueMessages = new DueMessages();
    private final SinkTypeGauges gauges;
    private final DownstreamQueues downstreams;
    private final MessageReader reader;
    private final MessageDelivery delivery;
    private final InterruptedDeliveries interrupted;
    private final ThreadFactory threads = Thread.ofVirtual().name("dm-delivery-", 1).factory();

    /** Never runs anything that waits. Has at most one task for each registered message. */
    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofVirtual().name("dm-delivery-timer").factory());

    /** The epoch of each time wheel that has been taken over. */
    private final ConcurrentMap<String, Long> epochs = new ConcurrentHashMap<>();

    private final AtomicBoolean closed = new AtomicBoolean();

    /** Creates an engine that does nothing before {@link #start}. */
    DefaultDeliveryEngine(
            StoragePlugin storage,
            SinkRegistry sinks,
            TimeWheelRegistry timeWheels,
            RetryPolicy retryPolicy,
            DelayMeshMetrics metrics,
            Clock clock,
            DeliveryConfig config) {
        checkLimit("maxInflight", config.maxInflight());
        checkLimit("maxInflightPerDestination", config.maxInflightPerDestination());
        this.timeWheels = timeWheels;
        Schedule schedule = new Schedule(timeWheels);
        gauges = new SinkTypeGauges(metrics);
        downstreams =
                new DownstreamQueues(
                        config,
                        dueMessages,
                        gauges,
                        slot -> threads.newThread(() -> deliver(slot)).start());
        reader = new MessageReader(storage, dueMessages, downstreams, schedule, clock, timer);
        delivery =
                new MessageDelivery(
                        storage,
                        timeWheels,
                        dueMessages,
                        schedule,
                        retryPolicy,
                        metrics,
                        clock,
                        new SinkCaller(sinks));
        interrupted =
                new InterruptedDeliveries(
                        storage,
                        timeWheels,
                        dueMessages,
                        schedule,
                        metrics,
                        clock,
                        Thread.ofVirtual().name("dm-delivery-recover-", 1).factory());
    }

    private static void checkLimit(String name, int value) {
        if (value < 1 || value > MAX_LIMIT) {
            throw new IllegalArgumentException(name + " must be between 1 and " + MAX_LIMIT);
        }
    }

    void start() {
        reader.start();
        timer.scheduleWithFixedDelay(
                interrupted::checkAll, RECOVERY_SECONDS, RECOVERY_SECONDS, TimeUnit.SECONDS);
    }

    @Override
    public boolean onDue(ScheduleEntry entry) {
        if (closed.get()) {
            return false;
        }
        MessageRef ref = MessageRef.parse(entry.messageId());
        long epoch = timeWheels.find(ref.twId()).map(TimeWheel::epoch).orElse(0L);
        DueMessage message = dueMessages.add(ref, epoch);
        if (message == null) {
            return false;
        }
        if (!reader.read(message)) {
            // Closed in the meantime.
            dueMessages.remove(message);
            return false;
        }
        return true;
    }

    /** Runs in a thread of its own. Returns the permits in any case. */
    private void deliver(Slot slot) {
        DueMessage message = slot.message();
        boolean readAgain = false;
        try {
            readAgain = delivery.run(message);
        } catch (RuntimeException | Error e) {
            // If the message was claimed, it is recovered when the lease has expired.
            LOG.error(
                    "Message {}: the delivery has ended unexpectedly",
                    message.ref().messageId(),
                    Failures.withoutMessage(e));
        } finally {
            if (!readAgain) {
                dueMessages.remove(message);
            }
            downstreams.release(slot);
        }
        if (readAgain) {
            reader.readLater(message);
        }
    }

    @Override
    public void onAcquired(Leadership leadership, SwitchReason reason) {
        if (closed.get()) {
            throw new IllegalStateException("the delivery is closed");
        }
        epochs.merge(leadership.twId(), leadership.epoch(), Math::max);
        if (reason == SwitchReason.FAILOVER) {
            interrupted.takeOver(leadership.twId(), leadership.epoch());
        }
    }

    @Override
    public void onLost(String twId, long epoch) {
        if (closed.get() || epoch < epochs.getOrDefault(twId, 0L)) {
            return;
        }
        epochs.remove(twId);
        // First the registrations: whoever puts one of the messages into a queue at this moment
        // either notices it, or has done so before the queue is cleaned.
        dueMessages.removeWaiting(message -> message.ref().twId().equals(twId));
        reader.removeTimeWheel(twId);
        downstreams.removeTimeWheel(twId);
    }

    @Override
    public int inflight() {
        return downstreams.inflight();
    }

    @Override
    public int inflight(String twId) {
        return downstreams.inflight(twId);
    }

    @Override
    public boolean awaitIdle(Duration timeout) throws InterruptedException {
        return downstreams.awaitIdle(timeout);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        interrupted.close();
        timer.shutdownNow();
        reader.close();
        downstreams.close();
        dueMessages.removeWaiting(message -> true);
        try {
            if (!awaitIdle(CLOSE_TIMEOUT)) {
                LOG.warn("Closed, although {} deliveries have not ended yet", inflight());
            }
        } catch (InterruptedException e) {
            LOG.warn("Closed by an interrupt, {} deliveries have not ended yet", inflight());
            Thread.currentThread().interrupt();
        }
        gauges.close();
    }
}
