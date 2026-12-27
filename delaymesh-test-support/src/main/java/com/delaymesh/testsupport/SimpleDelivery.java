// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.TargetNotAllowedException;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;
import java.util.Set;
import java.util.UUID;

/**
 * A delivery without background threads, for tests only: {@link #runUntilIdle} delivers the
 * messages in the calling thread. Thread-safe.
 *
 * <p>A failure is retried after 30 seconds, at most 5 times. Interrupted deliveries are not
 * recovered, and an unexpected failure of the storage is thrown to the caller.
 */
public final class SimpleDelivery implements DeliveryStage {
    private static final long LEASE = Duration.ofSeconds(60).toMillis();
    private static final long RETRY_DELAY = Duration.ofSeconds(30).toMillis();
    private static final int MAX_RETRIES = 5;

    private final StoragePlugin storage;
    private final SinkRegistry sinks;
    private final TimeWheelRegistry timeWheels;
    private final Clock clock;
    private final Listener listener = new Listener();

    /** Protects all fields below. Never held while calling anything else. */
    private final Object lock = new Object();

    private final SequencedSet<MessageRef> queue = new LinkedHashSet<>();

    /**
     * The messages that have left the queue and are being delivered. Losing the time wheel does not
     * remove them, because a delivery that has started is finished nevertheless.
     */
    private final Set<MessageRef> delivering = new HashSet<>();

    private final Map<String, Long> epochs = new HashMap<>();
    private boolean closed;

    public SimpleDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry timeWheels, Clock clock) {
        this.storage = storage;
        this.sinks = sinks;
        this.timeWheels = timeWheels;
        this.clock = clock;
    }

    @Override
    public DueMessageHandler handler() {
        return this::enqueue;
    }

    @Override
    public LeadershipListener listener() {
        return listener;
    }

    @Override
    public void runUntilIdle() {
        Optional<MessageRef> next = dequeue();
        while (next.isPresent()) {
            process(next.get());
            next = dequeue();
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            closed = true;
            queue.clear();
        }
    }

    private boolean enqueue(ScheduleEntry entry) {
        MessageRef ref = MessageRef.parse(entry.messageId());
        synchronized (lock) {
            return !closed && !delivering.contains(ref) && queue.add(ref);
        }
    }

    private Optional<MessageRef> dequeue() {
        synchronized (lock) {
            if (queue.isEmpty()) {
                return Optional.empty();
            }
            MessageRef ref = queue.removeFirst();
            delivering.add(ref);
            return Optional.of(ref);
        }
    }

    private void release(MessageRef ref) {
        synchronized (lock) {
            delivering.remove(ref);
        }
    }

    private void process(MessageRef ref) {
        Optional<ScheduleEntry> retry;
        try {
            retry = deliverAndRecord(ref);
        } finally {
            release(ref);
        }
        // Only after the release, or the trigger of the retry could be rejected. The time wheel is
        // looked up again, because this node may have taken over once more in the meantime.
        retry.ifPresent(
                entry -> timeWheels.find(ref.twId()).ifPresent(current -> current.add(entry)));
    }

    /** Returns the retry if one has been stored. */
    private Optional<ScheduleEntry> deliverAndRecord(MessageRef ref) {
        Optional<TimeWheel> timeWheel = timeWheels.find(ref.twId());
        if (timeWheel.isEmpty()) {
            return Optional.empty();
        }
        Optional<ClaimedMessage> claimed = claim(ref, timeWheel.get().epoch());
        if (claimed.isEmpty()) {
            return Optional.empty();
        }
        MessageState state = claimed.get().state();
        long startedAt = clock.millis();
        DeliveryResult result = deliver(claimed.get());
        DeliveryOutcome outcome = outcome(state, startedAt, result);
        if (storage.complete(outcome) && outcome.target() == MessageStatus.PENDING) {
            return Optional.of(new ScheduleEntry(ref.messageId(), outcome.nextAttemptAt()));
        }
        return Optional.empty();
    }

    private Optional<ClaimedMessage> claim(MessageRef ref, long epoch) {
        DeliveryLease lease =
                new DeliveryLease(UUID.randomUUID().toString(), clock.millis() + LEASE);
        try {
            return storage.claim(ref, lease, epoch);
        } catch (StaleEpochException e) {
            timeWheels.fence(ref.twId(), epoch);
            return Optional.empty();
        }
    }

    private DeliveryResult deliver(ClaimedMessage message) {
        MessageState state = message.state();
        DeliveryRequest request =
                new DeliveryRequest(
                        state.ref().messageId(),
                        state.attempt(),
                        state.deliverAt(),
                        message.payload(),
                        state.traceParent());
        try {
            return sinks.prepare(state.sinkType(), message.sinkConfig()).deliver(request);
        } catch (UnsupportedSinkException e) {
            return DeliveryResult.retryable("SINK_NOT_INSTALLED", e.getMessage());
        } catch (TargetNotAllowedException e) {
            return DeliveryResult.permanent("SINK_TARGET_NOT_ALLOWED", e.getMessage());
        } catch (InvalidConfigException e) {
            return DeliveryResult.permanent("INVALID_SINK_CONFIG", e.getMessage());
        } catch (RuntimeException e) {
            // Without the message, which may contain sensitive data.
            return DeliveryResult.retryable("SINK_ERROR", e.getClass().getName());
        }
    }

    private DeliveryOutcome outcome(MessageState state, long startedAt, DeliveryResult result) {
        long finishedAt = clock.millis();
        MessageStatus target =
                switch (result.type()) {
                    case SUCCESS -> MessageStatus.DELIVERED;
                    case RETRYABLE_FAILURE ->
                            state.retryCount() < MAX_RETRIES
                                    ? MessageStatus.PENDING
                                    : MessageStatus.FAILED;
                    case PERMANENT_FAILURE -> MessageStatus.FAILED;
                };
        return new DeliveryOutcome(
                state.ref(),
                state.attemptId(),
                target,
                startedAt,
                finishedAt,
                target == MessageStatus.PENDING ? Long.valueOf(finishedAt + RETRY_DELAY) : null,
                result.errorCode(),
                result.errorSummary());
    }

    private final class Listener implements LeadershipListener {
        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            synchronized (lock) {
                epochs.merge(leadership.twId(), leadership.epoch(), Math::max);
            }
        }

        @Override
        public void onLost(String twId, long epoch) {
            synchronized (lock) {
                if (epoch >= epochs.getOrDefault(twId, 0L)) {
                    epochs.remove(twId);
                    queue.removeIf(ref -> ref.twId().equals(twId));
                }
            }
        }
    }
}
