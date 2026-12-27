// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.DeliveryStage;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;

/**
 * A delivery that is independent of {@code SimpleDelivery}, correct unless it is given a fault. Its
 * retries are as far apart as those of iteration 09 can be.
 */
final class OtherDelivery implements DeliveryStage {

    enum Fault {
        NONE,
        DELIVERS_WITHOUT_CLAIM,
        CLAIMS_AFTER_DELIVERY,
        DELIVERS_AGAIN_IF_TRIGGERED_AGAIN,
        IGNORES_FAILED_WRITE_BACK,
        NEVER_WRITES_BACK,
        DOES_NOT_RECORD_SUCCESS,
        DELIVERS_TWICE,
        DOES_NOT_RETRY,
        DOES_NOT_SCHEDULE_RETRY,
        RETRIES_PERMANENT_FAILURE,
        RETRIES_ONCE_TOO_OFTEN,
        RETRIES_ONCE_TOO_FEW
    }

    private static final long LEASE = Duration.ofMinutes(1).toMillis();
    private static final long LONGEST_FIRST_RETRY = Duration.ofSeconds(36).toMillis();

    private final StoragePlugin storage;
    private final SinkRegistry sinks;
    private final TimeWheelRegistry timeWheels;
    private final Clock clock;
    private final Fault fault;

    /** The messages that were created, for deliveries without a claim. */
    private final Map<String, CreateCommand> created;

    private final Queue<ScheduleEntry> queue = new ArrayDeque<>();

    OtherDelivery(
            StoragePlugin storage,
            SinkRegistry sinks,
            TimeWheelRegistry timeWheels,
            Clock clock,
            Fault fault,
            Map<String, CreateCommand> created) {
        this.storage = storage;
        this.sinks = sinks;
        this.timeWheels = timeWheels;
        this.clock = clock;
        this.fault = fault;
        this.created = created;
    }

    @Override
    public DueMessageHandler handler() {
        return entry -> !queue.contains(entry) && queue.add(entry);
    }

    @Override
    public LeadershipListener listener() {
        return new LeadershipListener() {
            @Override
            public void onAcquired(Leadership leadership, SwitchReason reason) {}

            @Override
            public void onLost(String twId, long epoch) {
                queue.removeIf(e -> MessageRef.parse(e.messageId()).twId().equals(twId));
            }
        };
    }

    @Override
    public void runUntilIdle() {
        for (ScheduleEntry entry = queue.poll(); entry != null; entry = queue.poll()) {
            MessageRef ref = MessageRef.parse(entry.messageId());
            timeWheels.find(ref.twId()).ifPresent(wheel -> process(ref, wheel));
        }
    }

    private void process(MessageRef ref, TimeWheel wheel) {
        if (fault == Fault.DELIVERS_WITHOUT_CLAIM) {
            deliver(ref, storage.findState(ref).orElseThrow().attempt() + 1);
            return;
        }
        long startedAt = clock.millis();
        DeliveryResult early = null;
        if (fault == Fault.CLAIMS_AFTER_DELIVERY) {
            early = deliver(ref, storage.findState(ref).orElseThrow().attempt() + 1);
        }
        String attemptId = UUID.randomUUID().toString();
        Optional<ClaimedMessage> claimed =
                storage.claim(ref, new DeliveryLease(attemptId, startedAt + LEASE), wheel.epoch());
        if (claimed.isEmpty()) {
            MessageState current = storage.findState(ref).orElseThrow();
            if (fault == Fault.DELIVERS_AGAIN_IF_TRIGGERED_AGAIN
                    && current.status() == MessageStatus.DELIVERED) {
                deliver(ref, current.attempt() + 1);
            }
            return;
        }
        MessageState state = claimed.get().state();
        DeliveryResult result = early != null ? early : deliver(ref, state.attempt());
        if (fault == Fault.DELIVERS_TWICE) {
            deliver(ref, state.attempt());
        }
        boolean lost =
                fault == Fault.NEVER_WRITES_BACK
                        || (fault == Fault.DOES_NOT_RECORD_SUCCESS
                                && result.type() == DeliveryResult.Type.SUCCESS);
        if (!lost) {
            writeBack(state, attemptId, result, startedAt, wheel);
        }
    }

    private void writeBack(
            MessageState state,
            String attemptId,
            DeliveryResult result,
            long startedAt,
            TimeWheel wheel) {
        MessageStatus target = target(result, state.retryCount());
        long now = clock.millis();
        Long next =
                target == MessageStatus.PENDING
                        ? now + (LONGEST_FIRST_RETRY << Math.min(state.retryCount(), 4))
                        : null;
        boolean written =
                storage.complete(
                        new DeliveryOutcome(
                                state.ref(),
                                fault == Fault.IGNORES_FAILED_WRITE_BACK ? "other" : attemptId,
                                target,
                                startedAt,
                                now,
                                next,
                                result.errorCode(),
                                result.errorSummary()));
        if ((written || fault == Fault.IGNORES_FAILED_WRITE_BACK)
                && next != null
                && fault != Fault.DOES_NOT_SCHEDULE_RETRY) {
            wheel.add(new ScheduleEntry(state.ref().messageId(), next));
        }
    }

    private MessageStatus target(DeliveryResult result, int retryCount) {
        int maxRetries =
                switch (fault) {
                    case DOES_NOT_RETRY -> 0;
                    case RETRIES_ONCE_TOO_FEW -> 4;
                    case RETRIES_ONCE_TOO_OFTEN -> 6;
                    default -> 5;
                };
        return switch (result.type()) {
            case SUCCESS -> MessageStatus.DELIVERED;
            case RETRYABLE_FAILURE ->
                    retryCount < maxRetries ? MessageStatus.PENDING : MessageStatus.FAILED;
            case PERMANENT_FAILURE ->
                    fault == Fault.RETRIES_PERMANENT_FAILURE && retryCount < maxRetries
                            ? MessageStatus.PENDING
                            : MessageStatus.FAILED;
        };
    }

    private DeliveryResult deliver(MessageRef ref, int attempt) {
        CreateCommand message = created.get(ref.messageId());
        try {
            return sinks.prepare(message.sinkType(), message.sinkConfig())
                    .deliver(
                            new DeliveryRequest(
                                    ref.messageId(),
                                    attempt,
                                    message.deliverAt(),
                                    message.payload(),
                                    null));
        } catch (InvalidConfigException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {}
}
