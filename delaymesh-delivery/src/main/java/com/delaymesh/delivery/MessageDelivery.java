// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.delivery.ResultWriter.Written;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.LoggingEventBuilder;

/**
 * Delivers one message that has got its permits: claims it, calls the sink, records the result and
 * schedules a retry. Runs in the thread of the delivery. Thread-safe.
 */
final class MessageDelivery {
    private static final Logger LOG = LoggerFactory.getLogger(MessageDelivery.class);
    private static final long LEASE_MILLIS = Duration.ofSeconds(60).toMillis();
    private static final int ATTEMPT_ID_BYTES = 16;

    private final StoragePlugin storage;
    private final TimeWheelRegistry timeWheels;
    private final DueMessages dueMessages;
    private final Schedule schedule;
    private final RetryPolicy retryPolicy;
    private final DelayMeshMetrics metrics;
    private final Clock clock;
    private final SinkCaller sinks;
    private final ResultWriter results;
    private final SecureRandom random = new SecureRandom();
    private final StorageFailures failures = new StorageFailures("Claiming a message");

    MessageDelivery(
            StoragePlugin storage,
            TimeWheelRegistry timeWheels,
            DueMessages dueMessages,
            Schedule schedule,
            RetryPolicy retryPolicy,
            DelayMeshMetrics metrics,
            Clock clock,
            SinkCaller sinks) {
        this.storage = storage;
        this.timeWheels = timeWheels;
        this.dueMessages = dueMessages;
        this.schedule = schedule;
        this.retryPolicy = retryPolicy;
        this.metrics = metrics;
        this.clock = clock;
        this.sinks = sinks;
        results = new ResultWriter(storage, clock);
    }

    /**
     * Delivers a message, if it still can be claimed.
     *
     * @return whether the message has to be read again later, because the storage has failed or
     *     this node leads in a newer epoch. It must remain in {@link DueMessages} then
     */
    boolean run(DueMessage message) {
        MessageRef ref = message.ref();
        Optional<TimeWheel> timeWheel = timeWheels.find(ref.twId());
        if (timeWheel.isEmpty() || !dueMessages.contains(message)) {
            return false;
        }
        long epoch = timeWheel.get().epoch();
        message.setEpoch(epoch);
        DeliveryLease lease = new DeliveryLease(newAttemptId(), clock.millis() + LEASE_MILLIS);
        Optional<ClaimedMessage> claimed;
        try {
            claimed = storage.claim(ref, lease, epoch);
        } catch (StaleEpochException e) {
            LOG.debug("Time wheel {} has another Leader, epoch {} is over", ref.twId(), epoch);
            timeWheels.fence(ref.twId(), epoch);
            // If this node leads again already, the new time wheel may have triggered the message
            // in vain while it was still registered.
            return timeWheels.find(ref.twId()).filter(t -> t.epoch() != epoch).isPresent();
        } catch (RuntimeException | Error e) {
            failures.report(e);
            return true;
        }
        claimed.ifPresent(content -> {
            DeliveryTrace trace = DeliveryTrace.start(content.state());
            trace.run(() -> deliver(message, content, lease, trace));
        });
        return false;
    }

    private String newAttemptId() {
        byte[] bytes = new byte[ATTEMPT_ID_BYTES];
        random.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    private void deliver(
            DueMessage message, ClaimedMessage content, DeliveryLease lease, DeliveryTrace trace) {
        long startedAt = clock.millis();
        MessageState state = content.state();
        if (state.attempt() == 1) {
            metrics.deliveryStarted(
                    state.sinkType(), Duration.ofMillis(startedAt - state.deliverAt()));
        }
        DeliveryResult result = sinks.deliver(content, trace.traceParent());
        DeliveryOutcome outcome = outcome(state, lease.attemptId(), startedAt, result);
        Written written = results.write(outcome, lease.leaseUntil());
        report(state, outcome, written, trace);

        // First removed, then scheduled: the time wheel may trigger the message at once.
        boolean current = dueMessages.remove(message);
        if (outcome.target() == MessageStatus.PENDING && isPending(written, current)) {
            schedule.add(message.ref(), outcome.nextAttemptAt());
        }
    }

    /**
     * Returns whether the retry may be what the storage contains.
     *
     * @param current whether the message was still registered for this delivery. Otherwise it may
     *     have been recovered, and is scheduled for an earlier time already
     */
    private static boolean isPending(Written written, boolean current) {
        return switch (written) {
            case YES -> true;
            case PROBABLY, UNKNOWN -> current;
            case REJECTED, GIVEN_UP -> false;
        };
    }

    private DeliveryOutcome outcome(
            MessageState state, String attemptId, long startedAt, DeliveryResult result) {
        long finishedAt = clock.millis();
        MessageStatus target =
                switch (result.type()) {
                    case SUCCESS -> MessageStatus.DELIVERED;
                    case RETRYABLE_FAILURE ->
                            state.retryCount() < RetryPolicy.MAX_RETRIES
                                    ? MessageStatus.PENDING
                                    : MessageStatus.FAILED;
                    case PERMANENT_FAILURE -> MessageStatus.FAILED;
                };
        Long nextAttemptAt =
                target == MessageStatus.PENDING
                        ? Long.valueOf(
                                finishedAt + retryPolicy.nextDelay(state.retryCount()).toMillis())
                        : null;
        return new DeliveryOutcome(
                state.ref(),
                attemptId,
                target,
                startedAt,
                finishedAt,
                nextAttemptAt,
                result.errorCode(),
                result.errorSummary());
    }

    private void report(
            MessageState state, DeliveryOutcome outcome, Written written, DeliveryTrace trace) {
        String messageId = state.ref().messageId();
        String result =
                switch (written) {
                    case YES, PROBABLY -> {
                        log(state, outcome, trace);
                        yield resultOf(outcome.target());
                    }
                    case REJECTED -> {
                        LOG.info(
                                "Message {}: the result of attempt {} is ignored, because the"
                                        + " message has been recovered meanwhile",
                                messageId,
                                state.attempt());
                        yield DeliveryTrace.SUPERSEDED;
                    }
                    case UNKNOWN, GIVEN_UP -> {
                        // At DEBUG: the storage has failed, which concerns many messages.
                        LOG.debug(
                                "Message {}: the result of attempt {} could not be recorded, so it"
                                        + " may be delivered again",
                                messageId,
                                state.attempt());
                        yield DeliveryTrace.SUPERSEDED;
                    }
                };
        trace.setResult(result, outcome.errorCode());
        metrics.deliveryFinished(
                state.sinkType(),
                result,
                Duration.ofMillis(outcome.finishedAt() - outcome.startedAt()));
    }

    /** Logs what has become of the message. The error is only named by its code. */
    private static void log(MessageState state, DeliveryOutcome outcome, DeliveryTrace trace) {
        LoggingEventBuilder entry;
        String text;
        switch (outcome.target()) {
            case DELIVERED -> {
                entry = LOG.atInfo().addKeyValue("event", "delivery.succeeded");
                text = "The message has been delivered";
            }
            case PENDING -> {
                entry =
                        LOG.atWarn()
                                .addKeyValue("event", "delivery.retry_scheduled")
                                .addKeyValue("next_attempt_at", outcome.nextAttemptAt());
                text = "The delivery has failed and will be repeated";
            }
            default -> {
                entry = LOG.atWarn().addKeyValue("event", "delivery.failed");
                text = "The message could not be delivered";
            }
        }
        if (outcome.errorCode() != null) {
            entry = entry.addKeyValue("error_code", outcome.errorCode());
        }
        if (trace.originTraceId() != null) {
            entry = entry.addKeyValue("origin_trace_id", trace.originTraceId());
        }
        entry.addKeyValue("message_id", state.ref().messageId())
                .addKeyValue("attempt", state.attempt())
                .addKeyValue("duration_ms", outcome.finishedAt() - outcome.startedAt())
                .log(text);
    }

    private static String resultOf(MessageStatus target) {
        return switch (target) {
            case DELIVERED -> "delivered";
            case PENDING -> "retry";
            default -> "failed";
        };
    }
}
