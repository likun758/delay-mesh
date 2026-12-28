// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Changes the state of messages. Each change is one script. */
final class MessageStore {
    private static final Logger log = LoggerFactory.getLogger(MessageStore.class);

    /** How often a script is run for a message that others change at the same time. */
    private static final int MAX_TRIES = 3;

    private final RedisLink link;
    private final TimeWheelDirectory wheels;
    private final Clock clock;
    private final Expiry expiry;

    MessageStore(RedisLink link, TimeWheelDirectory wheels, Clock clock, Expiry expiry) {
        this.link = link;
        this.wheels = wheels;
        this.clock = clock;
        this.expiry = expiry;
    }

    CreateResult create(CreateCommand command, long epoch) {
        MessageRef ref = command.ref();
        String id = ref.messageId();
        RedisKeys.Wheel wheel = wheels.require(ref.twId(), epoch);
        long deliverAt = command.deliverAt();
        String hash = command.idempotencyHash();
        long contentExpiry = expiry.unfinished(deliverAt);
        long stateExpiry =
                hash == null
                        ? contentExpiry
                        : Math.max(contentExpiry, deliverAt + expiry.afterDeliverAt());
        Map<String, String> fields = MessageCodec.newState(command);
        List<String> values =
                values(
                        epoch,
                        id,
                        clock.millis(),
                        MessageCodec.content(command),
                        deliverAt,
                        hash == null ? "" : hash,
                        contentExpiry,
                        stateExpiry,
                        expiry.bucket(deliverAt));
        fields.forEach((name, value) -> {
            values.add(name);
            values.add(value);
        });
        ScriptReply reply =
                link.run(
                                RedisScript.CREATE,
                                List.of(
                                        wheel.epoch(),
                                        wheel.content(id),
                                        wheel.state(id),
                                        wheel.bucket(id, deliverAt),
                                        wheel.stat()),
                                values)
                        .requireCurrentEpoch(ref.twId(), epoch);
        return switch (reply.outcome()) {
            case "CREATED" ->
                    new CreateResult(CreateResult.Type.CREATED, MessageCodec.state(ref, fields));
            case "DUPLICATE" -> new CreateResult(CreateResult.Type.DUPLICATE, state(ref, reply));
            case "ID_CONFLICT" -> new CreateResult(CreateResult.Type.ID_CONFLICT, null);
            case "TOO_OLD" ->
                    throw new IllegalArgumentException(
                            "message " + id + " would have expired already");
            default -> throw unexpected(reply);
        };
    }

    Optional<MessageState> findState(MessageRef ref) {
        return wheels.find(ref.twId())
                .map(wheel -> link.read(RedisRequest.hgetall(wheel.state(ref.messageId()))))
                .filter(fields -> !fields.isEmpty())
                .map(fields -> MessageCodec.state(ref, fields));
    }

    CancelResult cancel(MessageRef ref, long epoch) {
        String id = ref.messageId();
        RedisKeys.Wheel wheel = wheels.require(ref.twId(), epoch);
        ScriptReply reply =
                runWithTimeOf(
                        ref,
                        epoch,
                        wheel,
                        "next_attempt_at",
                        (time, expected) ->
                                link.run(
                                        RedisScript.CANCEL,
                                        List.of(
                                                wheel.epoch(),
                                                wheel.content(id),
                                                wheel.state(id),
                                                wheel.attempts(id),
                                                wheel.bucket(id, time),
                                                wheel.stat()),
                                        values(
                                                epoch,
                                                id,
                                                expected,
                                                expiry.finished(),
                                                expiry.afterDeliverAt())));
        return switch (reply.outcome()) {
            case "CANCELLED" -> new CancelResult(CancelResult.Type.CANCELLED, state(ref, reply));
            case "STATE_CONFLICT" ->
                    new CancelResult(CancelResult.Type.STATE_CONFLICT, state(ref, reply));
            case "NOT_FOUND" -> new CancelResult(CancelResult.Type.NOT_FOUND, null);
            default -> throw unexpected(reply);
        };
    }

    Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch) {
        String id = ref.messageId();
        RedisKeys.Wheel wheel = wheels.require(ref.twId(), epoch);
        ScriptReply reply =
                runWithTimeOf(
                        ref,
                        epoch,
                        wheel,
                        "next_attempt_at",
                        (time, expected) ->
                                link.run(
                                        RedisScript.CLAIM,
                                        List.of(
                                                wheel.epoch(),
                                                wheel.content(id),
                                                wheel.state(id),
                                                wheel.bucket(id, time),
                                                wheel.inflight(),
                                                wheel.stat()),
                                        values(
                                                epoch,
                                                id,
                                                expected,
                                                lease.attemptId(),
                                                lease.leaseUntil())));
        return switch (reply.outcome()) {
            case "CLAIMED" -> Optional.of(MessageCodec.claimed(state(ref, reply), reply.text(2)));
            case "NOT_PENDING" -> Optional.empty();
            case "EXPIRED" -> {
                log.warn("Message {} has expired before it was delivered", id);
                yield Optional.empty();
            }
            default -> throw unexpected(reply);
        };
    }

    boolean complete(DeliveryOutcome outcome) {
        Optional<RedisKeys.Wheel> found = wheels.find(outcome.ref().twId());
        if (found.isEmpty()) {
            return false;
        }
        RedisKeys.Wheel wheel = found.get();
        String id = outcome.ref().messageId();
        String error = MessageCodec.lastError(outcome);
        List<String> keys =
                new ArrayList<>(
                        List.of(
                                wheel.content(id),
                                wheel.state(id),
                                wheel.attempts(id),
                                wheel.inflight(),
                                wheel.stat()));
        List<String> values =
                values(
                        id,
                        outcome.attemptId(),
                        outcome.target().value(),
                        MessageCodec.attempt(outcome),
                        error == null ? "" : error,
                        outcome.target() == MessageStatus.PENDING
                                ? expiry.unfinished(outcome.nextAttemptAt())
                                : expiry.finished(),
                        expiry.afterDeliverAt());
        switch (outcome.target()) {
            case PENDING -> {
                long next = outcome.nextAttemptAt();
                keys.add(wheel.bucket(id, next));
                values.addAll(values(next, expiry.bucket(next)));
            }
            case FAILED -> {
                // This cannot change, so the script does not have to compare it.
                String deliverAt = link.read(RedisRequest.hget(wheel.state(id), "deliver_at"));
                if (deliverAt == null) {
                    return false;
                }
                keys.add(wheel.failed(Long.parseLong(deliverAt)));
            }
            default -> values.add(Long.toString(outcome.finishedAt()));
        }
        return link.run(RedisScript.COMPLETE, keys, values).is("RECORDED");
    }

    boolean recover(MessageRef ref, String attemptId, long epoch) {
        String id = ref.messageId();
        RedisKeys.Wheel wheel = wheels.require(ref.twId(), epoch);
        long now = clock.millis();
        return link.run(
                        RedisScript.RECOVER,
                        List.of(
                                wheel.epoch(),
                                wheel.content(id),
                                wheel.state(id),
                                wheel.attempts(id),
                                wheel.inflight(),
                                wheel.bucket(id, now),
                                wheel.stat()),
                        values(
                                epoch,
                                id,
                                attemptId,
                                now,
                                MessageCodec.interruptedAttempt(now),
                                expiry.unfinished(now),
                                expiry.afterDeliverAt(),
                                expiry.bucket(now)))
                .requireCurrentEpoch(ref.twId(), epoch)
                .is("RECOVERED");
    }

    RedeliverResult redeliver(MessageRef ref, long epoch) {
        String id = ref.messageId();
        RedisKeys.Wheel wheel = wheels.require(ref.twId(), epoch);
        long now = clock.millis();
        ScriptReply reply =
                runWithTimeOf(
                        ref,
                        epoch,
                        wheel,
                        "deliver_at",
                        (time, expected) ->
                                link.run(
                                        RedisScript.REDELIVER,
                                        List.of(
                                                wheel.epoch(),
                                                wheel.content(id),
                                                wheel.state(id),
                                                wheel.attempts(id),
                                                wheel.failed(time),
                                                wheel.bucket(id, now),
                                                wheel.stat()),
                                        values(
                                                epoch,
                                                id,
                                                expected,
                                                now,
                                                expiry.unfinished(now),
                                                expiry.afterDeliverAt(),
                                                expiry.bucket(now))));
        return switch (reply.outcome()) {
            case "REDELIVERED" ->
                    new RedeliverResult(RedeliverResult.Type.REDELIVERED, state(ref, reply));
            case "STATE_CONFLICT" ->
                    new RedeliverResult(RedeliverResult.Type.STATE_CONFLICT, state(ref, reply));
            case "NOT_FOUND" -> new RedeliverResult(RedeliverResult.Type.NOT_FOUND, null);
            default -> throw unexpected(reply);
        };
    }

    /** Runs a script one of whose keys depends on a time in the state. */
    private interface TimedScript {
        /**
         * @param time decides which index the script gets
         * @param expected the value that the script has to find, empty if there is no state
         */
        ScriptReply run(long time, String expected);
    }

    /**
     * Reads the time that a script needs to know its keys, and repeats this if it has changed until
     * the script runs.
     */
    private ScriptReply runWithTimeOf(
            MessageRef ref, long epoch, RedisKeys.Wheel wheel, String field, TimedScript script) {
        for (int i = 0; i < MAX_TRIES; i++) {
            String value = link.read(RedisRequest.hget(wheel.state(ref.messageId()), field));
            ScriptReply reply =
                    value == null
                            ? script.run(expiry.dueTimeOfExpired(), "")
                            : script.run(Long.parseLong(value), value);
            reply.requireCurrentEpoch(ref.twId(), epoch);
            if (!reply.is("CHANGED")) {
                return reply;
            }
        }
        throw new StorageUnavailableException(
                "message " + ref.messageId() + " is being changed by others", null);
    }

    private static MessageState state(MessageRef ref, ScriptReply reply) {
        return MessageCodec.state(ref, reply.hash(1));
    }

    private static IllegalStateException unexpected(ScriptReply reply) {
        return new IllegalStateException("unexpected outcome: " + reply.outcome());
    }

    private static List<String> values(Object... values) {
        List<String> texts = new ArrayList<>();
        for (Object value : values) {
            texts.add(value.toString());
        }
        return texts;
    }
}
