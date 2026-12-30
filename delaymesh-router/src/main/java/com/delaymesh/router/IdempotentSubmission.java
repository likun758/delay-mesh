// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.router.CandidateSelector.Candidates;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Duration;
import java.util.Optional;

/**
 * Submits a message with an idempotency key: first the key is registered together with the ID and
 * the time of the message, then exactly this message is created. A request that repeats another one
 * continues with what the first one has registered.
 *
 * <p>When the result is not known, nothing is cancelled: the caller repeats the request, and a
 * cancellation could hit the message after that.
 */
final class IdempotentSubmission {
    private static final int MAX_CREATIONS = 3;

    /**
     * The storage rejects messages that were due 7 days ago. One day less, so that a request that
     * is still running cannot create the message with its former ID.
     */
    private static final long MAX_AGE_MILLIS = Duration.ofDays(6).toMillis();

    private final StoragePlugin storage;
    private final CandidateSelector selector;
    private final LeaderGateway leaders;

    IdempotentSubmission(StoragePlugin storage, CandidateSelector selector, LeaderGateway leaders) {
        this.storage = storage;
        this.selector = selector;
        this.leaders = leaders;
    }

    SubmitResult submit(Submission submission, Deadline deadline) {
        return new Run(submission, deadline).submit();
    }

    /** The progress of one request. Used by one thread. */
    private final class Run {
        private final Submission submission;
        private final Deadline deadline;
        private final Candidates candidates;

        /** What is registered for the key. */
        private IdempotencyRecord record;

        Run(Submission submission, Deadline deadline) {
            this.submission = submission;
            this.deadline = deadline;
            this.candidates = selector.forRequest(deadline);
        }

        SubmitResult submit() {
            use(submission.deliverAtIsValid() ? register() : findRegistered());
            for (int creation = 1; ; creation++) {
                if (record.deliverAt() < submission.now() - MAX_AGE_MILLIS) {
                    Optional<MessageState> existing = findMessage();
                    if (existing.isPresent()) {
                        return duplicate(existing.get());
                    }
                    replace(submission.now());
                }
                Optional<SubmitResult> result = create();
                if (result.isPresent()) {
                    return result.get();
                }
                if (creation == MAX_CREATIONS) {
                    throw candidates.exhausted();
                }
                replace(record.deliverAt());
            }
        }

        private void use(IdempotencyRecord registered) {
            if (!registered.fingerprint().equals(submission.fingerprint())) {
                throw new DelayMeshException(
                        ErrorCode.IDEMPOTENCY_KEY_REUSED,
                        "the Idempotency-Key has been used for a different request");
            }
            record = registered;
        }

        private IdempotencyRecord register() {
            Optional<MessageRef> ref = candidates.next();
            if (ref.isEmpty()) {
                // A message that is registered already does not need another time wheel.
                return find().orElseThrow(candidates::exhausted);
            }
            IdempotencyRecord created = newRecord(ref.get(), submission.deliverAt());
            return StorageSteps.run(deadline, () -> storage.reserve(created));
        }

        /** The time of the request may have passed since its first attempt. */
        private IdempotencyRecord findRegistered() {
            return find().orElseThrow(SubmissionReader::deliverAtOutOfRange);
        }

        private Optional<IdempotencyRecord> find() {
            return StorageSteps.run(deadline, () -> storage.findIdempotency(submission.keyHash()));
        }

        private IdempotencyRecord newRecord(MessageRef ref, long deliverAt) {
            return new IdempotencyRecord(
                    submission.keyHash(), ref.messageId(), deliverAt, submission.fingerprint());
        }

        private Optional<MessageState> findMessage() {
            MessageRef ref = MessageRef.parse(record.messageId());
            return StorageSteps.run(deadline, () -> storage.findState(ref))
                    .filter(state -> submission.keyHash().equals(state.idempotencyHash()));
        }

        /** Registers another ID, or uses what another request has registered in the meantime. */
        private void replace(long deliverAt) {
            MessageRef ref = candidates.next().orElseThrow(candidates::exhausted);
            IdempotencyRecord expected = record;
            IdempotencyRecord updated = newRecord(ref, deliverAt);
            if (StorageSteps.run(deadline, () -> storage.replace(expected, updated))) {
                use(updated);
            } else {
                // Reads the record. Only if it has just expired, this registers the new one.
                use(StorageSteps.run(deadline, () -> storage.reserve(updated)));
            }
        }

        /** Creates the message as it is registered. Empty if this needs another ID. */
        private Optional<SubmitResult> create() {
            MessageRef ref = MessageRef.parse(record.messageId());
            try {
                CreateResult result =
                        leaders.create(submission.toCommand(ref, record.deliverAt()), deadline);
                return switch (result.type()) {
                    case CREATED ->
                            Optional.of(
                                    new SubmitResult(
                                            true,
                                            ref.messageId(),
                                            MessageStatus.PENDING,
                                            record.deliverAt()));
                    case DUPLICATE -> Optional.of(duplicate(result.state()));
                    case ID_CONFLICT -> {
                        candidates.idIsTaken();
                        yield Optional.empty();
                    }
                };
            } catch (HandoverException e) {
                switch (e.failure()) {
                    case CLOSED -> candidates.unavailable(ref);
                    case CAPACITY_EXCEEDED -> {
                        candidates.full(ref);
                        throw Errors.of(e);
                    }
                    case NO_LEADER -> {
                        if (!isDeleted(ref.twId())) {
                            throw Errors.of(e);
                        }
                        candidates.unavailable(ref);
                    }
                    case RETIRING, DELETING, STORAGE_UNAVAILABLE, UNKNOWN -> throw Errors.of(e);
                }
                return Optional.empty();
            }
        }

        /**
         * Returns whether a time wheel will never have a Leader again. This is possible although
         * the key refers to it: only the key was registered, and no message was created. No second
         * one is created then, because a time wheel is only deleted when nobody can ask for any of
         * its messages.
         */
        private boolean isDeleted(String twId) {
            ClusterMeta meta = StorageSteps.run(deadline, storage::loadMeta);
            return Long.parseLong(twId) < meta.nextTwId()
                    && meta.timeWheels().stream()
                            .noneMatch(timeWheel -> timeWheel.twId().equals(twId));
        }

        private static SubmitResult duplicate(MessageState state) {
            return new SubmitResult(
                    false, state.ref().messageId(), state.status(), state.deliverAt());
        }
    }
}
