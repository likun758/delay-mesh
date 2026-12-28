// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.SubmitResult;
import com.delaymesh.router.CandidateSelector.Candidates;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CreateResult;
import java.util.Optional;

/**
 * Submits a message without an idempotency key. Another time wheel is only used if the message has
 * certainly not been created.
 */
final class PlainSubmission {
    private static final int MAX_ATTEMPTS = 3;

    private final CandidateSelector selector;
    private final LeaderGateway leaders;
    private final BackgroundCancellation cancellation;

    PlainSubmission(
            CandidateSelector selector,
            LeaderGateway leaders,
            BackgroundCancellation cancellation) {
        this.selector = selector;
        this.leaders = leaders;
        this.cancellation = cancellation;
    }

    SubmitResult submit(Submission submission, Deadline deadline) {
        Candidates candidates = selector.forRequest(deadline);
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            if (deadline.hasPassed()) {
                throw Errors.leaderUnavailable();
            }
            Optional<MessageRef> ref = candidates.next();
            if (ref.isEmpty()) {
                break;
            }
            if (isCreated(submission, ref.get(), candidates, deadline)) {
                return new SubmitResult(
                        true, ref.get().messageId(), MessageStatus.PENDING, submission.deliverAt());
            }
        }
        throw candidates.exhausted();
    }

    /** Returns false if the message has certainly not been created and may get another ID. */
    private boolean isCreated(
            Submission submission, MessageRef ref, Candidates candidates, Deadline deadline) {
        try {
            CreateResult result =
                    leaders.create(submission.toCommand(ref, submission.deliverAt()), deadline);
            if (result.type() == CreateResult.Type.CREATED) {
                return true;
            }
            candidates.idIsTaken();
        } catch (HandoverException e) {
            switch (e.failure()) {
                case NO_LEADER, RETIRING, DELETING, CLOSED -> candidates.unavailable(ref);
                case CAPACITY_EXCEEDED -> candidates.full(ref);
                case STORAGE_UNAVAILABLE -> throw Errors.of(e);
                case UNKNOWN -> {
                    // The caller is told that the request has failed.
                    cancellation.add(ref);
                    throw Errors.of(e);
                }
            }
        }
        return false;
    }
}
