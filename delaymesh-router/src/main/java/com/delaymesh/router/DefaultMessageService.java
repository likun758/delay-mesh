// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.router.HandoverException.Failure;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StoragePlugin;
import java.util.Locale;
import java.util.Optional;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The entry of all requests. Converts what is unexpected, and counts the submissions. */
final class DefaultMessageService implements MessageService {
    private static final Logger LOG = LoggerFactory.getLogger(DefaultMessageService.class);

    /** Instead of a type that was made up by the caller: labels have a limited number of values. */
    private static final String UNKNOWN_SINK = "unknown";

    private static final CancelResult NOT_FOUND =
            new CancelResult(CancelResult.Type.NOT_FOUND, null);

    private final SubmissionReader reader;
    private final PlainSubmission plain;
    private final IdempotentSubmission idempotent;
    private final StoragePlugin storage;
    private final LeaderGateway leaders;
    private final DelayMeshMetrics metrics;
    private final LongSupplier nanoTime;

    DefaultMessageService(
            SubmissionReader reader,
            PlainSubmission plain,
            IdempotentSubmission idempotent,
            StoragePlugin storage,
            LeaderGateway leaders,
            DelayMeshMetrics metrics,
            LongSupplier nanoTime) {
        this.reader = reader;
        this.plain = plain;
        this.idempotent = idempotent;
        this.storage = storage;
        this.leaders = leaders;
        this.metrics = metrics;
        this.nanoTime = nanoTime;
    }

    @Override
    public SubmitResult submit(SubmitRequest request) {
        String sinkType = request.sinkType();
        try {
            SubmitResult result = guarded(() -> process(request));
            String label = result.created() ? "created" : "duplicate";
            metrics.submitted(sinkType, label);
            LOG.atInfo()
                    .addKeyValue("event", "message.submitted")
                    .addKeyValue("message_id", result.messageId())
                    .addKeyValue("sink_type", sinkType)
                    .addKeyValue("result", label)
                    .log("A message has been submitted");
            return result;
        } catch (UnsupportedSinkException e) {
            metrics.submitted(UNKNOWN_SINK, label(ErrorCode.INVALID_ARGUMENT));
            throw new DelayMeshException(ErrorCode.INVALID_ARGUMENT, e.getMessage());
        } catch (DelayMeshException e) {
            metrics.submitted(sinkType, label(e.code()));
            throw e;
        }
    }

    private static String label(ErrorCode code) {
        return code.name().toLowerCase(Locale.ROOT);
    }

    private SubmitResult process(SubmitRequest request) {
        Deadline deadline = new Deadline(nanoTime);
        Submission submission = reader.read(request);
        return submission.keyHash() == null
                ? plain.submit(submission, deadline)
                : idempotent.submit(submission, deadline);
    }

    @Override
    public Optional<MessageState> find(String messageId) {
        return parse(messageId)
                .flatMap(ref -> guarded(() -> findState(ref, new Deadline(nanoTime))));
    }

    @Override
    public CancelResult cancel(String messageId) {
        return parse(messageId).map(ref -> guarded(() -> cancel(ref))).orElse(NOT_FOUND);
    }

    private CancelResult cancel(MessageRef ref) {
        Deadline deadline = new Deadline(nanoTime);
        // The Leader may be unavailable, and is not needed to find out that nothing is there.
        if (findState(ref, deadline).isEmpty()) {
            return NOT_FOUND;
        }
        try {
            return leaders.cancel(ref, deadline);
        } catch (HandoverException e) {
            if (e.failure() == Failure.CLOSED) {
                return NOT_FOUND;
            }
            throw Errors.of(e);
        }
    }

    private Optional<MessageState> findState(MessageRef ref, Deadline deadline) {
        return StorageSteps.run(deadline, () -> storage.findState(ref));
    }

    /** A malformed ID does not belong to any message. */
    static Optional<MessageRef> parse(String messageId) {
        try {
            return Optional.of(MessageRef.parse(messageId));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    /** Converts exceptions that nobody expects, and logs them without their message. */
    static <T> T guarded(Supplier<T> request) {
        try {
            return request.get();
        } catch (DelayMeshException | UnsupportedSinkException e) {
            throw e;
        } catch (RuntimeException e) {
            LOG.error("A request has failed unexpectedly", Errors.withoutMessage(e));
            throw new DelayMeshException(ErrorCode.INTERNAL_ERROR, "an unexpected error");
        }
    }
}
