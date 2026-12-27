// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;

/**
 * The state of a message, without its payload and sink configuration. All times are Unix
 * milliseconds.
 *
 * @param ref the message
 * @param status the current status
 * @param sinkType the type of the sink
 * @param destination the downstream, see {@code Sink.destination()}
 * @param businessTag a tag chosen by the caller, nullable
 * @param createdAt when the message was submitted
 * @param deliverAt when the message was due originally
 * @param nextAttemptAt when the message is due now; differs from {@code deliverAt} after a retry
 * @param deliveredAt when the message was delivered, null before
 * @param retryCount the number of retries because the downstream failed
 * @param lastError the most recent error as {@code <code>: <summary>}, nullable
 * @param attempt the number of all deliveries, including those that were interrupted
 * @param attemptId the current delivery, null unless the message is being delivered
 * @param attemptEpoch the epoch of the current delivery, null unless the message is being delivered
 * @param leaseUntil when the lease of the current delivery expires, null unless the message is
 *     being delivered
 * @param idempotencyHash the SHA-256 of the idempotency key, null if there is no key
 * @param traceParent the trace context of the submission, nullable
 */
public record MessageState(
        MessageRef ref,
        MessageStatus status,
        String sinkType,
        String destination,
        String businessTag,
        long createdAt,
        long deliverAt,
        long nextAttemptAt,
        Long deliveredAt,
        int retryCount,
        String lastError,
        int attempt,
        String attemptId,
        Long attemptEpoch,
        Long leaseUntil,
        String idempotencyHash,
        String traceParent) {}
