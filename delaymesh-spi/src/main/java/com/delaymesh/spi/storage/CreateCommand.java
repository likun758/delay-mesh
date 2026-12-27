// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import com.delaymesh.spi.MessageRef;

/**
 * A message to create. None of these values changes afterwards.
 *
 * @param ref the message
 * @param sinkType the type of the sink
 * @param sinkConfig the configuration of the sink: JSON that has been validated
 * @param destination the result of {@code Sink.destination()}
 * @param payload the payload. It is not copied, and must not be modified by anyone
 * @param businessTag a tag chosen by the caller, nullable
 * @param createdAt when the message was submitted, in Unix milliseconds
 * @param deliverAt when the message is due, in Unix milliseconds
 * @param idempotencyHash the SHA-256 of the idempotency key, null if there is no key
 * @param traceParent the trace context of the submission, nullable
 */
public record CreateCommand(
        MessageRef ref,
        String sinkType,
        String sinkConfig,
        String destination,
        byte[] payload,
        String businessTag,
        long createdAt,
        long deliverAt,
        String idempotencyHash,
        String traceParent) {

    /** Leaves out the payload and the sink configuration, so that they cannot get into a log. */
    @Override
    public String toString() {
        return "CreateCommand[" + ref.messageId() + "]";
    }
}
