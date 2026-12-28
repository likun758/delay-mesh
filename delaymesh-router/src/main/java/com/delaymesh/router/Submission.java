// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;

/**
 * A request that has been validated, but does not have a {@code message_id} yet.
 *
 * @param now when the request arrived, in Unix milliseconds. It is the creation time
 * @param deliverAt when the message is due according to this request
 * @param deliverAtIsValid whether a new message may be created for this time. Otherwise the request
 *     can only repeat an earlier one
 * @param sinkConfig the canonical configuration
 * @param keyHash the SHA-256 of the idempotency key, null if there is no key
 * @param fingerprint identifies the content of the request, null if there is no key
 */
record Submission(
        long now,
        long deliverAt,
        boolean deliverAtIsValid,
        String sinkType,
        String sinkConfig,
        String destination,
        byte[] payload,
        String businessTag,
        String keyHash,
        String fingerprint,
        String traceParent) {

    /** Returns the command that creates the message with the given ID and time. */
    CreateCommand toCommand(MessageRef ref, long time) {
        return new CreateCommand(
                ref,
                sinkType,
                sinkConfig,
                destination,
                payload,
                businessTag,
                now,
                time,
                keyHash,
                traceParent);
    }

    /** Leaves out the payload and the sink configuration, so that they cannot get into a log. */
    @Override
    public String toString() {
        return "Submission[sinkType=" + sinkType + "]";
    }
}
