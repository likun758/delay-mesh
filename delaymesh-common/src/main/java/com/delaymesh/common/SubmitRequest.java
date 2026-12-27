// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

/**
 * A request to deliver a message later. Exactly one of {@code deliverAt} and {@code delaySeconds}
 * is set.
 *
 * @param deliverAt when to deliver the message, in Unix milliseconds
 * @param delaySeconds how long to wait before the delivery
 * @param sinkType the type of the sink
 * @param sinkConfig the configuration of the sink: the JSON of the request, not validated yet
 * @param payload the payload, an empty array if there is none. It is not copied, and must not be
 *     modified by anyone
 * @param businessTag a tag chosen by the caller, nullable
 * @param idempotencyKey identifies repeated requests, nullable
 * @param traceParent the trace context of the request, nullable
 */
public record SubmitRequest(
        Long deliverAt,
        Long delaySeconds,
        String sinkType,
        String sinkConfig,
        byte[] payload,
        String businessTag,
        String idempotencyKey,
        String traceParent) {

    /** Leaves out the payload and the sink configuration, so that they cannot get into a log. */
    @Override
    public String toString() {
        return "SubmitRequest[sinkType=" + sinkType + "]";
    }
}
