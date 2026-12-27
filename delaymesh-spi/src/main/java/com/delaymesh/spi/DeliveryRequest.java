// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

/**
 * One delivery of a message.
 *
 * @param messageId the ID of the message, the same for each of its deliveries
 * @param attempt the number of this delivery, from 1
 * @param deliverAt when the message was due, in Unix milliseconds
 * @param payload the payload. It is not copied, and must not be modified by anyone
 * @param traceParent the trace context of this delivery, nullable
 */
public record DeliveryRequest(
        String messageId, int attempt, long deliverAt, byte[] payload, String traceParent) {

    /** Leaves out the payload, so that it cannot get into a log. */
    @Override
    public String toString() {
        return "DeliveryRequest[messageId=" + messageId + ", attempt=" + attempt + "]";
    }
}
