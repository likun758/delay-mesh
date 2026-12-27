// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;

/**
 * What to record after a delivery. All times are Unix milliseconds.
 *
 * <p>The constructor throws {@link IllegalArgumentException} if the values contradict each other.
 *
 * @param ref the message
 * @param attemptId the delivery that has ended
 * @param target the new status: {@code DELIVERED}, {@code PENDING} for a retry, or {@code FAILED}
 * @param startedAt when the delivery started
 * @param finishedAt when the delivery ended
 * @param nextAttemptAt when to retry, null unless this is a retry
 * @param errorCode the error code, null for a success
 * @param errorSummary a short description without sensitive data, nullable
 */
public record DeliveryOutcome(
        MessageRef ref,
        String attemptId,
        MessageStatus target,
        long startedAt,
        long finishedAt,
        Long nextAttemptAt,
        String errorCode,
        String errorSummary) {

    public DeliveryOutcome {
        if (!MessageStatus.DELIVERING.canTransitionTo(target)) {
            throw new IllegalArgumentException("invalid target: " + target);
        }
        if ((target == MessageStatus.PENDING) != (nextAttemptAt != null)) {
            throw new IllegalArgumentException("nextAttemptAt is required for retries only");
        }
        if ((target == MessageStatus.DELIVERED) != (errorCode == null)) {
            throw new IllegalArgumentException("errorCode is required for failures only");
        }
    }
}
