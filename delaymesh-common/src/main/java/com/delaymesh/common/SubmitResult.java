// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import com.delaymesh.spi.MessageStatus;

/**
 * The message that belongs to a request.
 *
 * @param created {@code false} if the request repeats an earlier one with the same idempotency key
 * @param messageId the ID of the message
 * @param status the current status
 * @param deliverAt when the message is due, in Unix milliseconds
 */
public record SubmitResult(
        boolean created, String messageId, MessageStatus status, long deliverAt) {}
