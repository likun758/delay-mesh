// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

/**
 * The result of one delivery.
 *
 * <p>The constructor throws {@link IllegalArgumentException} if a success has an error code or a
 * failure has none, and truncates a summary that is too long.
 *
 * @param type whether the delivery succeeded, and if not, whether to retry it
 * @param errorCode a stable code of uppercase letters, digits and underscores, such as {@code
 *     HTTP_503}; null for a success
 * @param errorSummary a short description without sensitive data, nullable
 */
public record DeliveryResult(Type type, String errorCode, String errorSummary) {
    /** The kinds of results. */
    public enum Type {
        /** The target has accepted the message. */
        SUCCESS,
        /** The delivery failed, but may succeed later. */
        RETRYABLE_FAILURE,
        /** The delivery failed, and would fail again. */
        PERMANENT_FAILURE
    }

    /** The maximum number of characters of a summary. */
    public static final int MAX_SUMMARY_LENGTH = 256;

    public DeliveryResult {
        if ((type == Type.SUCCESS) != (errorCode == null)) {
            throw new IllegalArgumentException("errorCode is required for failures only");
        }
        if (errorSummary != null && errorSummary.length() > MAX_SUMMARY_LENGTH) {
            errorSummary = errorSummary.substring(0, MAX_SUMMARY_LENGTH);
        }
    }

    /** Returns a success. */
    public static DeliveryResult success() {
        return new DeliveryResult(Type.SUCCESS, null, null);
    }

    /** Returns a failure to retry. The summary is nullable. */
    public static DeliveryResult retryable(String code, String summary) {
        return new DeliveryResult(Type.RETRYABLE_FAILURE, code, summary);
    }

    /** Returns a failure that must not be retried. The summary is nullable. */
    public static DeliveryResult permanent(String code, String summary) {
        return new DeliveryResult(Type.PERMANENT_FAILURE, code, summary);
    }
}
