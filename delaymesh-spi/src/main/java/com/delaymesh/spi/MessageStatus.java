// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

import java.util.Locale;

/**
 * The status of a message.
 *
 * <p>A message starts as {@link #PENDING}. Only the storage changes the status, and only as {@link
 * #canTransitionTo} allows.
 */
public enum MessageStatus {
    /** Waits until it is due, for the first time or for a retry. */
    PENDING,
    /** One caller has claimed the message and delivers it. */
    DELIVERING,
    /** The target has accepted the message. */
    DELIVERED,
    /** Not delivered, and not retried automatically. An administrator can redeliver it. */
    FAILED,
    /** Cancelled before it was delivered. */
    CANCELLED;

    /** Returns the name used in the API, the storage and the logs, such as {@code pending}. */
    public String value() {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * Returns whether the message is finished.
     *
     * <p>This does not mean that the status never changes again: a failed message can be
     * redelivered.
     */
    public boolean isTerminal() {
        return this == DELIVERED || this == FAILED || this == CANCELLED;
    }

    /** Returns whether a message may change from this status to {@code target}. */
    public boolean canTransitionTo(MessageStatus target) {
        return switch (this) {
            case PENDING -> target == DELIVERING || target == CANCELLED;
            case DELIVERING -> target == DELIVERED || target == PENDING || target == FAILED;
            case FAILED -> target == PENDING;
            case DELIVERED, CANCELLED -> false;
        };
    }
}
