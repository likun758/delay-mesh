// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.time.Clock;
import java.time.Duration;

/**
 * When data expires. The scripts apply {@link #afterDeliverAt} themselves, because only they know
 * whether a message has an idempotency key.
 */
final class Expiry {
    static final long UNFINISHED = Duration.ofDays(7).toMillis();

    private static final long LIST_INDEX_MARGIN = Duration.ofDays(1).toMillis();

    private final Clock clock;
    private final long retention;

    Expiry(Clock clock, long retention) {
        this.clock = clock;
        this.retention = retention;
    }

    /** The content and the state of an unfinished message. */
    long unfinished(long nextAttemptAt) {
        return nextAttemptAt + UNFINISHED;
    }

    /** The state of a message that finishes now. */
    long finished() {
        return clock.millis() + retention;
    }

    long idempotencyRecord(long deliverAt) {
        return deliverAt + retention;
    }

    /**
     * How long after {@code deliver_at} the state of a message with an idempotency key has to
     * exist. It outlives the record of the key, because otherwise a repeated request could create
     * the message again.
     */
    long afterDeliverAt() {
        return retention + RedisKeys.HOUR;
    }

    /** The time bucket that contains the given time. */
    long bucket(long time) {
        return RedisKeys.startOfHour(time) + RedisKeys.HOUR + UNFINISHED;
    }

    /** The list index of the hour that contains the given time. */
    long listIndex(long deliverAt) {
        return RedisKeys.startOfHour(deliverAt)
                + RedisKeys.HOUR
                + Math.max(UNFINISHED, retention)
                + LIST_INDEX_MARGIN;
    }

    /**
     * The bucket of a pending message whose state has just expired must be the one of this time:
     * every other one has expired as well, or is not due to expire yet.
     */
    long dueTimeOfExpired() {
        return clock.millis() - UNFINISHED;
    }
}
