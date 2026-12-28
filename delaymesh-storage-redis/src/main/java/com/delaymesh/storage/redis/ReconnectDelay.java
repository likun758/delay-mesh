// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import io.lettuce.core.resource.Delay;
import java.time.Duration;

/**
 * The time before an attempt to connect: 100 ms, doubled each time, up to 1 second. The one of
 * Lettuce starts at 1 ms, so that a longer minimum would stay the same for several attempts.
 */
final class ReconnectDelay extends Delay {
    private static final long FIRST_MILLIS = 100;
    private static final long MAX_MILLIS = 1_000;

    /** After so many attempts, the maximum has been reached. */
    private static final int MAX_DOUBLINGS = 4;

    /**
     * @param attempt the number of the attempt, from 1
     */
    @Override
    public Duration createDelay(long attempt) {
        long doublings = Math.clamp(attempt - 1, 0, MAX_DOUBLINGS);
        return Duration.ofMillis(Math.min(FIRST_MILLIS << doublings, MAX_MILLIS));
    }
}
