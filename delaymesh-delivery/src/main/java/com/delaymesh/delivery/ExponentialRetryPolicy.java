// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import java.time.Duration;
import java.util.random.RandomGenerator;

/** See {@link RetryPolicy#standard}. */
final class ExponentialRetryPolicy implements RetryPolicy {
    private static final long FIRST_DELAY_MILLIS = Duration.ofSeconds(30).toMillis();
    private static final double MIN_FACTOR = 0.8;
    private static final double MAX_FACTOR = 1.2;

    private final RandomGenerator random;

    ExponentialRetryPolicy(RandomGenerator random) {
        this.random = random;
    }

    @Override
    public Duration nextDelay(int retryCount) {
        if (retryCount < 0 || retryCount >= MAX_RETRIES) {
            throw new IllegalArgumentException("there is no retry after " + retryCount);
        }
        long delay = FIRST_DELAY_MILLIS << retryCount;
        double factor = MIN_FACTOR + (MAX_FACTOR - MIN_FACTOR) * random.nextDouble();
        return Duration.ofMillis(Math.round(delay * factor));
    }
}
