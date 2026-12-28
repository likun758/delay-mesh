// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import java.time.Duration;
import java.util.random.RandomGenerator;

/** Decides how long to wait before a retry. Has no state of its own. */
public interface RetryPolicy {
    /** How often a message is retried after its first delivery. */
    int MAX_RETRIES = 5;

    /**
     * Returns the policy of DelayMesh: 30 seconds, doubled with each retry, and changed at random
     * by up to 20 %.
     *
     * @param random must be thread-safe if several threads use the policy
     */
    static RetryPolicy standard(RandomGenerator random) {
        return new ExponentialRetryPolicy(random);
    }

    /**
     * Returns the time from the end of a delivery to the next one.
     *
     * @param retryCount the number of earlier retries, from 0 to 4
     */
    Duration nextDelay(int retryCount);
}
