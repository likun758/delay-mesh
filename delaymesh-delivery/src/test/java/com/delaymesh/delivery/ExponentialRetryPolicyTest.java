// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Random;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ExponentialRetryPolicyTest {
    /** Returns the same number each time. */
    private record Constant(double value) implements RandomGenerator {
        @Override
        public long nextLong() {
            throw new UnsupportedOperationException();
        }

        @Override
        public double nextDouble() {
            return value;
        }
    }

    @ParameterizedTest
    @CsvSource({"0, 30", "1, 60", "2, 120", "3, 240", "4, 480"})
    void doublesTheDelay(int retryCount, long seconds) {
        long millis = seconds * 1_000;
        assertEquals(millis, delay(0.5, retryCount));
        assertEquals(millis * 8 / 10, delay(0, retryCount));
        assertEquals(millis * 12 / 10, delay(Math.nextDown(1.0), retryCount));
    }

    private static long delay(double random, int retryCount) {
        return RetryPolicy.standard(new Constant(random)).nextDelay(retryCount).toMillis();
    }

    @Test
    void coversTheWholeRange() {
        RetryPolicy policy = RetryPolicy.standard(new Random(1));
        Duration shortest = Duration.ofDays(1);
        Duration longest = Duration.ZERO;
        for (int i = 0; i < 1_000; i++) {
            Duration delay = policy.nextDelay(0);
            shortest = delay.compareTo(shortest) < 0 ? delay : shortest;
            longest = delay.compareTo(longest) > 0 ? delay : longest;
        }
        assertTrue(shortest.toMillis() >= 24_000 && shortest.toMillis() < 24_300);
        assertTrue(longest.toMillis() <= 36_000 && longest.toMillis() > 35_700);
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, RetryPolicy.MAX_RETRIES})
    void thereAreOnlyFiveRetries(int retryCount) {
        RetryPolicy policy = RetryPolicy.standard(new Random(1));
        assertThrows(IllegalArgumentException.class, () -> policy.nextDelay(retryCount));
    }
}
