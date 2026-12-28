// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.delivery.DeliveryConfig;
import com.delaymesh.delivery.DeliveryEngine;
import com.delaymesh.delivery.RetryPolicy;
import java.time.Clock;
import java.util.Random;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 5, and what the module does not accept. */
class RetryPolicyTest {
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void coversTheWholeRange(int retryCount) {
        RetryPolicy policy = RetryPolicy.standard(new Random(42));
        double base = 30_000L << retryCount;
        double[] factors =
                LongStream.generate(() -> policy.nextDelay(retryCount).toMillis())
                        .limit(1_000)
                        .mapToDouble(millis -> millis / base)
                        .sorted()
                        .toArray();
        assertTrue(factors[0] >= 0.7999 && factors[0] < 0.81, "shortest: " + factors[0]);
        assertTrue(factors[999] <= 1.2001 && factors[999] > 1.19, "longest: " + factors[999]);
        for (int tenth = 0; tenth < 10; tenth++) {
            double from = 0.8 + tenth * 0.04;
            long count =
                    java.util.Arrays.stream(factors)
                            .filter(factor -> factor >= from && factor < from + 0.04)
                            .count();
            assertTrue(count > 50 && count < 160, count + " of 1000 are close to " + from);
        }
    }

    @Test
    void theSameRandomNumbersGiveTheSameDelays() {
        RetryPolicy one = RetryPolicy.standard(new Random(7));
        RetryPolicy other = RetryPolicy.standard(new Random(7));
        for (int retryCount = 0; retryCount < RetryPolicy.MAX_RETRIES; retryCount++) {
            assertEquals(one.nextDelay(retryCount), other.nextDelay(retryCount));
        }
        assertEquals(5, RetryPolicy.MAX_RETRIES);
    }

    @ParameterizedTest
    @CsvSource({"0, 200", "-1, 200", "100001, 200", "1000, 0", "1000, 100001"})
    void rejectsInvalidLimits(int maxInflight, int maxPerDestination) {
        try (Fixture f = new Fixture()) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            DeliveryEngine.create(
                                    f.storage,
                                    f.sinks,
                                    f.wheels,
                                    Fixture.policy(),
                                    f.metrics,
                                    Clock.systemUTC(),
                                    new DeliveryConfig(maxInflight, maxPerDestination)));
        }
    }
}
