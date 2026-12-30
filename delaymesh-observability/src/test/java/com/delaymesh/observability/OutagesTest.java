// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class OutagesTest {

    /** The clock of the JVM can be negative, and overflow. */
    private static final long START = Long.MAX_VALUE - 5;

    private final Outages outages = new Outages();

    private static long at(long seconds) {
        return START + Duration.ofSeconds(seconds).toNanos();
    }

    @Test
    void reportsOneFailureInTenSecondsAndHowManyWereLeftOut() {
        assertEquals(OptionalLong.of(0), outages.failed(at(0)));
        assertEquals(OptionalLong.empty(), outages.failed(at(1)));
        assertEquals(OptionalLong.empty(), outages.failed(at(9)));
        assertEquals(OptionalLong.of(2), outages.failed(at(10)));
        assertEquals(OptionalLong.empty(), outages.failed(at(11)));
        assertEquals(OptionalLong.of(1), outages.failed(at(20)));
    }

    @Test
    void reportsTheRecoveryOnce() {
        assertFalse(outages.succeeded(at(0)));
        outages.failed(at(1));

        assertTrue(outages.succeeded(at(2)));
        assertFalse(outages.succeeded(at(3)));
    }

    /** Requests that were on their way when the dependency failed can still succeed. */
    @Test
    void aRequestFromBeforeTheLastFailureIsNoRecovery() {
        outages.failed(at(1));
        outages.failed(at(3));

        assertFalse(outages.succeeded(at(2)));
        assertTrue(outages.succeeded(at(3)));
    }

    /** Nobody has read about the failure, so nobody needs to know that it is over. */
    @Test
    void failuresThatComeAndGoAreNotReportedEachTime() {
        outages.failed(at(0));
        outages.succeeded(at(1));

        for (int i = 2; i < 10; i++) {
            assertEquals(OptionalLong.empty(), outages.failed(at(i)));
            assertFalse(outages.succeeded(at(i)));
        }
        assertEquals(OptionalLong.of(8), outages.failed(at(10)));
    }
}
