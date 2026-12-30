// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class FailureLimitTest {

    private final FailureLimit limit = new FailureLimit();

    @Test
    void allowsOneFailureInTenSeconds() {
        assertTrue(limit.mayLog(1_000));
        assertFalse(limit.mayLog(6_000));
        assertFalse(limit.mayLog(10_999));
        assertTrue(limit.mayLog(11_000));
        assertFalse(limit.mayLog(16_000));
    }

    @Test
    void doesNotWaitForAClockThatWasSetBack() {
        assertTrue(limit.mayLog(3_600_000));

        assertTrue(limit.mayLog(1_000));
        assertFalse(limit.mayLog(2_000));
    }
}
