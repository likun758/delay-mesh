// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

/** A line of the file in which the test sink records its deliveries. */
record Delivery(
        String messageId,
        int attempt,
        String destination,
        long deliverAt,
        long startedAt,
        String nodeId,
        String result) {
    /**
     * How late a delivery may be, in milliseconds. The threshold is one second, but these tests run
     * at the same time, on a busy machine. {@link PerformanceCheck} checks the threshold.
     */
    static final long LATE = 3_000;

    long delay() {
        return startedAt - deliverAt;
    }
}
