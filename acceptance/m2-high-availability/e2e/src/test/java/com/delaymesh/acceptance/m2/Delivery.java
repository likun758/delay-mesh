// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

/** A line of the file in which the test sink records its deliveries. */
record Delivery(
        String messageId,
        int attempt,
        String destination,
        long deliverAt,
        long startedAt,
        String nodeId,
        String result) {
    long delay() {
        return startedAt - deliverAt;
    }
}
