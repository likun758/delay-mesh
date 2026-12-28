// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Scenario E2, with the real delays between the attempts. */
class RetryTest {
    @Test
    void e2RetriesUntilTheDownstreamAccepts() {
        try (Node node = new Node(Node.cluster(), "node-1").start().ready()) {
            String id = node.send(1, "\"destination\": \"a\", \"fail_times\": 2");
            Waiting.until(130, () -> node.deliveries(id).size() == 3);
            Waiting.until(5, () -> node.find(id).text("status").equals("delivered"));
            assertEquals(2, node.find(id).number("retry_count"));
            List<Delivery> deliveries = node.deliveries(id);
            assertEquals(List.of(1, 2, 3), deliveries.stream().map(Delivery::attempt).toList());
            between(24_000, 36_000, deliveries.get(0), deliveries.get(1));
            between(48_000, 72_000, deliveries.get(1), deliveries.get(2));
        }
    }

    /** The second one may be a second late. */
    private static void between(long least, long most, Delivery first, Delivery second) {
        long millis = second.startedAt() - first.startedAt();
        assertTrue(millis >= least && millis <= most + 1_000, millis + " ms");
    }
}
