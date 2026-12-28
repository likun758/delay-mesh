// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Scenarios E4 and E5: a node is killed and starts again. */
class RestartTest {
    @Test
    void e4LosesNothing() {
        try (Node node = new Node(Node.cluster(), "node-1").start().ready()) {
            Set<String> missed = new HashSet<>();
            Set<String> later = new HashSet<>();
            for (int i = 0; i < 50; i++) {
                missed.add(node.send(10, "\"destination\": \"a\""));
                later.add(node.send(40, "\"destination\": \"a\""));
            }
            node.kill();
            assertEquals(List.of(), node.deliveries(), "the submission took too long");
            Waiting.sleep(11_000);
            node.start().ready();
            long ready = System.currentTimeMillis();
            Waiting.until(6, () -> node.deliveries().size() >= 50);
            for (Delivery d : node.deliveries()) {
                assertTrue(missed.contains(d.messageId()), () -> "is too early: " + d);
                assertTrue(d.startedAt() <= ready + 5_000, () -> "is too late: " + d);
            }
            Waiting.until(50, () -> node.deliveries().size() >= 100);
            Set<String> delivered = new HashSet<>();
            for (Delivery d : node.deliveries()) {
                delivered.add(d.messageId());
                assertTrue(d.delay() >= 0, () -> "is too early: " + d);
                assertTrue(
                        missed.contains(d.messageId()) || d.delay() <= Delivery.LATE,
                        () -> "is too late: " + d);
            }
            missed.addAll(later);
            assertEquals(missed, delivered);
            Waiting.sleep(1_000);
            assertEquals(100, node.deliveries().size());
        }
    }

    @Test
    void e5RepeatsAnInterruptedDelivery() {
        try (Node node = new Node(Node.cluster(), "node-1").start().ready()) {
            String id = node.send(1, "\"destination\": \"a\", \"response_millis\": 10000");
            Waiting.until(8, () -> node.find(id).text("status").equals("delivering"));
            node.kill();
            node.start().ready();
            // Long before the lease of the first delivery ends.
            Waiting.until(25, () -> node.find(id).text("status").equals("delivered"));
            assertEquals(0, node.find(id).number("retry_count"));
            // The test sink records a delivery when it ends, so the first one is missing.
            assertEquals(List.of(2), node.deliveries(id).stream().map(Delivery::attempt).toList());
        }
    }
}
