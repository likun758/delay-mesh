// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Scenarios E1, E3 and E8: what is delivered, and when. */
class ScheduleTest {
    private static final String GOOD = "\"destination\": \"good\"";

    private static Set<String> ids(List<Delivery> deliveries) {
        return deliveries.stream().map(Delivery::messageId).collect(Collectors.toSet());
    }

    /** Fails if one is too early, or later than a second. */
    private static void punctual(List<Delivery> deliveries) {
        for (Delivery d : deliveries) {
            assertTrue(d.delay() >= 0 && d.delay() <= 1_000, () -> "is not punctual: " + d);
        }
    }

    @Test
    void e1DeliversWhatIsNotCancelled() {
        try (Node node = new Node(Node.cluster(), "node-1").start().ready()) {
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                ids.add(node.send(10, GOOD));
            }
            List<String> cancelled = ids.subList(80, 100);
            for (String id : cancelled) {
                assertEquals(200, node.cancel(id).status());
            }
            List<String> others = ids.subList(0, 80);
            Waiting.until(20, () -> node.deliveries().size() >= 80);
            Waiting.sleep(3_000);
            List<Delivery> deliveries = node.deliveries();
            assertEquals(80, deliveries.size());
            assertEquals(Set.copyOf(others), ids(deliveries));
            punctual(deliveries);
            for (String id : others) {
                assertEquals("delivered", node.find(id).text("status"));
            }
            for (String id : cancelled) {
                assertEquals("cancelled", node.find(id).text("status"));
            }
        }
    }

    @Test
    void e3DeliversOnceForOneKey() throws Exception {
        try (Node node = new Node(Node.cluster(), "node-1").start().ready();
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Node.Reply>> replies = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                replies.add(executor.submit(() -> node.submit(5, GOOD, "one-key")));
            }
            List<String> ids = new ArrayList<>();
            int created = 0;
            for (Future<Node.Reply> reply : replies) {
                int status = reply.get().status();
                assertTrue(status == 201 || status == 200, () -> "status " + status);
                created += status == 201 ? 1 : 0;
                ids.add(reply.get().text("message_id"));
            }
            assertEquals(1, Set.copyOf(ids).size());
            assertEquals(1, created);
            Waiting.until(15, () -> !node.deliveries().isEmpty());
            Waiting.sleep(3_000);
            assertEquals(1, node.deliveries().size());
        }
    }

    @Test
    void e8ASlowDownstreamDoesNotDelayOthers() {
        try (Node node = new Node(Node.cluster(), "node-1").start().ready()) {
            for (int i = 0; i < 500; i++) {
                node.send(1, "\"destination\": \"slow\", \"response_millis\": 25000");
            }
            Set<String> fast = new java.util.HashSet<>();
            for (int i = 0; i < 100; i++) {
                fast.add(node.send(5, GOOD));
            }
            Waiting.until(15, () -> ids(node.deliveries()).containsAll(fast));
            punctual(node.deliveries().stream().filter(d -> fast.contains(d.messageId())).toList());
        }
    }
}
