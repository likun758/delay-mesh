// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;

/** Checks 8 and 9 of the spec. */
class ClusterTest {
    /** Waits until this many time wheels are active and have a Leader. */
    static void awaitTimeWheels(Node node, int count) {
        Waiting.until(
                300,
                () -> {
                    List<JsonNode> all = wheels(node);
                    return all.size() == count
                            && all.stream()
                                    .allMatch(wheel ->
                                            "running".equals(Node.text(wheel, "status"))
                                                    && "active"
                                                            .equals(Node.text(wheel, "lifecycle")));
                });
    }

    private static List<JsonNode> wheels(Node node) {
        return node.get("/timewheels").get("items").valueStream().toList();
    }

    private static Set<String> withLifecycle(Node node, String lifecycle) {
        Set<String> found = new HashSet<>();
        for (JsonNode wheel : wheels(node)) {
            if (lifecycle.equals(Node.text(wheel, "lifecycle"))) {
                found.add(Node.text(wheel, "tw_id"));
            }
        }
        return found;
    }

    private static Node.Reply shrink(Node node, int count) {
        return node.admin("POST", "/timewheels/shrink", "{\"node_count\": " + count + "}");
    }

    @Test
    @Timeout(600)
    void anyNodeTakesTimeWheelsAway() {
        String cluster = Node.cluster();
        try (Node a = new Node(cluster, "a").start().ready();
                Node b = new Node(cluster, "b").start().ready();
                Node c = new Node(cluster, "c").start().ready()) {
            awaitTimeWheels(a, 12);
            assertEquals("a", Node.text(a.get("/cluster"), "controller"));
            assertEquals(3, b.get("/cluster").get("nodes").size());
            c.stop();
            Waiting.until(30, () -> b.get("/cluster").get("nodes").size() == 2);
            awaitTimeWheels(b, 12);

            for (Node node : List.of(a, b)) {
                Node.Reply wrong = shrink(node, 3);
                assertEquals(409, wrong.status());
                assertEquals("NODE_COUNT_MISMATCH", Node.text(wrong.body(), "code"));
                assertTrue(Node.text(wrong.body(), "message").contains("2"));
            }
            assertEquals(12, withLifecycle(b, "active").size());

            // Not the Controller, so it has to forward the request.
            Node.Reply reply = shrink(b, 2);
            assertEquals(200, reply.status(), () -> "" + reply.body());
            Set<String> chosen = new HashSet<>();
            reply.body().get("tw_ids").forEach(id -> chosen.add(id.stringValue()));
            assertEquals(4, chosen.size());
            Waiting.until(10, () -> withLifecycle(a, "active").size() == 8);
            Waiting.until(10, () -> withLifecycle(b, "active").size() == 8);
            Set<String> active = withLifecycle(a, "active");
            assertTrue(active.stream().noneMatch(chosen::contains));
            assertEquals(0, shrink(a, 2).body().get("tw_ids").size());
            assertEquals(active, withLifecycle(b, "active"));
            assertFalse(b.log("admin.shrunk").isEmpty());
        }
    }

    @Test
    void theLastKnownStateIsShown() {
        try (Node node = new Node(Node.cluster(), "a").start().ready()) {
            awaitTimeWheels(node, 4);
            JsonNode before = node.get("/cluster");
            assertTrue(before.get("connected").booleanValue());
            long start = System.currentTimeMillis();
            node.etcd.refuse(true);
            Waiting.until(20, () -> !node.get("/cluster").get("connected").booleanValue());
            long noticed = System.currentTimeMillis();
            for (String path : List.of("/cluster", "/timewheels")) {
                JsonNode found = node.get(path);
                assertFalse(found.get("connected").booleanValue());
                long updated = found.get("updated_at").longValue();
                assertTrue(updated >= start - 1_000 && updated <= noticed, "" + found);
            }
            assertEquals(before.get("nodes").size(), node.get("/cluster").get("nodes").size());
            assertEquals(4, wheels(node).size());
            assertTrue(wheels(node).stream().allMatch(wheel -> wheel.get("pending").isNumber()));
            node.etcd.refuse(false);
            Waiting.until(30, () -> node.get("/cluster").get("connected").booleanValue());

            node.redis.refuse(true);
            Waiting.until(20, () -> wheels(node).stream().allMatch(w -> w.get("pending").isNull()));
            assertEquals(4, wheels(node).size());
        }
    }
}
