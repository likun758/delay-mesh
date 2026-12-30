// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;

/** Checks 3 and 8, and the failover of check 1, with two nodes. */
class TwoNodesTest {
    private static final List<String> OF_THE_LEADER =
            List.of(
                    "delaymesh_pending_messages",
                    "delaymesh_timewheel_entries",
                    "delaymesh_timewheel_load_horizon_seconds");

    /** The first node still leads all time wheels, so that the second one has to forward. */
    @Test
    void theLogsOfAMessageCanBeFoundWithItsTraceId() {
        String cluster = Node.cluster();
        try (Receiver receiver = new Receiver();
                Node a = new Node(cluster, "a").start().ready();
                Node b = new Node(cluster, "b").start().ready()) {
            String id = b.send(1, receiver.config("/once"));
            Waiting.until(60, () -> b.status(id).equals("delivered"));

            JsonNode submitted = only(b, "message.submitted", id);
            String trace = Node.text(submitted, "trace_id");
            assertTrue(trace.matches("[0-9a-f]{32}"), trace);
            assertEquals("http", Node.text(submitted, "sink_type"));
            assertEquals("created", Node.text(submitted, "result"));
            assertEquals("INFO", Node.text(submitted, "level"));
            assertEquals("b", Node.text(submitted, "node_id"));

            JsonNode created = only(a, "message.created", id);
            assertEquals(trace, Node.text(created, "trace_id"));
            assertEquals("a", Node.text(created, "node_id"));
            assertEquals(id.substring(0, id.indexOf('-')), Node.text(created, "tw_id"));

            // The time wheel may have moved to the other node before the second delivery.
            Waiting.until(5, () -> entries("delivery.succeeded", id, a, b).size() == 1);
            JsonNode retry = entries("delivery.retry_scheduled", id, a, b).getFirst();
            JsonNode succeeded = entries("delivery.succeeded", id, a, b).getFirst();
            assertEquals("WARN", Node.text(retry, "level"));
            assertEquals("INFO", Node.text(succeeded, "level"));
            assertEquals(1, retry.get("attempt").intValue());
            assertEquals(2, succeeded.get("attempt").intValue());
            assertTrue(Node.text(retry, "error_code") != null);
            assertTrue(retry.get("next_attempt_at") != null);
            for (JsonNode delivery : List.of(retry, succeeded)) {
                assertEquals(trace, Node.text(delivery, "origin_trace_id"));
                assertNotEquals(trace, Node.text(delivery, "trace_id"));
                assertTrue(delivery.get("duration_ms").isNumber());
            }
            assertNotEquals(Node.text(retry, "trace_id"), Node.text(succeeded, "trace_id"));
        }
    }

    private static List<JsonNode> entries(String event, String messageId, Node... nodes) {
        return Stream.of(nodes)
                .flatMap(node -> node.log(event).stream())
                .filter(entry -> messageId.equals(Node.text(entry, "message_id")))
                .toList();
    }

    private static JsonNode only(Node node, String event, String messageId) {
        List<JsonNode> found = entries(event, messageId, node);
        assertEquals(1, found.size(), () -> event + ": " + found);
        return found.getFirst();
    }

    @Test
    @Timeout(400)
    void onlyTheLeaderReportsATimeWheel() {
        String cluster = Node.cluster();
        try (Receiver receiver = new Receiver();
                Node a = new Node(cluster, "a").start().ready();
                Node b = new Node(cluster, "b").start().ready()) {
            // Until time wheels have been added for the second node, and spread over both.
            Waiting.until(200, () -> wheels(a).size() == 4 && wheels(b).size() == 4);
            Set<String> all = new TreeSet<>(wheels(a));
            all.addAll(wheels(b));
            assertEquals(8, all.size());
            assertOnlyOwn(a);
            assertOnlyOwn(b);
            // Only one of them is the Controller, and nothing has failed yet.
            Waiting.until(10, () -> both(a, b, "delaymesh_timewheels", "lifecycle", "active") == 8);
            String failovers = "delaymesh_leader_failover_total";
            assertEquals(0, both(a, b, failovers, "reason", "failover"));
            assertTrue(both(a, b, failovers, "reason", "planned") > 0);

            for (int i = 0; i < 40; i++) {
                b.send(1, receiver.config("/slow"));
            }
            Waiting.until(5, () -> receiver.requests.size() == 40);
            Set<String> lost = wheels(a);
            a.kill();
            Waiting.until(20, () -> wheels(b).equals(all));
            assertOnlyOwn(b);
            Waiting.until(10, () -> b.metrics().sum("delaymesh_lease_recovered_total") > 0);
            Waiting.until(
                    10, () -> b.metrics().sum(failovers, "reason", "failover") == lost.size());
            Exposition metrics = b.metrics();
            for (Contract contract : Contract.MODULES) {
                if (contract.name().startsWith("delaymesh_leader_failover_")) {
                    assertEquals(null, contract.problem(metrics));
                }
            }
            assertEquals(
                    metrics.sum("delaymesh_lease_recovered_total"),
                    b.log("delivery.recovered").size());
            Waiting.until(10, () -> metricsOfActive(b) == 8);
        }
    }

    private static double metricsOfActive(Node node) {
        return node.metrics().sum("delaymesh_timewheels", "lifecycle", "active");
    }

    private static double both(Node a, Node b, String name, String... labels) {
        return a.metrics().sum(name, labels) + b.metrics().sum(name, labels);
    }

    /** The time wheels that a node reports with each of these metrics. */
    private static void assertOnlyOwn(Node node) {
        Exposition metrics = node.metrics();
        for (String name : OF_THE_LEADER) {
            assertEquals(wheels(node), wheels(metrics, name), name);
        }
    }

    private static Set<String> wheels(Node node) {
        return wheels(node.metrics(), OF_THE_LEADER.getFirst());
    }

    private static Set<String> wheels(Exposition metrics, String name) {
        return metrics.find(name).stream()
                .map(sample -> sample.labels().get("tw_id"))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static Set<String> wheels(Node node, String event) {
        Set<String> found = new TreeSet<>();
        for (JsonNode entry : node.log(event)) {
            assertEquals("INFO", Node.text(entry, "level"));
            assertTrue(entry.get("epoch").isIntegralNumber(), entry::toString);
            assertTrue(found.add(Node.text(entry, "tw_id")), entry::toString);
        }
        return found;
    }

    @Test
    void theFixedEventsOfACluster() {
        String cluster = Node.cluster();
        try (Receiver receiver = new Receiver();
                Node a = new Node(cluster, "a").start().ready()) {
            assertEquals(wheels(a), wheels(a, "timewheel.acquired"));
            assertEquals(1, a.log("controller.elected").size());
            Waiting.until(10, () -> wheels(a, "controller.assigned").equals(wheels(a)));
            String cancelled = a.send(600, receiver.config("/ok"));
            a.cancel(cancelled);
            assertEquals(1, entries("message.cancelled", cancelled, a).size());
            String rejected = a.send(1, receiver.config("/reject"));
            Waiting.until(10, () -> entries("delivery.failed", rejected, a).size() == 1);
            JsonNode failed = entries("delivery.failed", rejected, a).getFirst();
            assertEquals("WARN", Node.text(failed, "level"));
            assertTrue(Node.text(failed, "error_code") != null);
            assertTrue(Node.text(failed, "origin_trace_id") != null);
            try (Node b = new Node(cluster, "b").start().ready()) {
                a.stop();
                Waiting.until(10, () -> b.log("timewheel.acquired").size() == 4);
                assertEquals(wheels(b), wheels(a, "timewheel.lost"));
            }
        }
    }
}
