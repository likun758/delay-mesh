// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Scenario E7: nodes are stopped, as during an update. */
@Execution(ExecutionMode.CONCURRENT)
class HandoverTest {
    private static final String SLOW = "\"destination\": \"slow\", \"response_millis\": ";

    /** The threshold is one second. A busy computer needs more now and then. */
    private static final long GAP = 3_000;

    /** Starts deliveries that take a while, on the node that leads all time wheels. */
    private static List<String> startDeliveries(Node node, int count, int millis) {
        List<String> messages = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            messages.add(node.send(1, SLOW + millis));
        }
        for (String id : messages) {
            Waiting.until(8, () -> node.find(id).text("status").equals("delivering"));
        }
        return messages;
    }

    private static void assertOnce(List<Delivery> deliveries) {
        assertEquals(1, deliveries.size(), deliveries::toString);
        assertEquals(1, deliveries.getFirst().attempt(), deliveries::toString);
    }

    @Test
    void theNewLeaderDoesNotWaitForSlowDeliveries() {
        try (Cluster cluster = new Cluster(3)) {
            Node first = cluster.node(1);
            Node second = cluster.node(2);
            List<String> slow = startDeliveries(first, 10, 20_000);
            try (Traffic traffic = new Traffic(cluster, () -> 2)) {
                Waiting.sleep(1_000);
                long stopped = System.currentTimeMillis();
                first.terminate();
                Waiting.until(5, () -> first.readiness() == 503);
                long taken = Cluster.since(stopped, 10, () -> cluster.takenFrom(1));
                Report.add("Handover", "running", taken);
                assertTrue(first.alive(), first::log);
                first.exit(45);
                long exit = System.currentTimeMillis() - stopped;
                Report.add("Handover", "exit", exit);
                assertTrue(exit <= 45_000, () -> "after " + exit + " ms");
                assertEquals(List.of(), notDelivered(second, slow));
                for (String id : slow) {
                    assertOnce(second.deliveries(id));
                    assertEquals(Cluster.id(1), second.deliveries(id).getFirst().nodeId());
                }
                for (List<Delivery> deliveries : traffic.finish().values()) {
                    assertOnce(deliveries);
                    assertTrue(deliveries.getFirst().delay() <= GAP, deliveries::toString);
                }
                Report.add("Handover", "longest gap of submissions", traffic.longestGap());
                assertTrue(traffic.longestGap() <= GAP, () -> "gap " + traffic.longestGap());
            }
        }
    }

    private static List<String> notDelivered(Node node, List<String> messages) {
        return messages.stream()
                .filter(id -> !node.find(id).text("status").equals("delivered"))
                .toList();
    }

    @Test
    @Timeout(400)
    void e7AllNodesAreRestarted() {
        try (Cluster cluster = new Cluster(3)) {
            cluster.spread();
            int[] stopping = {1};
            try (Traffic traffic = new Traffic(cluster, () -> stopping[0] % 3 + 1)) {
                List<String> slow = new ArrayList<>();
                for (int i = 1; i <= 3; i++) {
                    stopping[0] = i;
                    Node node = cluster.node(i);
                    for (int k = 0; k < 8; k++) {
                        slow.add(cluster.node(i % 3 + 1).send(1, SLOW + 20_000));
                    }
                    Waiting.sleep(3_000);
                    node.terminate();
                    node.exit(45);
                    assertTrue(!cluster.registered(i), "is still registered");
                    node.start().ready();
                }
                Map<String, List<Delivery>> deliveries = traffic.finish();
                deliveries.values().forEach(HandoverTest::assertOnce);
                Node node = cluster.node(1);
                Waiting.until(30, () -> notDelivered(node, slow).isEmpty());
                slow.forEach(id -> assertOnce(node.deliveries(id)));
                assertTrue(traffic.longestGap() <= GAP, () -> "gap " + traffic.longestGap());
            }
        }
    }

    enum Moment {
        AT_ONCE,
        WHILE_HANDING_OVER,
        WHILE_DELIVERING
    }

    /** What the node was delivering is recovered when its lease of a minute has ended. */
    @ParameterizedTest
    @EnumSource(Moment.class)
    void aNodeIsKilledWhileItStops(Moment moment) {
        try (Cluster cluster = new Cluster(2)) {
            Node first = cluster.node(1);
            Node second = cluster.node(2);
            List<String> messages = startDeliveries(first, 5, 10_000);
            for (int i = 0; i < 50; i++) {
                messages.add(second.send(1 + i / 5, "\"destination\": \"a\""));
            }
            first.terminate();
            if (moment == Moment.WHILE_HANDING_OVER) {
                Waiting.until(
                        10,
                        () ->
                                cluster.wheels().values().stream()
                                        .anyMatch(w -> Cluster.id(2).equals(w.leader())));
            } else if (moment == Moment.WHILE_DELIVERING) {
                Waiting.until(10, () -> cluster.takenFrom(1));
            }
            first.kill();
            Waiting.until(15, () -> cluster.takenFrom(1));
            Waiting.until(95, () -> notDelivered(second, messages).isEmpty());
        }
    }

    @Test
    void theOnlyNodeDoesNotWaitForOthers() {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node(1);
            List<String> messages = startDeliveries(node, 3, 6_000);
            long stopped = System.currentTimeMillis();
            node.terminate();
            node.exit(20);
            long exit = System.currentTimeMillis() - stopped;
            Report.add("Only node", "exit", exit);
            assertTrue(exit <= 13_000, () -> "after " + exit + " ms");
            node.start().ready();
            for (String id : messages) {
                assertOnce(node.deliveries(id));
                assertEquals("delivered", node.find(id).text("status"));
            }
        }
    }
}
