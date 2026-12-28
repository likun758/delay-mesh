// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Scenarios E1 and E2: a node is killed. */
@Execution(ExecutionMode.CONCURRENT)
class KillTest {
    private static final int ROUNDS = 10;

    /** Twenty times in all, because the order of events differs each time. */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    @Timeout(600)
    void e1LosesNothingAndTakesOverInTime(int run) {
        try (Cluster cluster = new Cluster(3)) {
            for (int round = 0; round < ROUNDS; round++) {
                // Every other time it is the Controller as well.
                int controller = cluster.controller();
                int victim = round % 2 == 0 ? controller : controller % 3 + 1;
                int other = victim % 3 + 1;
                cluster.lead(victim, List.of("1", "2"));
                killAndCheck(cluster, victim, other, "E1." + run + " round " + round);
                cluster.node(victim).start().ready();
            }
        }
    }

    private static void killAndCheck(Cluster cluster, int victim, int other, String name) {
        Node node = cluster.node(other);
        Set<String> accepted = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            accepted.add(node.send(2 + i / 10, "\"destination\": \"a\""));
        }
        long killed = System.currentTimeMillis();
        cluster.node(victim).kill();
        Report.add(name, "lease", Cluster.since(killed, 10, () -> !cluster.registered(victim)));
        long running = Cluster.since(killed, 10, () -> cluster.takenFrom(victim));
        Report.add(name, "running", running);
        assertTrue(running <= 10_000, () -> "took " + running + " ms");

        Waiting.until(25, () -> delivered(node).containsAll(accepted));
        for (Delivery d : node.deliveries()) {
            if (accepted.contains(d.messageId())) {
                long limit = Math.max(d.deliverAt(), killed + 10_000) + 1_000;
                assertTrue(d.startedAt() <= limit, () -> d + ", killed at " + killed);
            }
        }
    }

    private static Set<String> delivered(Node node) {
        return node.deliveries().stream().map(Delivery::messageId).collect(Collectors.toSet());
    }

    /** Twice, because the regular check could happen to run at the right time. */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void e2RepeatsAnInterruptedDeliveryAtOnce(int run) {
        try (Cluster cluster = new Cluster(2)) {
            Node second = cluster.node(2);
            String id = second.send(1, "\"destination\": \"a\", \"response_millis\": 25000");
            Waiting.until(8, () -> second.find(id).text("status").equals("delivering"));
            long killed = System.currentTimeMillis();
            cluster.node(1).kill();
            Cluster.since(killed, 10, () -> cluster.takenFrom(1));
            long running = System.currentTimeMillis();
            Waiting.until(60, () -> second.find(id).text("status").equals("delivered"));
            // The test sink records a delivery when it ends, so that the first one is missing.
            List<Delivery> deliveries = second.deliveries(id);
            assertEquals(1, deliveries.size());
            assertEquals(2, deliveries.getFirst().attempt());
            // The regular check for expired leases runs every 5 seconds.
            long after = deliveries.getFirst().startedAt() - running;
            Report.add("E2." + run, "delivered again after the takeover", after);
            assertTrue(after <= 2_000, () -> "only after " + after + " ms");
            assertEquals(0, second.find(id).number("retry_count"));
        }
    }
}
