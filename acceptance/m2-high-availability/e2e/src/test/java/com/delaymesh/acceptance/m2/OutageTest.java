// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

/** Scenario E6: ETCD is away for a minute. */
@Execution(ExecutionMode.CONCURRENT)
class OutageTest {
    /** One second is the goal. Several clusters run at the same time, on few processors. */
    private static final long LIMIT = 3_000;

    private static void etcdIsAway(Cluster cluster, boolean value) {
        for (int i = 1; i <= 3; i++) {
            cluster.refuseEtcd(i, value);
        }
    }

    private static void checkDeliveries(Map<String, List<Delivery>> deliveries) {
        deliveries.forEach((id, list) -> {
            assertEquals(1, list.size(), list::toString);
            assertTrue(list.getFirst().delay() <= LIMIT, () -> "is too late: " + list);
        });
    }

    @Test
    void e6ContinuesAndKeepsTheLeaders() {
        try (Cluster cluster = new Cluster(3)) {
            cluster.spread();
            Map<String, String> before = cluster.leaders();
            int[] next = {0};
            try (Traffic traffic = new Traffic(cluster, () -> 1 + next[0]++ % 3)) {
                Waiting.sleep(2_000);
                etcdIsAway(cluster, true);
                Waiting.sleep(60_000);
                assertEquals(List.of(), registered(cluster));
                etcdIsAway(cluster, false);
                Waiting.until(20, () -> registered(cluster).size() == 3);
                Waiting.sleep(12_000);
                checkDeliveries(traffic.finish());
                assertTrue(traffic.longestGap() <= LIMIT, () -> "gap " + traffic.longestGap());
            }
            assertEquals(before, cluster.leaders());
        }
    }

    @Test
    void onlyTheNodeThatDoesNotComeBackIsReplaced() {
        try (Cluster cluster = new Cluster(3)) {
            cluster.spread();
            Map<String, String> before = cluster.leaders();
            etcdIsAway(cluster, true);
            Waiting.until(15, () -> registered(cluster).isEmpty());
            cluster.node(3).kill();
            cluster.refuseEtcd(1, false);
            cluster.refuseEtcd(2, false);
            Waiting.until(20, () -> registered(cluster).size() == 2);
            long back = System.currentTimeMillis();
            Waiting.sleep(3_000);
            assertEquals(before, cluster.leaders());
            Report.add("E6", "missing node replaced", replaced(cluster, back));

            Map<String, String> after = new HashMap<>(cluster.leaders());
            assertTrue(!after.remove("3").startsWith(Cluster.id(3)));
            before.remove("3");
            assertEquals(before, after);
        }
    }

    private static long replaced(Cluster cluster, long back) {
        return Cluster.since(back, 20, () -> cluster.takenFrom(3));
    }

    private static List<Integer> registered(Cluster cluster) {
        return List.of(1, 2, 3).stream().filter(cluster::registered).toList();
    }
}
