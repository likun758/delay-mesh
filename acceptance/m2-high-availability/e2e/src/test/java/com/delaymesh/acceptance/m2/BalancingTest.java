// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.MessageRef;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

/** The scenarios E3 and E8, and check 6 of iteration 11: the number of nodes changes. */
@Execution(ExecutionMode.CONCURRENT)
class BalancingTest {
    private static final String CONFIG = "\"destination\": \"a\"";

    /** A key is valid for 20 seconds longer, which has to be after the deletion. */
    private static final int KEY_SECONDS = 400;

    /** The 30 seconds without a change of the nodes, and the time to move and create. */
    private static final int STABLE = 80;

    /** The time wheels are retired, checked once a minute, closed after 10 seconds, checked. */
    private static final int DELETED = 200;

    private static String wheel(String messageId) {
        return MessageRef.parse(messageId).twId();
    }

    @Test
    @Timeout(200)
    void e3ANewNodeGetsItsShareAfterAFailure() {
        try (Cluster cluster = new Cluster(3)) {
            Waiting.until(STABLE, () -> cluster.balanced(12, 1, 2, 3));
            int victim = cluster.controller();
            long killed = System.currentTimeMillis();
            cluster.node(victim).kill();
            long taken = Cluster.since(killed, 10, () -> cluster.allTakenFrom(victim));
            assertTrue(taken <= 10_000, () -> "took " + taken + " ms");
            cluster.add().ready();
            int[] others = {victim % 3 + 1, (victim + 1) % 3 + 1, 4};
            Waiting.until(STABLE, () -> cluster.balanced(12, others));
        }
    }

    /** What a node led is handed over, but nothing is moved back to it in the meantime. */
    @Test
    @Timeout(300)
    void nothingIsBalancedDuringAnUpdate() {
        try (Cluster cluster = new Cluster(3)) {
            Waiting.until(STABLE, () -> cluster.balanced(12, 1, 2, 3));
            long version = cluster.ring().version();
            for (int i = 1; i <= 3; i++) {
                int stopping = i;
                cluster.node(i).terminate();
                cluster.node(i).exit(45);
                Waiting.until(10, () -> cluster.allTakenFrom(stopping));
                Map<String, Long> epochs = epochs(cluster);
                cluster.node(i).start().ready();
                Waiting.sleep(5_000);
                assertEquals(epochs, epochs(cluster));
            }
            assertEquals(12, cluster.allWheels().size());
            assertEquals(version, cluster.ring().version());
            // And afterwards everybody gets a share again.
            Waiting.until(STABLE, () -> cluster.balanced(12, 1, 2, 3));
        }
    }

    private static Map<String, Long> epochs(Cluster cluster) {
        Map<String, Long> epochs = new HashMap<>();
        cluster.allWheels().forEach((id, wheel) -> epochs.put(id, wheel.epoch()));
        return epochs;
    }

    @Test
    @Timeout(800)
    void e8ANodeIsAddedAndRemovedAgain() {
        Map<String, String> settings = Map.of("DELAYMESH_STATUS_RETENTION", "20s");
        try (Cluster cluster = new Cluster(3, settings)) {
            Waiting.until(STABLE, () -> cluster.balanced(12, 1, 2, 3));
            Node node = cluster.node(1);
            List<String> early = new ArrayList<>();
            for (int i = 0; i < 24; i++) {
                early.add(node.send(110, CONFIG));
            }
            try (Traffic traffic = new Traffic(cluster, () -> 1)) {
                grow(cluster, traffic);
                Map<String, String> keys = new HashMap<>();
                for (int i = 0; i < 3; i++) {
                    keys.put("key-" + i, submit(node, "key-" + i, 201));
                }
                cluster.node(4).terminate();
                cluster.node(4).exit(45);
                Waiting.until(10, () -> cluster.allTakenFrom(4));

                Set<String> chosen = prepare(node, new HashSet<>(keys.values()), early);
                Set<String> before = new HashSet<>(traffic.accepted());
                assertEquals(chosen, cluster.node(cluster.controller()).shrink(3));
                assertEquals(12, cluster.ring().twIds().size());
                assertTrue(Collections.disjoint(chosen, cluster.ring().twIds()));
                // One that is being created at this moment may still get there.
                Waiting.sleep(2_000);
                before.addAll(traffic.accepted());
                retry(node, keys);

                String waiting =
                        early.reversed().stream()
                                .filter(id -> chosen.contains(wheel(id)))
                                .findFirst()
                                .get();
                assertEquals("pending", node.find(waiting).text("status"));
                assertEquals(200, node.cancel(waiting).status());
                assertEquals("cancelled", node.find(waiting).text("status"));
                early.remove(waiting);

                Set<String> withKeys = new TreeSet<>();
                keys.values().forEach(id -> withKeys.add(wheel(id)));
                Set<String> empty = new TreeSet<>(chosen);
                empty.removeAll(withKeys);
                assertFalse(empty.isEmpty());
                Waiting.until(KEY_SECONDS / 2, () -> isDone(cluster, empty));
                Waiting.sleep(20_000);
                letAWeekPass(cluster, empty);
                Waiting.until(
                        DELETED,
                        () -> {
                            // Theirs stay retiring. Iteration 08 checks one that is being deleted.
                            retry(node, keys);
                            return Collections.disjoint(empty, cluster.allWheels().keySet());
                        });
                // Those with a key are not deleted, because their messages are not due yet.
                chosen.retainAll(withKeys);
                for (String id : chosen) {
                    assertEquals(
                            TimeWheelLifecycle.RETIRING, cluster.allWheels().get(id).lifecycle());
                }
                Set<String> later = new HashSet<>(traffic.accepted());
                later.removeAll(before);
                assertTrue(later.size() > 100, () -> "only " + later.size());
                later.forEach(id ->
                        assertTrue(!empty.contains(wheel(id)) && !chosen.contains(wheel(id)), id));

                Map<String, List<Delivery>> deliveries = traffic.finish();
                deliveries.values().forEach(list -> assertEquals(1, list.size(), list::toString));
                for (String id : early) {
                    assertEquals(1, node.deliveries(id).size(), id);
                }
                for (String id : keys.values()) {
                    Waiting.until(KEY_SECONDS, () -> !node.deliveries(id).isEmpty());
                    assertEquals(1, node.deliveries(id).size(), id);
                }
                assertEquals(0, node.deliveries(waiting).size());
                assertEquals(12 + chosen.size(), cluster.allWheels().size());
            }
        }
    }

    private static String stat(Cluster cluster, String wheel) {
        String tag = cluster.allWheels().get(wheel).hashTag();
        return "delaymesh:" + cluster.name + ":{" + tag + "}:stat";
    }

    private static boolean isDone(Cluster cluster, Set<String> wheels) {
        return wheels.stream()
                .allMatch(id -> Services.redis("HGET", stat(cluster, id), "pending").equals("0"));
    }

    /** A time wheel can be deleted a week after its last message, which a test cannot wait for. */
    private static void letAWeekPass(Cluster cluster, Set<String> wheels) {
        for (String id : wheels) {
            String now = Long.toString(System.currentTimeMillis());
            Services.redis("HSET", stat(cluster, id), "latest_state_expiry", now);
        }
    }

    /** All new time wheels are published together, and only when they can be used. */
    private static void grow(Cluster cluster, Traffic traffic) {
        long version = cluster.ring().version();
        int rejected = traffic.rejected();
        cluster.add().ready();
        Waiting.until(STABLE, () -> cluster.published(version));
        assertEquals(16, cluster.ring().twIds().size());
        Waiting.until(5, () -> cluster.balanced(16, 1, 2, 3, 4));
        Waiting.sleep(5_000);
        assertEquals(rejected, traffic.rejected());
        assertEquals(version + 1, cluster.ring().version());
    }

    private static String submit(Node node, String key, int status) {
        Node.Reply reply = node.submit(KEY_SECONDS, CONFIG, key);
        assertEquals(status, reply.status(), () -> reply.body().toString());
        return reply.text("message_id");
    }

    private static void retry(Node node, Map<String, String> keys) {
        keys.forEach((key, id) -> assertEquals(id, submit(node, key, 200)));
    }

    /**
     * Gives most time wheels so many messages that the other four are retired: two with a message
     * that has a key, and two without.
     */
    private static Set<String> prepare(Node node, Set<String> withKeys, List<String> messages) {
        Set<String> chosen = new TreeSet<>();
        withKeys.stream().map(BalancingTest::wheel).distinct().limit(2).forEach(chosen::add);
        Set<String> used = new HashSet<>();
        withKeys.forEach(id -> used.add(wheel(id)));
        for (int i = 1; chosen.size() < 4; i++) {
            if (!used.contains(Integer.toString(i))) {
                chosen.add(Integer.toString(i));
            }
        }
        Map<String, Integer> count = new HashMap<>();
        // One of them gets a message that will not be due before it has been checked.
        boolean kept = false;
        while (count.size() < 12
                || count.values().stream().anyMatch(number -> number < 15)
                || !kept) {
            String id = node.send(110, CONFIG);
            if (!chosen.contains(wheel(id))) {
                count.merge(wheel(id), 1, Integer::sum);
                messages.add(id);
            } else if (!kept) {
                kept = true;
                messages.add(id);
            } else {
                assertEquals(200, node.cancel(id).status());
            }
        }
        return chosen;
    }
}
