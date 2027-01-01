// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

/** The scenarios with failures. Each of them has to pass three times, with a new cluster. */
@Execution(ExecutionMode.CONCURRENT)
class ClusterTest {
    private static final int TIMES = 3;
    private static final int TAKEOVER = 10_000;
    private static final int LATE = 1_000;

    /** How long the messages of a time wheel may wait while it gets another Leader. */
    private static final int PAUSE = 3_000;

    /** The status of a JVM that has ended after SIGTERM. */
    private static final int TERMINATED = 143;

    private static List<String> submit(Cluster cluster, String path, int count, long delay) {
        List<Node> nodes = List.copyOf(cluster.nodes());
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ids.add(nodes.get(i % nodes.size()).send(delay, cluster.http(path)));
        }
        return ids;
    }

    private static String status(Node node, String id) {
        return Node.text(node.get("/messages/" + id).get("message"), "status");
    }

    private static void assertOnce(Cluster cluster, Iterable<String> ids) {
        ids.forEach(id -> assertEquals(1, cluster.receiver.of(id).size(), id));
    }

    @RepeatedTest(TIMES)
    void ac03NothingIsLostWhenAllNodesAreKilled() {
        try (Cluster cluster = new Cluster(Map.of())) {
            // The first 100 messages can take 10 seconds: those that are due first come last.
            List<String> ids = submit(cluster, "", 50, 60);
            ids.addAll(submit(cluster, "", 50, 20));
            cluster.nodes().forEach(Node::kill);
            Waiting.sleep(22_000);
            assertTrue(ids.stream().allMatch(id -> cluster.receiver.of(id).isEmpty()));
            cluster.nodes().forEach(Node::start);
            cluster.nodes().forEach(Node::ready);
            cluster.receives(ids, 90);
            Node node = cluster.node("n1");
            ids.forEach(id -> Waiting.until(10, () -> status(node, id).equals("delivered")));
        }
    }

    @RepeatedTest(TIMES)
    void ac04AnotherNodeTakesOver() {
        try (Cluster cluster = new Cluster(Map.of())) {
            Node node = cluster.node("n1");
            // Not the Controller: AC-6 does that.
            String victim = Cluster.controller(node).equals("n2") ? "n3" : "n2";
            Map<String, String> before = Cluster.leaders(node);
            List<Node> nodes = List.copyOf(cluster.nodes());
            Map<String, Long> due = new HashMap<>();
            for (int i = 0; i < 100; i++) {
                Node.Reply reply = nodes.get(i % 3).submit(Node.body(30, cluster.http(""), "aGk="));
                due.put(reply.id(), reply.body().get("deliver_at").asLong());
            }
            Set<String> ids = due.keySet();
            assertTrue(ids.stream().anyMatch(id -> before.get(wheel(id)).startsWith(victim)));
            Waiting.sleep(Collections.min(due.values()) - 10_000 - System.currentTimeMillis());
            cluster.node(victim).kill();
            long killed = System.currentTimeMillis();
            Waiting.until(
                    15,
                    () -> !Cluster.registered(node).contains(victim) && Cluster.allRunning(node));
            long taken = System.currentTimeMillis() - killed;
            assertTrue(taken <= TAKEOVER, () -> "took " + taken + " ms");
            cluster.receives(ids, 40);
            for (String id : ids) {
                long first = cluster.receiver.of(id).getFirst().time();
                // The takeover may have ended just before.
                assertTrue(first <= due.get(id) + LATE + 5_000, () -> id + " was late");
            }
        }
    }

    /** Submits messages to the slow target until one is in a time wheel of the given node. */
    private static String submitTo(Cluster cluster, Node node, String leader, List<String> all) {
        while (true) {
            String id = node.send(1, cluster.http("slow"));
            all.add(id);
            if (Node.text(Cluster.wheels(node).get(wheel(id)), "leader").equals(leader)) {
                return id;
            }
        }
    }

    @RepeatedTest(TIMES)
    void ac05AnInterruptedDeliveryIsRepeated() {
        try (Cluster cluster = new Cluster(Map.of())) {
            Node node = cluster.node("n1");
            String id = null;
            String leader = "n1";
            // The node that is killed must not be the one that is asked afterwards.
            while (leader.equals("n1")) {
                id = node.send(2, cluster.http("slow"));
                leader = Node.text(Cluster.wheels(node).get(wheel(id)), "leader");
            }
            String message = id;
            Waiting.until(10, () -> !cluster.receiver.of(message).isEmpty());
            assertEquals("delivering", status(node, message));
            cluster.node(leader).kill();
            Waiting.until(60, () -> status(node, message).equals("delivered"));
            List<Receiver.Request> requests = cluster.receiver.of(message);
            assertEquals(List.of(1, 2), requests.stream().map(Receiver.Request::attempt).toList());
        }
    }

    @RepeatedTest(TIMES)
    void ac06AnotherControllerBalancesTheCluster() {
        try (Cluster cluster = new Cluster(Map.of())) {
            List<String> ids = submit(cluster, "", 100, 20);
            String controller = Cluster.controller(cluster.node("n1"));
            cluster.node(controller).kill();
            Node other = cluster.other(controller);
            Waiting.until(
                    15,
                    () -> {
                        String next = Cluster.controller(other);
                        return next != null
                                && !next.equals(controller)
                                && Cluster.allRunning(other);
                    });
            Node added = cluster.add().ready();
            cluster.node(controller).start().ready();
            Waiting.until(Cluster.STABLE + 120, cluster::balanced);
            assertEquals(4, Cluster.registered(added).size());
            assertTrue(Cluster.leaders(other).values().stream().anyMatch(l -> l.startsWith("n4")));
            cluster.receives(ids, 60);
        }
    }

    private static int submitStatus(Cluster cluster, Node node, Set<String> accepted) {
        Node.Reply reply = node.submit(Node.body(1, cluster.http(""), "aGk="));
        if (reply.status() == 201) {
            accepted.add(reply.id());
        }
        return reply.status();
    }

    @RepeatedTest(TIMES)
    void ac07WaitsForRedis() {
        try (Cluster cluster = new Cluster(Map.of())) {
            Set<String> accepted = new HashSet<>(submit(cluster, "", 100, 30));
            cluster.nodes().forEach(node -> node.redis.refuse(true));
            for (Node node : cluster.nodes()) {
                Waiting.until(20, () -> node.management("/ready").statusCode() == 503);
            }
            long end = System.currentTimeMillis() + 60_000;
            while (System.currentTimeMillis() < end) {
                for (Node node : cluster.nodes()) {
                    assertEquals(503, submitStatus(cluster, node, accepted));
                }
                Waiting.sleep(1_000);
            }
            cluster.nodes().forEach(node -> node.redis.refuse(false));
            cluster.nodes().forEach(Node::ready);
            for (Node node : cluster.nodes()) {
                Waiting.until(20, () -> submitStatus(cluster, node, accepted) == 201);
            }
            cluster.receives(accepted, 90);
        }
    }

    @RepeatedTest(TIMES)
    void ac07DoesNotNeedEtcdToDeliver() {
        try (Cluster cluster = new Cluster(Map.of())) {
            Node first = cluster.node("n1");
            Map<String, String> before = Cluster.leaders(first);
            int[] next = {0};
            List<Node> nodes = List.copyOf(cluster.nodes());
            // The first requests to new processes take longer, which is not the subject here.
            submit(cluster, "", 30, 1);
            try (Traffic traffic = new Traffic(cluster, () -> nodes.get(next[0]++ % 3))) {
                Waiting.sleep(2_000);
                nodes.forEach(node -> node.etcd.refuse(true));
                Waiting.until(
                        20,
                        () ->
                                nodes.stream()
                                        .noneMatch(node ->
                                                node.get("/cluster").get("connected").asBoolean()));
                Set<String> early = traffic.accepted();
                Waiting.sleep(60_000);
                int during = traffic.accepted().size() - early.size();
                assertTrue(during > 500, () -> "only " + during + " during the outage");
                assertEquals(0, traffic.refused());
                nodes.forEach(node -> assertEquals(200, node.management("/ready").statusCode()));
                nodes.forEach(node -> node.etcd.refuse(false));
                Waiting.until(20, () -> Cluster.registered(first).size() == 3);
                Waiting.sleep(12_000);
                traffic.finish();
                assertTrue(
                        traffic.longestDelay() <= PAUSE, () -> traffic.longestDelay() + " ms late");
                assertTrue(
                        traffic.longestAnswer() <= PAUSE,
                        () -> traffic.longestAnswer() + " ms for an answer");
            }
            Waiting.until(
                    20,
                    () -> nodes.stream().allMatch(node -> before.equals(Cluster.leaders(node))));
        }
    }

    private static String submitWithKey(Cluster cluster, Node node, String key, int status) {
        String body = Node.body(240, cluster.http(""), "aGk=");
        Node.Reply reply = node.submit(body, "Idempotency-Key", key);
        assertEquals(status, reply.status(), () -> reply.body().toString());
        return Node.text(reply.body(), "message_id");
    }

    /** The time wheel is written in the ID of each message. */
    private static String wheel(String id) {
        return id.substring(0, id.indexOf('-'));
    }

    @RepeatedTest(TIMES)
    void ac12ANodeIsAddedAndRemovedAgain() {
        try (Cluster cluster = new Cluster(Map.of("DELAYMESH_STATUS_RETENTION", "20s"))) {
            Node node = cluster.node("n1");
            Set<String> old = Cluster.wheels(node).keySet();
            List<String> early = submit(cluster, "", 60, 300);
            try (Traffic traffic = new Traffic(cluster, () -> node)) {
                cluster.add().ready();
                Waiting.until(
                        Cluster.STABLE + 120,
                        () -> Cluster.wheels(node).size() > old.size() && cluster.balanced());
                assertTrue(
                        Cluster.leaders(node).values().stream().anyMatch(l -> l.startsWith("n4")));
                Map<String, String> keys = new HashMap<>();
                // Until each time wheel has a message that waits: an unused one is deleted at once
                // instead of retiring, and a new one may not have got any message yet.
                Set<String> unused = new HashSet<>(Cluster.wheels(node).keySet());
                for (int i = 0; i < 40 || !unused.isEmpty(); i++) {
                    assertTrue(i < 1_000, () -> "no message gets into " + unused);
                    String id = submitWithKey(cluster, node, "key-" + i, 201);
                    keys.put("key-" + i, id);
                    unused.remove(wheel(id));
                }
                assertEquals(TERMINATED, cluster.node("n4").stop());
                Waiting.until(
                        15, () -> Cluster.registered(node).size() == 3 && Cluster.allRunning(node));

                Set<String> retiring = new TreeSet<>();
                Node controller = cluster.node(Cluster.controller(node));
                Node.Reply reply =
                        controller.admin("POST", "/timewheels/shrink", "{\"node_count\": 3}");
                assertEquals(200, reply.status(), () -> reply.body().toString());
                reply.body().get("tw_ids").forEach(id -> retiring.add(id.stringValue()));
                assertEquals(4, retiring.size());
                // The Controller has changed them, and this node reads it from ETCD.
                Waiting.until(
                        5,
                        () -> Cluster.lifecycles(node, retiring).equals(Set.of("retiring")),
                        () -> retiring + " " + cluster.describe(node));
                // A message that is being created at this moment may still get there.
                Waiting.sleep(2_000);
                Set<String> before = traffic.accepted();
                keys.forEach((key, id) -> assertEquals(id, submitWithKey(cluster, node, key, 200)));
                Waiting.until(60, () -> traffic.accepted().size() > before.size() + 200);
                for (String id : traffic.accepted()) {
                    assertFalse(!before.contains(id) && retiring.contains(wheel(id)), id);
                }

                List<String> all = new ArrayList<>(early);
                all.addAll(keys.values());
                all.forEach(id -> assertEquals("pending", node.status(id), id));
                // From before the node was added, and one that waits in a retiring time wheel.
                String waiting =
                        all.stream()
                                .filter(id -> retiring.contains(wheel(id)))
                                .findFirst()
                                .orElseThrow(() -> new AssertionError("nothing in " + retiring));
                // The first one may be the same.
                Set<String> cancelled = new HashSet<>(List.of(early.getFirst(), waiting));
                for (String id : cancelled) {
                    node.cancel(id);
                    assertEquals("cancelled", node.status(id));
                }
                all.removeAll(cancelled);

                traffic.finish();
                cluster.receives(all, 300);
                Waiting.sleep(2_000);
                assertOnce(cluster, traffic.accepted());
                assertOnce(cluster, all);
                cancelled.forEach(id -> assertEquals(List.of(), cluster.receiver.of(id)));

                assertTrue(Cluster.wheels(node).keySet().containsAll(retiring));
                cluster.forgetsIdempotencyKeys();
                Waiting.until(
                        200,
                        () -> Cluster.wheels(node).size() == 12,
                        () -> retiring + " " + cluster.describe(node));
                assertTrue(Collections.disjoint(retiring, Cluster.wheels(node).keySet()));
            }
        }
    }

    @RepeatedTest(TIMES)
    void ac13AllNodesAreRestarted() {
        try (Cluster cluster = new Cluster(Map.of())) {
            List<Node> nodes = List.copyOf(cluster.nodes());
            submit(cluster, "", 30, 1);
            int[] stopping = {0};
            try (Traffic traffic = new Traffic(cluster, () -> nodes.get((stopping[0] + 1) % 3))) {
                List<String> slow = new ArrayList<>();
                for (int i = 0; i < 3; i++) {
                    stopping[0] = i;
                    Node other = nodes.get((i + 1) % 3);
                    for (int k = 0; k < 8; k++) {
                        slow.add(other.send(1, cluster.http("slow")));
                    }
                    String id = nodes.get(i).id;
                    // Otherwise, there would be nothing to wait for.
                    String own = submitTo(cluster, other, id, slow);
                    Waiting.sleep(3_000);
                    assertEquals("delivering", status(other, own));
                    assertEquals(TERMINATED, nodes.get(i).stop());
                    assertFalse(Cluster.registered(other).contains(id), "is still registered");
                    nodes.get(i).start().ready();
                }
                traffic.finish();
                cluster.receives(slow, 60);
                Node node = nodes.getFirst();
                slow.forEach(id -> Waiting.until(40, () -> status(node, id).equals("delivered")));
                assertOnce(cluster, traffic.accepted());
                assertOnce(cluster, slow);
                assertTrue(
                        traffic.longestDelay() <= PAUSE, () -> traffic.longestDelay() + " ms late");
                assertTrue(
                        traffic.longestAnswer() <= PAUSE,
                        () -> traffic.longestAnswer() + " ms for an answer");
            }
        }
    }
}
