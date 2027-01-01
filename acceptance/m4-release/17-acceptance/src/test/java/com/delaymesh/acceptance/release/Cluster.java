// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import tools.jackson.databind.JsonNode;

/** Some nodes with a receiver of their own. Its state is only read from the admin API. */
final class Cluster implements AutoCloseable {
    /** Balancing waits until the nodes have been the same for 30 seconds. */
    static final int STABLE = 120;

    private final String name = Node.cluster();

    /** The cluster creates time wheels until it has this many for each node. */
    private static final int WHEELS_PER_NODE = 4;

    private final Map<String, String> settings;
    private final Map<String, Node> nodes = new HashMap<>();
    final Receiver receiver = new Receiver();

    Cluster(Map<String, String> settings) {
        this.settings = settings;
        try {
            for (int i = 0; i < 3; i++) {
                add();
            }
            nodes.values().forEach(Node::ready);
            Waiting.until(STABLE, this::balanced);
        } catch (RuntimeException | Error e) {
            close();
            throw e;
        }
    }

    /** Starts one more node, which is not ready yet. */
    Node add() {
        Node node =
                new Node(name, "n" + (nodes.size() + 1))
                        .with("DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK", "true")
                        .with("DELAYMESH_SINK_HTTP_ALLOWED_HOSTS", "127.0.0.1");
        settings.forEach(node::with);
        nodes.put(node.id, node);
        return node.start();
    }

    Node node(String id) {
        return nodes.get(id);
    }

    Collection<Node> nodes() {
        return nodes.values();
    }

    /** Any node except this one. */
    Node other(String id) {
        return nodes.values().stream().filter(node -> !node.id.equals(id)).findFirst().get();
    }

    String http(String path) {
        return "{\"url\": \"http://127.0.0.1:"
                + receiver.port()
                + "/"
                + path
                + "\", \"timeout_ms\": 30000}";
    }

    static String controller(Node from) {
        return Node.text(from.get("/cluster"), "controller");
    }

    /** The IDs of the nodes that are registered. */
    static Set<String> registered(Node from) {
        return from.get("/cluster")
                .get("nodes")
                .valueStream()
                .map(node -> Node.text(node, "node_id"))
                .collect(Collectors.toSet());
    }

    static Map<String, JsonNode> wheels(Node from) {
        Map<String, JsonNode> wheels = new HashMap<>();
        from.get("/timewheels")
                .get("items")
                .forEach(wheel -> wheels.put(Node.text(wheel, "tw_id"), wheel));
        return wheels;
    }

    static Set<String> lifecycles(Node from, Set<String> ids) {
        Map<String, JsonNode> wheels = wheels(from);
        return ids.stream()
                .map(id -> Node.text(wheels.get(id), "lifecycle"))
                .collect(Collectors.toSet());
    }

    /** The Leader and the epoch of each time wheel. */
    static Map<String, String> leaders(Node from) {
        Map<String, String> leaders = new HashMap<>();
        wheels(from)
                .forEach((id, wheel) ->
                        leaders.put(id, Node.text(wheel, "leader") + " " + wheel.get("epoch")));
        return leaders;
    }

    /** Returns whether all time wheels are running on nodes that are registered. */
    static boolean allRunning(Node from) {
        Set<String> registered = registered(from);
        return wheels(from).values().stream()
                .allMatch(wheel ->
                        "running".equals(Node.text(wheel, "status"))
                                && registered.contains(Node.text(wheel, "leader")));
    }

    /**
     * Returns whether all nodes have the same number of Leaders, with a difference of one. The
     * cluster first moves the time wheels that it has, and only then creates those that are
     * missing.
     */
    boolean balanced() {
        Node from = nodes.values().iterator().next();
        if (registered(from).size() != nodes.size()
                || wheels(from).size() < WHEELS_PER_NODE * nodes.size()
                || !allRunning(from)) {
            return false;
        }
        List<Integer> counts = new ArrayList<>();
        from.get("/cluster").get("nodes").forEach(node -> counts.add(node.get("leaders").asInt()));
        return counts.stream().mapToInt(Integer::intValue).max().getAsInt()
                        - counts.stream().mapToInt(Integer::intValue).min().getAsInt()
                <= 1;
    }

    /** The time wheels as a node sees them, and what the storage counts, to explain a failure. */
    String describe(Node from) {
        StringBuilder text =
                new StringBuilder("cluster " + name + " at " + System.currentTimeMillis());
        wheels(from).values().forEach(wheel -> text.append('\n').append(wheel));
        for (String key : counters()) {
            String fields = Services.redis("HGETALL", key).replace('\n', ' ');
            text.append('\n').append(key).append(' ').append(fields);
        }
        return text.toString();
    }

    /** The key of the counters of each time wheel. */
    private List<String> counters() {
        return Services.redis("--scan", "--pattern", "delaymesh:" + name + ":{*}:stat")
                .lines()
                .toList();
    }

    /** Lets the time pass after which no key can be used again: at least seven days. */
    void forgetsIdempotencyKeys() {
        String now = Long.toString(System.currentTimeMillis());
        counters().forEach(key -> Services.redis("HSET", key, "latest_state_expiry", now));
    }

    /** Waits until all messages have been received. */
    void receives(Collection<String> ids, int seconds) {
        Set<String> missing = new HashSet<>(ids);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!missing.isEmpty() && System.nanoTime() < end) {
            missing.removeIf(id -> !receiver.of(id).isEmpty());
            Waiting.sleep(20);
        }
        assertEquals(Set.of(), missing, "lost");
    }

    @Override
    public void close() {
        nodes.values().forEach(Node::close);
        receiver.close();
    }
}
