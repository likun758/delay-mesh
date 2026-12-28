// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Scenarios E6 and E7: Redis or ETCD is away for a minute. */
class OutageTest {
    private static final String GOOD = "\"destination\": \"a\"";

    private static Set<String> delivered(Node node) {
        return node.deliveries().stream().map(Delivery::messageId).collect(Collectors.toSet());
    }

    @Test
    void e6ContinuesWhenRedisIsBack() throws IOException {
        try (TcpProxy proxy = new TcpProxy(Services.redisPort());
                Node node =
                        new Node(Node.cluster(), "node-1")
                                .with("DELAYMESH_REDIS_NODES", "127.0.0.1:" + proxy.port())
                                .start()
                                .ready()) {
            Set<String> accepted = new HashSet<>();
            for (int i = 0; i < 100; i++) {
                // Some are due before, some during and some after the outage.
                accepted.add(node.send(1 + i, GOOD));
            }
            Waiting.sleep(5_000);
            proxy.refuse(true);
            Waiting.until(5, () -> node.readiness() == 503);
            long end = System.nanoTime() + 60_000_000_000L;
            while (System.nanoTime() < end) {
                assertEquals(503, node.submit(1, GOOD, null).status());
                assertEquals(503, node.readiness());
                Waiting.sleep(1_000);
            }
            proxy.refuse(false);
            Waiting.until(5, () -> node.readiness() == 200);
            for (int i = 0; i < 10; i++) {
                accepted.add(node.send(2, GOOD));
            }
            Waiting.until(60, () -> delivered(node).containsAll(accepted));
            for (String id : accepted) {
                Waiting.until(5, () -> node.find(id).text("status").equals("delivered"));
            }
        }
    }

    @Test
    void e7DoesNotNeedEtcdToDeliver() throws IOException {
        String cluster = Node.cluster();
        try (TcpProxy proxy = new TcpProxy(Services.etcdPort());
                EtcdStore etcd = Services.etcd(cluster);
                Node node =
                        new Node(cluster, "node-1")
                                .with(
                                        "DELAYMESH_ETCD_ENDPOINTS",
                                        "http://127.0.0.1:" + proxy.port())
                                .start()
                                .ready()) {
            Map<String, String> before = leaders(etcd);
            assertEquals(4, before.size());
            proxy.refuse(true);
            Set<String> accepted = new HashSet<>();
            for (int i = 0; i < 60; i++) {
                String id = node.send(2, GOOD);
                accepted.add(id);
                assertEquals("pending", node.find(id).text("status"));
                assertEquals(200, node.readiness());
                Waiting.sleep(1_000);
            }
            Waiting.until(5, () -> delivered(node).equals(accepted));
            for (Delivery d : node.deliveries()) {
                assertTrue(d.delay() <= Delivery.LATE, () -> "is too late: " + d);
            }
            proxy.refuse(false);
            // The node registers again.
            Waiting.until(
                    15,
                    () ->
                            etcd.readAll().entries().keySet().stream()
                                    .anyMatch("nodes/node-1"::equals));
            Waiting.sleep(8_000);
            assertEquals(before, leaders(etcd));
            accepted.add(node.send(1, GOOD));
            Waiting.until(5, () -> delivered(node).equals(accepted));
        }
    }

    /** The Leader and the epoch of each time wheel. */
    static Map<String, String> leaders(EtcdStore etcd) {
        Map<String, String> leaders = new TreeMap<>();
        etcd.readAll()
                .entries()
                .forEach((key, entry) -> {
                    if (key.startsWith("timewheels/")) {
                        TimeWheelRecord wheel = TimeWheelRecord.parse(entry.value());
                        leaders.put(
                                key,
                                wheel.leader()
                                        + "/"
                                        + wheel.leaderInstance()
                                        + "@"
                                        + wheel.epoch());
                    }
                });
        return leaders;
    }
}
