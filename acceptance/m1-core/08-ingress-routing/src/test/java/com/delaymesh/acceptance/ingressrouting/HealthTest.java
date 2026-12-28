// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import java.io.IOException;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

/** Check 11: the health of a node whose dependencies fail, section 5.3. */
class HealthTest {
    /** A node has 3 seconds. The rest is for a computer that runs many nodes at a time. */
    private static final int LIMIT = 5;

    private static final String BODY =
            "{\"delay_seconds\":600,\"sink_type\":\"test\",\"sink_config\":{\"destination\":\"a\"}}";

    @Test
    void isNotReadyWithoutRedis() throws IOException {
        String cluster = Node.cluster();
        try (TcpProxy proxy = new TcpProxy(Services.redisPort());
                EtcdStore etcd = Services.etcd(cluster);
                Node node =
                        new Node(cluster, "node-1")
                                .with("DELAYMESH_REDIS_NODES", "127.0.0.1:" + proxy.port())
                                .start()
                                .ready()) {
            String id = node.submit(BODY).text("message_id");
            for (int i = 0; i < 2; i++) {
                Waiting.until(LIMIT, () -> status(etcd) == NodeStatus.READY);
                proxy.refuse(true);
                Waiting.until(LIMIT, () -> node.readiness() == 503);
                HttpResponse<String> response = node.management("/ready");
                assertEquals(
                        "{\"status\":\"not_ready\",\"reasons\":[\"REDIS_UNAVAILABLE\"]}",
                        response.body());
                assertEquals(200, node.management("/health").statusCode());
                Waiting.until(LIMIT, () -> status(etcd) == NodeStatus.NOT_READY);
                Node.fails(503, "STORAGE_UNAVAILABLE", node.submit(BODY));
                Node.fails(503, "STORAGE_UNAVAILABLE", node.submit(BODY, "key"));
                Node.fails(503, "STORAGE_UNAVAILABLE", node.find(id));
                Node.fails(503, "STORAGE_UNAVAILABLE", node.cancel(id));
                proxy.refuse(false);
                Waiting.until(LIMIT, () -> node.readiness() == 200);
                assertEquals("pending", node.find(id).text("status"));
            }
        }
    }

    @Test
    void staysReadyWithoutEtcd() throws IOException {
        try (TcpProxy proxy = new TcpProxy(Services.etcdPort());
                Node node =
                        new Node(Node.cluster(), "node-1")
                                .with(
                                        "DELAYMESH_ETCD_ENDPOINTS",
                                        "http://127.0.0.1:" + proxy.port())
                                .start()
                                .ready()) {
            proxy.refuse(true);
            // Longer than the lease of the node.
            for (int i = 0; i < 15; i++) {
                assertEquals(200, node.readiness());
                assertEquals(201, node.submit(BODY).status());
                Waiting.sleep(1_000);
            }
            proxy.refuse(false);
            // The node registers again, which may take a moment.
            Waiting.sleep(3_000);
            Waiting.until(10, () -> node.submit(BODY).status() == 201);
            assertEquals(200, node.readiness());
        }
    }

    private static NodeStatus status(EtcdStore etcd) {
        return NodeRecord.parse(etcd.readAll().entries().get(EtcdKeys.node("node-1")).value())
                .status();
    }

    /** Check 13: Redis may come later, and the node starts all the same. */
    @Test
    void startsWithoutRedis() throws IOException {
        try (TcpProxy proxy = new TcpProxy(Services.redisPort())) {
            proxy.refuse(true);
            try (Node node =
                    new Node(Node.cluster(), "node-1")
                            .with("DELAYMESH_REDIS_NODES", "127.0.0.1:" + proxy.port())
                            .start()) {
                Waiting.until(30, () -> node.readiness() == 503);
                Waiting.sleep(3_000);
                assertTrue(node.alive(), node::log);
                assertTrue(node.management("/ready").body().contains("REDIS_UNAVAILABLE"));
                proxy.refuse(false);
                node.ready();
                assertEquals(201, node.submit(BODY).status());
            }
        }
    }
}
