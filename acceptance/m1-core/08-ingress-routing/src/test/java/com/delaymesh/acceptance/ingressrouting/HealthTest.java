// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

/** Check 11: the health of a node whose dependencies fail, section 5.3. */
class HealthTest {
    private static final String BODY =
            "{\"delay_seconds\":600,\"sink_type\":\"test\",\"sink_config\":{\"destination\":\"a\"}}";

    @Test
    void isNotReadyWithoutRedis() throws IOException {
        try (TcpProxy proxy = new TcpProxy(Services.redisPort());
                Node node =
                        new Node(Node.cluster(), "node-1")
                                .with("DELAYMESH_REDIS_NODES", "127.0.0.1:" + proxy.port())
                                .start()
                                .ready()) {
            String id = node.submit(BODY).text("message_id");
            for (int i = 0; i < 2; i++) {
                proxy.refuse(true);
                Waiting.until(3, () -> node.readiness() == 503);
                HttpResponse<String> response = node.management("/ready");
                assertEquals(
                        "{\"status\":\"not_ready\",\"reasons\":[\"REDIS_UNAVAILABLE\"]}",
                        response.body());
                assertEquals(200, node.management("/health").statusCode());
                Node.fails(503, "STORAGE_UNAVAILABLE", node.submit(BODY));
                Node.fails(503, "STORAGE_UNAVAILABLE", node.submit(BODY, "key"));
                Node.fails(503, "STORAGE_UNAVAILABLE", node.find(id));
                Node.fails(503, "STORAGE_UNAVAILABLE", node.cancel(id));
                proxy.refuse(false);
                Waiting.until(3, () -> node.readiness() == 200);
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
            Waiting.sleep(3_000);
            assertEquals(200, node.readiness());
            assertEquals(201, node.submit(BODY).status());
        }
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
