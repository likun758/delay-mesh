// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.server.DelayMeshServer;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 13: how a node starts and stops, sections 4.7 and 6.5. */
class StartTest {
    private static final String BODY =
            "{\"delay_seconds\":600,\"sink_type\":\"test\",\"sink_config\":{\"destination\":\"a\"}}";

    @Test
    void namesAllMissingSettings() {
        try (Node node = new Node(Node.cluster(), "node-1")) {
            node.settings.remove("DELAYMESH_ETCD_ENDPOINTS");
            node.with("DELAYMESH_REDIS_NODES", "");
            assertEquals(1, node.start().exit(30));
            assertTrue(node.log().contains("DELAYMESH_ETCD_ENDPOINTS"), node::log);
            assertTrue(node.log().contains("DELAYMESH_REDIS_NODES"), node::log);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "DELAYMESH_HTTP_PORT, Lm42",
        "DELAYMESH_HTTP_PORT, ${Lm42}",
        "DELAYMESH_GRPC_PORT, 65536",
        "DELAYMESH_CLUSTER_NAME, Lm42_",
        "DELAYMESH_NODE_ID, Lm42/a",
        "DELAYMESH_REDIS_MODE, Lm42",
        "DELAYMESH_REDIS_NODES, Lm42",
        "DELAYMESH_ETCD_ENDPOINTS, Lm42",
        "DELAYMESH_ETCD_PASSWORD, Lm42",
        "DELAYMESH_STATUS_RETENTION, 0d",
        "DELAYMESH_STATUS_RETENTION, 7",
        "DELAYMESH_STATUS_RETENTION, 366d",
        "DELAYMESH_TIMEWHEELS_PER_NODE, 65",
        "DELAYMESH_TIMEWHEEL_MAX_PENDING, 0",
        "DELAYMESH_LOG_LEVEL, Lm42",
        "DELAYMESH_SINK_PICKY_SINK_FAIL, Lm42"
    })
    void rejectsInvalidSettings(String name, String value) {
        Map<String, String> settings = new Node(Node.cluster(), "node-1").settings;
        settings.put(name, value);
        Throwable e = assertThrows(RuntimeException.class, () -> DelayMeshServer.start(settings));
        StringBuilder messages = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
            messages.append(t.getMessage()).append('\n');
        }
        String expected = name.contains("PICKY") ? "fail is not allowed" : name;
        assertTrue(messages.toString().contains(expected), messages::toString);
        assertFalse(messages.toString().contains("Lm42"), messages::toString);
    }

    @Test
    void portsMustDiffer() {
        Map<String, String> settings = new Node(Node.cluster(), "node-1").settings;
        settings.put("DELAYMESH_GRPC_PORT", settings.get("DELAYMESH_HTTP_PORT"));
        assertThrows(RuntimeException.class, () -> DelayMeshServer.start(settings));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"DELAYMESH_MANAGEMENT_PORT", "DELAYMESH_GRPC_PORT", "DELAYMESH_HTTP_PORT"})
    void endsWhenAStepFails(String step) throws IOException {
        String cluster = Node.cluster();
        // All interfaces, as the node uses them.
        try (ServerSocket busy = new ServerSocket(0);
                Node node = new Node(cluster, "node-1");
                EtcdStore etcd = Services.etcd(cluster)) {
            node.with(step, Integer.toString(busy.getLocalPort())).start();
            assertEquals(1, node.exit(60), node::log);
            assertTrue(
                    etcd.readAll().entries().keySet().stream()
                            .noneMatch(key -> key.startsWith("nodes/")),
                    "the node is still registered");
        }
    }

    /** Nothing has to be restarted when ETCD comes later. */
    @Test
    void waitsForEtcd() throws IOException {
        try (TcpProxy proxy = new TcpProxy(Services.etcdPort())) {
            proxy.refuse(true);
            String endpoint = "http://127.0.0.1:" + proxy.port();
            try (Node first =
                            new Node(Node.cluster(), "node-1")
                                    .with("DELAYMESH_ETCD_ENDPOINTS", endpoint)
                                    .start();
                    Node second =
                            new Node(Node.cluster(), "node-1")
                                    .with("DELAYMESH_ETCD_ENDPOINTS", endpoint)
                                    .start()) {
                for (Node node : List.of(first, second)) {
                    Waiting.until(20, () -> node.readiness() == 503);
                    assertTrue(node.management("/ready").body().contains("NOT_JOINED"));
                    assertEquals(200, node.management("/health").statusCode());
                }
                Waiting.sleep(5_000);
                second.terminate();
                second.exit(20);
                assertTrue(first.alive(), first::log);
                proxy.refuse(false);
                first.ready();
                assertEquals(201, first.submit(BODY).status());
            }
        }
    }

    @Test
    void waitsForItsNameToBecomeFree() {
        String cluster = Node.cluster();
        try (Node first = new Node(cluster, "node-1").start().ready();
                Node second = new Node(cluster, "node-1").start()) {
            Waiting.until(20, () -> second.readiness() == 503);
            assertTrue(second.management("/ready").body().contains("NOT_JOINED"));
            assertEquals(200, second.management("/health").statusCode());
            assertThrows(java.io.UncheckedIOException.class, () -> second.submit(BODY));
            first.terminate();
            second.ready();
            assertEquals(201, second.submit(BODY).status());
        }
    }

    @Test
    void readsApplicationYml() throws IOException {
        try (Node node = new Node(Node.cluster(), "node-1")) {
            int port = Services.freePort();
            Files.writeString(
                    node.directory().resolve("application.yml"),
                    """
                    DELAYMESH_ETCD_ENDPOINTS: "%s"
                    DELAYMESH_MANAGEMENT_PORT: %d
                    DELAYMESH_HTTP_PORT: %d
                    DELAYMESH_SINK_PICKY_SINK_FROM_FILE: "a${user.name}b${et}"
                    """
                            .formatted(
                                    node.settings.remove("DELAYMESH_ETCD_ENDPOINTS"),
                                    node.managementPort,
                                    port));
            node.settings.remove("DELAYMESH_MANAGEMENT_PORT");
            node.with("DELAYMESH_SINK_PICKY_SINK_FROM_ENVIRONMENT", "c${user.name}d${et}");
            // The environment takes precedence over the file, so this port is used.
            node.start().ready();
            String body =
                    "{\"delay_seconds\":60,\"sink_type\":\"picky-sink\","
                            + "\"sink_config\":{\"mode\":\"settings\"}}";
            Node.Reply reply = node.submit(body);
            // Placeholders are kept, because a password may look like one.
            for (String expected :
                    List.of(
                            "from-file=a${user.name}b${et}",
                            "from-environment=c${user.name}d${et}")) {
                assertTrue(reply.text("message").contains(expected), reply.text("message"));
            }
        }
    }

    private static boolean refuses(Node node) {
        try {
            node.submit(BODY);
            return false;
        } catch (java.io.UncheckedIOException e) {
            return true;
        }
    }

    private static void ask(Socket socket) throws IOException {
        String request = "GET /api/v1/messages/1-1 HTTP/1.1\r\nHost: localhost\r\n" + "\r\n";
        socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
    }

    @Test
    void finishesRunningRequestsBeforeItStops() throws Exception {
        String cluster = Node.cluster();
        String slow =
                "{\"delay_seconds\":600,\"sink_type\":\"picky-sink\","
                        + "\"sink_config\":{\"mode\":\"slow\"}}";
        try (Node node = new Node(cluster, "node-1").start().ready();
                EtcdStore etcd = Services.etcd(cluster);
                Socket kept = new Socket("127.0.0.1", node.httpPort)) {
            kept.setSoTimeout(5_000);
            ask(kept);
            StringBuilder found = new StringBuilder();
            while (found.indexOf("}") < 0) {
                int next = kept.getInputStream().read();
                assertTrue(next >= 0, found::toString);
                found.append((char) next);
            }
            assertTrue(found.toString().startsWith("HTTP/1.1 404"), found::toString);
            CompletableFuture<Node.Reply> running =
                    CompletableFuture.supplyAsync(() -> node.submit(slow));
            Waiting.sleep(1_000);
            node.terminate();
            Waiting.until(2, () -> node.management("/ready").body().contains("SHUTTING_DOWN"));
            assertEquals(200, node.management("/health").statusCode());
            Waiting.until(5, () -> refuses(node));
            // A client with an open connection has to learn that nothing was done.
            ask(kept);
            String refused =
                    new String(kept.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertTrue(refused.contains("HTTP/1.1 503"), refused);
            assertTrue(refused.contains("NODE_NOT_READY"), refused);
            assertTrue(refused.toLowerCase(Locale.ROOT).contains("connection: close"), refused);
            assertEquals(201, running.get().status());
            node.exit(20);
            assertTrue(
                    etcd.readAll().entries().keySet().stream()
                            .noneMatch(key -> key.startsWith("nodes/")),
                    "the node is still registered");
        }
    }
}
