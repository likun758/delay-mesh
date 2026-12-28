// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static com.delaymesh.server.TestNode.field;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What a node does when something else fails. Each test has its own Redis and ETCD. */
class FaultIT {
    private TestServices services;

    @BeforeEach
    void start() {
        services = new TestServices();
    }

    @AfterEach
    void stop() {
        services.close();
    }

    @Test
    void isNotReadyWithoutRedisAndRecovers() {
        try (TestNode node = new TestNode(services, "redis-fault", "node-1").start()) {
            HttpResponse<String> created = node.submit(TestNode.BODY, "key");
            services.pauseRedis();
            // The result is unknown, so this is not a success.
            HttpResponse<String> failed = node.submit(TestNode.BODY, "other");
            assertEquals(503, failed.statusCode());
            assertEquals("STORAGE_UNAVAILABLE", field(failed, "code"));
            assertEquals("1", failed.headers().firstValue("Retry-After").orElseThrow());
            TestNode.await(() ->
                    node.management("/ready")
                            .body()
                            .equals(
                                    "{\"status\":\"not_ready\","
                                            + "\"reasons\":[\"REDIS_UNAVAILABLE\"]}"));
            services.unpauseRedis();
            TestNode.await(() -> node.management("/ready").statusCode() == 200);

            HttpResponse<String> repeated = node.submit(TestNode.BODY, "key");
            assertEquals(200, repeated.statusCode());
            assertEquals(created.body(), repeated.body());
            assertTrue(node.submit(TestNode.BODY, "other").statusCode() < 300);
        }
    }

    @Test
    void continuesWithoutEtcd() {
        try (TestNode node = new TestNode(services, "etcd-fault", "node-1").start()) {
            services.stopEtcd();
            for (int i = 0; i < 5; i++) {
                assertEquals(201, node.submit(TestNode.BODY, null).statusCode());
            }
            assertEquals(200, node.management("/ready").statusCode());
        }
    }

    @Test
    void canBeClosedWhileItWaitsForEtcd() {
        TestNode node = new TestNode(services, "no-etcd", "node-1");
        services.stopEtcd();
        // Its start does not return, so it is closed like the process does it on SIGTERM.
        CompletableFuture<DelayMeshServer> started = new CompletableFuture<>();
        DelayMeshServer server = DelayMeshServer.create(node.settings);
        Thread starting =
                Thread.ofPlatform()
                        .start(() -> {
                            try {
                                server.run();
                                started.complete(server);
                            } catch (RuntimeException e) {
                                started.completeExceptionally(e);
                            }
                        });
        TestNode.await(() -> isWaiting(node));
        server.close();
        assertThrows(RuntimeException.class, started::join);
        TestNode.await(() -> !starting.isAlive());
        assertThrows(IllegalStateException.class, () -> node.management("/health"));
    }

    private static boolean isWaiting(TestNode node) {
        try {
            return node.management("/ready").body().contains("NOT_JOINED");
        } catch (IllegalStateException e) {
            // The port is not open yet.
            return false;
        }
    }

    @Test
    void releasesEverythingWhenAPortIsInUse() throws IOException {
        TestNode node = new TestNode(services, "busy", "node-1");
        for (String name :
                List.of(
                        "DELAYMESH_MANAGEMENT_PORT",
                        "DELAYMESH_GRPC_PORT",
                        "DELAYMESH_HTTP_PORT")) {
            int port = Integer.parseInt(node.settings.get(name));
            ServerSocket busy = new ServerSocket(port);
            try {
                assertThrows(RuntimeException.class, () -> DelayMeshServer.start(node.settings));
            } finally {
                busy.close();
            }
        }
        // With the same name and ports, so nothing can have remained.
        try (TestNode restarted = node.start()) {
            assertEquals(201, restarted.submit(TestNode.BODY, null).statusCode());
        }
    }
}
