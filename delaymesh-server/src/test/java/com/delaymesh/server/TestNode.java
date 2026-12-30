// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.ClusterAdmin;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import tools.jackson.databind.json.JsonMapper;

/** A node in this process, with ports of its own. */
final class TestNode implements AutoCloseable {
    static final String BODY =
            """
            {"delay_seconds": 600, "sink_type": "test", "sink_config": {"destination": "a"}}
            """;

    private static final HttpClient HTTP =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    private static final int LAST_PORT = 32_000;

    /** Begins anywhere, because other tests may run on this computer. No port is used twice. */
    private static final AtomicInteger NEXT_PORT =
            new AtomicInteger(ThreadLocalRandom.current().nextInt(20_000, 31_000));

    final Map<String, String> settings = new HashMap<>();
    private DelayMeshServer server;

    TestNode(TestServices services, String cluster, String id) {
        settings.put("DELAYMESH_CLUSTER_NAME", cluster);
        settings.put("DELAYMESH_NODE_ID", id);
        settings.put("DELAYMESH_ADVERTISED_HOST", "127.0.0.1");
        settings.put("DELAYMESH_ETCD_ENDPOINTS", services.etcdEndpoint());
        settings.put("DELAYMESH_REDIS_NODES", services.redisNode());
        for (String port :
                List.of(
                        "DELAYMESH_HTTP_PORT",
                        "DELAYMESH_MANAGEMENT_PORT",
                        "DELAYMESH_GRPC_PORT")) {
            settings.put(port, Integer.toString(freePort()));
        }
    }

    /**
     * Returns a port below those that the system uses for outgoing connections. One of these could
     * be taken again before the node opens it.
     */
    static int freePort() {
        while (true) {
            int port = NEXT_PORT.getAndIncrement();
            try {
                requireFree(port, null);
                // Another program may use it on this address only.
                requireFree(port, InetAddress.getLoopbackAddress());
                return port;
            } catch (IOException e) {
                assertTrue(port < LAST_PORT, "no port is free");
            }
        }
    }

    private static void requireFree(int port, InetAddress address) throws IOException {
        new ServerSocket(port, 1, address).close();
    }

    TestNode start() {
        server = DelayMeshServer.start(settings);
        await(() -> management("/ready").statusCode() == 200);
        return this;
    }

    ClusterAdmin admin() {
        return server.admin();
    }

    static void await(BooleanSupplier condition) {
        long end = System.nanoTime() + Duration.ofSeconds(40).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "not in time");
            LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
        }
    }

    private HttpResponse<String> send(String port, String path, HttpRequest.Builder request) {
        URI uri = URI.create("http://127.0.0.1:" + settings.get(port) + path);
        try {
            return HTTP.send(
                    request.uri(uri).timeout(Duration.ofSeconds(12)).build(),
                    BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    HttpResponse<String> management(String path) {
        return send("DELAYMESH_MANAGEMENT_PORT", path, HttpRequest.newBuilder());
    }

    /** Sends a request to the admin API, with a body unless it is null. */
    HttpResponse<String> admin(String method, String path, String body, String token) {
        HttpRequest.Builder request =
                HttpRequest.newBuilder()
                        .header("Authorization", "Bearer " + token)
                        .header("Content-Type", "application/json")
                        .method(
                                method,
                                body == null
                                        ? BodyPublishers.noBody()
                                        : BodyPublishers.ofString(body));
        return send("DELAYMESH_MANAGEMENT_PORT", path, request);
    }

    HttpResponse<String> find(String path) {
        return send("DELAYMESH_HTTP_PORT", path, HttpRequest.newBuilder());
    }

    HttpResponse<String> cancel(String path) {
        return send("DELAYMESH_HTTP_PORT", path, HttpRequest.newBuilder().DELETE());
    }

    HttpResponse<String> submit(String body, String key) {
        return submitWith(body, key == null ? Map.of() : Map.of("Idempotency-Key", key));
    }

    HttpResponse<String> submitWith(String body, Map<String, String> headers) {
        HttpRequest.Builder request =
                HttpRequest.newBuilder()
                        .header("Content-Type", "application/json")
                        .POST(BodyPublishers.ofString(body));
        headers.forEach(request::header);
        return send("DELAYMESH_HTTP_PORT", "/api/v1/messages", request);
    }

    static String field(HttpResponse<String> response, String name) {
        return JsonMapper.shared().readTree(response.body()).get(name).asString();
    }

    @Override
    public void close() {
        if (server != null) {
            server.close();
        }
    }
}
