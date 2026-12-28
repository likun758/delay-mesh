// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import tools.jackson.databind.JsonNode;

/** A node in its own process, as it is started in production. */
final class Node implements AutoCloseable {
    record Reply(int status, JsonNode body, HttpResponse<String> response) {
        String text(String field) {
            return body.get(field).stringValue();
        }
    }

    /** The directory below target that belongs to this acceptance. */
    private static final Path OUTPUT = output();

    private static final AtomicInteger CLUSTERS = new AtomicInteger();
    private static final HttpClient HTTP =
            HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(2))
                    .build();

    final Map<String, String> settings = new HashMap<>();
    final int httpPort = Services.freePort();
    final int managementPort = Services.freePort();
    private final Path directory;
    private Process process;

    Node(String cluster, String id) {
        settings.put("DELAYMESH_CLUSTER_NAME", cluster);
        settings.put("DELAYMESH_NODE_ID", id);
        settings.put("DELAYMESH_ADVERTISED_HOST", "127.0.0.1");
        settings.put("DELAYMESH_HTTP_PORT", Integer.toString(httpPort));
        settings.put("DELAYMESH_MANAGEMENT_PORT", Integer.toString(managementPort));
        settings.put("DELAYMESH_GRPC_PORT", Integer.toString(Services.freePort()));
        settings.put("DELAYMESH_ETCD_ENDPOINTS", "http://127.0.0.1:" + Services.etcdPort());
        settings.put("DELAYMESH_REDIS_NODES", "127.0.0.1:" + Services.redisPort());
        try {
            directory = Files.createTempDirectory(OUTPUT, "node");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Path output() {
        try {
            URI classes = Node.class.getProtectionDomain().getCodeSource().getLocation().toURI();
            return Path.of(classes).getParent();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    static String cluster() {
        return "c" + Long.toString(System.currentTimeMillis(), 36) + CLUSTERS.incrementAndGet();
    }

    Node with(String name, String value) {
        settings.put(name, value);
        return this;
    }

    Node start() {
        String classPath =
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx256m",
                        // Without it, a request that needs too much memory may fail unnoticed.
                        "-XX:+ExitOnOutOfMemoryError",
                        "-cp",
                        classPath,
                        "com.delaymesh.server.DelayMeshServer");
        builder.environment().keySet().removeIf(name -> name.startsWith("DELAYMESH_"));
        builder.environment().putAll(settings);
        builder.directory(directory.toFile());
        builder.redirectErrorStream(true).redirectOutput(directory.resolve("log").toFile());
        try {
            process = builder.start();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return this;
    }

    Node ready() {
        try {
            Waiting.until(
                    40,
                    () -> {
                        assertTrue(process.isAlive(), this::log);
                        return readiness() == 200;
                    });
        } catch (AssertionError | RuntimeException e) {
            // Nobody else would end it, because the test has not got this node yet.
            try {
                close();
            } catch (AssertionError | RuntimeException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
        return this;
    }

    Path directory() {
        return directory;
    }

    String log() {
        try {
            return Files.readString(directory.resolve("log"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Waits until the process has ended and returns its status. */
    int exit(int seconds) {
        try {
            assertTrue(process.waitFor(seconds, TimeUnit.SECONDS), () -> "still running\n" + log());
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        return process.exitValue();
    }

    boolean alive() {
        return process.isAlive();
    }

    /** Sends SIGTERM. */
    void terminate() {
        process.destroy();
    }

    /** Ends the process at once, as {@code kill -9} does. */
    void kill() {
        process.destroyForcibly();
        exit(10);
    }

    @Override
    public void close() {
        if (process != null) {
            kill();
        }
    }

    int readiness() {
        try {
            return management("/ready").statusCode();
        } catch (UncheckedIOException e) {
            return 0;
        }
    }

    HttpResponse<String> management(String path) {
        return send(
                HttpRequest.newBuilder(uri(managementPort, path))
                        .timeout(Duration.ofSeconds(5))
                        .build());
    }

    private static URI uri(int port, String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    static HttpResponse<String> send(HttpRequest request) {
        try {
            return HTTP.send(request, BodyHandlers.ofString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(uri(httpPort, path)).timeout(Duration.ofSeconds(12));
    }

    /** Checks each response against the OpenAPI file. */
    private static Reply call(String method, String path, HttpRequest.Builder request) {
        HttpResponse<String> response = send(request.build());
        return new Reply(response.statusCode(), OpenApi.check(method, path, response), response);
    }

    Reply submit(String body, String key) {
        String path = "/api/v1/messages";
        HttpRequest.Builder request =
                request(path)
                        .header("Content-Type", "application/json")
                        .POST(BodyPublishers.ofString(body));
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        return call("POST", path, request);
    }

    Reply submit(String body) {
        return submit(body, null);
    }

    Reply find(String messageId) {
        String path = "/api/v1/messages/" + messageId;
        return call("GET", path, request(path));
    }

    Reply cancel(String messageId) {
        String path = "/api/v1/messages/" + messageId;
        return call("DELETE", path, request(path).DELETE());
    }

    static void fails(int status, String code, Reply reply) {
        assertEquals(status, reply.status(), () -> reply.body().toString());
        assertEquals(code, reply.text("code"));
        assertEquals(
                reply.response().headers().firstValue("X-Request-Id").orElseThrow(),
                reply.text("request_id"));
    }
}
