// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

/** A node in its own process, as it is started in production. */
final class Node implements AutoCloseable {
    record Reply(int status, JsonNode body) {
        String text(String field) {
            return body.get(field).stringValue();
        }

        long number(String field) {
            return body.get(field).longValue();
        }
    }

    private static final JsonMapper JSON =
            JsonMapper.builder()
                    .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
                    .build();

    /** The directory below target that belongs to this acceptance. */
    static final Path OUTPUT = output();

    private static final AtomicInteger CLUSTERS = new AtomicInteger();

    /** They must not survive the tests, however these end. */
    private static final Set<Process> PROCESSES = ConcurrentHashMap.newKeySet();

    static {
        Thread end = new Thread(() -> PROCESSES.forEach(Process::destroyForcibly));
        Runtime.getRuntime().addShutdownHook(end);
    }

    private static final HttpClient HTTP =
            HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(2))
                    .build();

    final Map<String, String> settings = new HashMap<>();
    final int httpPort = Services.freePort();
    final int managementPort = Services.freePort();
    private final int adminPort = Services.freePort();
    private final Path directory;
    private final Path sinkFile;
    private String heap = "256m";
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
            sinkFile = OUTPUT.resolve(cluster + ".jsonl");
            if (!Files.exists(sinkFile)) {
                Files.createFile(sinkFile);
            }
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

    Node heap(String size) {
        heap = size;
        return this;
    }

    Node start() {
        String classPath =
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx" + heap,
                        "-Ddelaymesh.test.sink.file=" + sinkFile.toAbsolutePath(),
                        "-Ddelaymesh.test.admin.port=" + adminPort,
                        "-Ddelaymesh.test.node=" + settings.get("DELAYMESH_NODE_ID"),
                        "-cp",
                        classPath,
                        "com.delaymesh.acceptance.m2.AdminServer");
        builder.environment().keySet().removeIf(name -> name.startsWith("DELAYMESH_"));
        builder.environment().putAll(settings);
        builder.directory(directory.toFile());
        builder.redirectErrorStream(true)
                .redirectOutput(Redirect.appendTo(directory.resolve("log").toFile()));
        try {
            process = builder.start();
            PROCESSES.add(process);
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
        } catch (AssertionError e) {
            // Nobody else would end it, because the test has not got this node yet.
            close();
            throw e;
        }
        return this;
    }

    /** Submits a message for the test sink, whose settings are given without the braces. */
    Reply submit(long delaySeconds, String sinkConfig, String key) {
        String body =
                """
                {"delay_seconds": %d, "sink_type": "test", "sink_config": {%s}, "payload": "aGk="}
                """;
        return submit(body.formatted(delaySeconds, sinkConfig), key);
    }

    /** Submits a message that has to be accepted, and returns its ID. */
    String send(long delaySeconds, String sinkConfig) {
        Reply reply = submit(delaySeconds, sinkConfig, null);
        assertEquals(201, reply.status(), () -> reply.body().toString());
        return reply.text("message_id");
    }

    /** What all nodes of this cluster have delivered, in this order. */
    List<Delivery> deliveries() {
        try {
            return Files.readString(sinkFile)
                    .lines()
                    .map(line -> JSON.readValue(line, Delivery.class))
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    List<Delivery> deliveries(String messageId) {
        return deliveries().stream().filter(d -> d.messageId().equals(messageId)).toList();
    }

    /** Ends the process at once, as {@code kill -9} does. */
    void kill() {
        process.destroyForcibly();
        exit(10);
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

    /** Stops the process, which keeps its memory and its connections. */
    void pause() {
        signal("STOP");
    }

    void resume() {
        signal("CONT");
    }

    private void signal(String name) {
        try {
            Process kill = new ProcessBuilder("kill", "-" + name, "" + process.pid()).start();
            assertEquals(0, kill.waitFor());
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Ends the process without waiting for it. */
    void end() {
        if (process != null) {
            process.destroyForcibly();
        }
    }

    /** Sends SIGTERM. */
    void terminate() {
        process.destroy();
    }

    @Override
    public void close() {
        if (process != null) {
            end();
            // This also waits if the test has been interrupted because it took too long.
            process.onExit().orTimeout(10, TimeUnit.SECONDS).join();
            PROCESSES.remove(process);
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

    private static Reply call(HttpRequest.Builder request) {
        HttpResponse<String> response = send(request.build());
        return new Reply(response.statusCode(), JSON.readTree(response.body()));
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
        return call(request);
    }

    Reply submit(String body) {
        return submit(body, null);
    }

    Reply find(String messageId) {
        String path = "/api/v1/messages/" + messageId;
        return call(request(path));
    }

    /** Calls {@code ClusterAdmin.shrink}, and returns the time wheels that are retired. */
    Set<String> shrink(int nodes) {
        HttpResponse<String> response =
                send(HttpRequest.newBuilder(uri(adminPort, "/shrink/" + nodes)).build());
        assertEquals(200, response.statusCode(), response::body);
        return Set.of(response.body().split(","));
    }

    Reply cancel(String messageId) {
        String path = "/api/v1/messages/" + messageId;
        return call(request(path).DELETE());
    }
}
