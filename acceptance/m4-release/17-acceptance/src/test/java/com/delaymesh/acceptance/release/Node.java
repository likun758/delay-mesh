// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** A node in its own process. What it answers is kept, but only a sample of the long lists. */
final class Node implements AutoCloseable {
    record Reply(int status, JsonNode body, HttpHeaders headers) {
        String id() {
            assertEquals(201, status, () -> body.toString());
            return body.get("message_id").stringValue();
        }
    }

    private static final JsonMapper JSON = JsonMapper.shared();
    private static final Path OUTPUT = directory();

    /** The unpacked package. All nodes share it, because they only read it. */
    static final String HOME =
            Objects.requireNonNull(System.getenv("DELAYMESH_ACCEPTANCE_HOME"), "no package");

    /** The answers of all nodes, to look for what they must not contain. */
    static final Queue<String> ANSWERS = new ConcurrentLinkedQueue<>();

    private static final AtomicInteger LONG = new AtomicInteger();

    /** The measurements would only fill the memory with them. */
    static volatile boolean keepsAnswers = true;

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

    final String id;
    final TcpProxy redis;
    final TcpProxy etcd;
    private final Map<String, String> settings = new HashMap<>();
    private final List<String> options = new ArrayList<>();
    private final int httpPort = Services.freePort();
    private final int managementPort = Services.freePort();
    private final Path directory;
    private String home = HOME;
    private Process process;

    Node(String cluster, String id) {
        this.id = id;
        try {
            redis = new TcpProxy(Services.redisPort());
            etcd = new TcpProxy(Services.etcdPort());
            directory = Files.createTempDirectory(OUTPUT, "node");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        settings.put("DELAYMESH_CLUSTER_NAME", cluster);
        settings.put("DELAYMESH_NODE_ID", id);
        settings.put("DELAYMESH_ADVERTISED_HOST", "127.0.0.1");
        settings.put("DELAYMESH_HTTP_PORT", "" + httpPort);
        settings.put("DELAYMESH_MANAGEMENT_PORT", "" + managementPort);
        settings.put("DELAYMESH_GRPC_PORT", "" + Services.freePort());
        settings.put("DELAYMESH_ETCD_ENDPOINTS", "http://127.0.0.1:" + etcd.port());
        settings.put("DELAYMESH_REDIS_NODES", "127.0.0.1:" + redis.port());
    }

    private static Path directory() {
        try {
            URI classes = Node.class.getProtectionDomain().getCodeSource().getLocation().toURI();
            return Path.of(classes).getParent();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Where the nodes write their logs. */
    static Path logs() {
        return OUTPUT;
    }

    static String cluster() {
        return "c" + Long.toString(System.currentTimeMillis(), 36) + CLUSTERS.incrementAndGet();
    }

    Node with(String name, String value) {
        settings.put(name, value);
        return this;
    }

    /** Uses another installation than the unpacked package. */
    Node home(Path value) {
        home = value.toString();
        return this;
    }

    /** Adds an option of the JVM. */
    Node option(String value) {
        options.add(value);
        return this;
    }

    Node start() {
        ProcessBuilder builder = new ProcessBuilder(home + "/bin/delaymesh", "run");
        builder.environment()
                .keySet()
                .removeIf(name ->
                        name.startsWith("DELAYMESH_")
                                || name.startsWith("OTEL_")
                                // The JVM would report it in a line that is not JSON.
                                || name.matches("(JAVA_TOOL|JDK_JAVA)_OPTIONS"));
        builder.environment().putAll(settings);
        builder.environment().put("JAVA_HOME", System.getProperty("java.home"));
        builder.environment().put("JAVA_OPTS", "-Xmx512m " + String.join(" ", options));
        builder.directory(directory.toFile());
        // What the JVM itself reports does not belong to the log.
        builder.redirectError(Redirect.appendTo(directory.resolve("errors").toFile()));
        builder.redirectOutput(Redirect.appendTo(directory.resolve("log").toFile()));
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
                        assertTrue(process.isAlive(), this::output);
                        return readiness() == 200;
                    });
        } catch (AssertionError e) {
            // Nobody else would end it, because the test has not got this node yet.
            close();
            throw e;
        }
        return this;
    }

    private int readiness() {
        try {
            return management("/ready").statusCode();
        } catch (UncheckedIOException e) {
            return 0;
        }
    }

    HttpResponse<String> management(String path) {
        return send(HttpRequest.newBuilder(uri(managementPort, path)));
    }

    URI managementUri(String path) {
        return uri(managementPort, path);
    }

    /** Sends a request to the admin API. The body may be null. */
    Reply admin(String method, String path, String body, String... headers) {
        HttpRequest.Builder request =
                HttpRequest.newBuilder(uri(managementPort, "/admin/v1" + path))
                        .method(
                                method,
                                body == null
                                        ? BodyPublishers.noBody()
                                        : BodyPublishers.ofString(body));
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        if (headers.length > 0) {
            request.headers(headers);
        }
        return reply(send(request));
    }

    static Reply reply(HttpResponse<String> response) {
        String text = response.body();
        return new Reply(
                response.statusCode(),
                text.isEmpty() ? JSON.nullNode() : JSON.readTree(text),
                response.headers());
    }

    /** Reads something that has to be available. */
    JsonNode get(String path) {
        Reply reply = admin("GET", path, null);
        assertEquals(200, reply.status(), () -> path + ": " + reply.body());
        return reply.body();
    }

    private static URI uri(int port, String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(uri(httpPort, path));
    }

    /**
     * On a very busy computer the client has been seen to forget requests with their timeout, so
     * there is a second limit. Without it, a test would not fail but never end.
     */
    static HttpResponse<String> send(HttpRequest.Builder request) {
        Future<HttpResponse<String>> response =
                HTTP.sendAsync(
                        request.timeout(Duration.ofSeconds(12)).build(), BodyHandlers.ofString());
        try {
            HttpResponse<String> answer = response.get(20, TimeUnit.SECONDS);
            // Lists are long, and there are tens of thousands of them.
            if (keepsAnswers
                    && (answer.body().length() < 5_000 || LONG.getAndIncrement() % 50 == 0)) {
                ANSWERS.add(answer.headers().map() + answer.body());
            }
            return answer;
        } catch (ExecutionException e) {
            throw new UncheckedIOException(new IOException(e.getCause()));
        } catch (TimeoutException e) {
            response.cancel(true);
            throw new UncheckedIOException(new IOException(e));
        } catch (InterruptedException e) {
            response.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    static String body(long delaySeconds, String sinkConfig, String payload) {
        return """
        {"delay_seconds": %d, "sink_type": "http", "sink_config": %s, "payload": "%s"}
        """
                .formatted(delaySeconds, sinkConfig, payload);
    }

    Reply submit(String body, String... headers) {
        HttpRequest.Builder request =
                request("/api/v1/messages")
                        .header("Content-Type", "application/json")
                        .POST(BodyPublishers.ofString(body));
        if (headers.length > 0) {
            request.headers(headers);
        }
        return reply(send(request));
    }

    /** Submits a message that has to be accepted, and returns its ID. */
    String send(long delaySeconds, String sinkConfig, String... headers) {
        return submit(body(delaySeconds, sinkConfig, "aGk="), headers).id();
    }

    String status(String messageId) {
        String body = send(request("/api/v1/messages/" + messageId)).body();
        return JSON.readTree(body).get("status").stringValue();
    }

    void cancel(String messageId) {
        assertEquals(200, send(request("/api/v1/messages/" + messageId).DELETE()).statusCode());
    }

    /** Everything that the process has written. */
    String output() {
        return read("log") + read("errors");
    }

    private String read(String file) {
        try {
            return Files.readString(directory.resolve(file));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Returns whether the log contains a text. It may be too long to be read as a whole. */
    boolean writes(String text) {
        try (Stream<String> lines = Files.lines(directory.resolve("log"))) {
            return lines.anyMatch(line -> line.contains(text));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The complete lines of the log. Each of them has to be a JSON object. */
    List<JsonNode> log() {
        String text = read("log");
        return text.substring(0, text.lastIndexOf('\n') + 1).lines().map(Node::parse).toList();
    }

    private static JsonNode parse(String line) {
        try {
            JsonNode entry = JSON.readTree(line);
            assertTrue(entry.isObject(), line);
            return entry;
        } catch (RuntimeException e) {
            throw new AssertionError("not JSON: " + line, e);
        }
    }

    /** The entries for an event. */
    List<JsonNode> log(String event) {
        return log().stream().filter(entry -> event.equals(text(entry, "event"))).toList();
    }

    /** Returns null if there is no such field. */
    static String text(JsonNode entry, String field) {
        JsonNode value = entry.get(field);
        return value == null || value.isNull() ? null : value.asString();
    }

    /** Ends the process at once, as {@code kill -9} does. */
    void kill() {
        process.destroyForcibly();
        exit(10);
    }

    /** Sends SIGTERM, and returns the status with which the process ends. */
    int stop() {
        process.destroy();
        return exit(45);
    }

    int exit(int seconds) {
        try {
            assertTrue(process.waitFor(seconds, TimeUnit.SECONDS), "still running");
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        return process.exitValue();
    }

    @Override
    public void close() {
        if (process != null) {
            process.destroyForcibly();
            // This also waits if the test has been interrupted because it took too long.
            process.onExit().orTimeout(10, TimeUnit.SECONDS).join();
            PROCESSES.remove(process);
        }
        try {
            redis.close();
            etcd.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
