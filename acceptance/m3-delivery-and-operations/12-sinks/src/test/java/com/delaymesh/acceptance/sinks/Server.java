// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.Sink;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The server in its own process, with a directory for plugins. */
final class Server implements AutoCloseable {
    record Reply(int status, JsonNode body) {}

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:8.12.2").withExposedPorts(6379);
    private static final GenericContainer<?> ETCD =
            new GenericContainer<>("quay.io/coreos/etcd:v3.7.5")
                    .withCreateContainerCmdModifier(command -> command.withEntrypoint("etcd"))
                    .withCommand(
                            "--listen-client-urls=http://0.0.0.0:2379",
                            "--advertise-client-urls=http://127.0.0.1:2379")
                    .withExposedPorts(2379)
                    .waitingFor(Wait.forLogMessage("(?s).*ready to serve client requests.*", 1));

    static {
        Stream.of(REDIS, ETCD).parallel().forEach(GenericContainer::start);
    }

    private static final HttpClient HTTP =
            HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(2))
                    .build();

    /** The classes of the tests, which the server must not see. */
    private static final Path CLASSES = location(Server.class);

    final Map<String, String> settings = new HashMap<>();
    final Path directory;
    private final int port = Ports.free();
    private final int managementPort = Ports.free();
    private Process process;

    Server(Path directory) {
        this.directory = directory;
        settings.put("DELAYMESH_CLUSTER_NAME", "c" + port);
        settings.put("DELAYMESH_NODE_ID", "node");
        settings.put("DELAYMESH_ADVERTISED_HOST", "127.0.0.1");
        settings.put("DELAYMESH_HTTP_PORT", "" + port);
        settings.put("DELAYMESH_MANAGEMENT_PORT", "" + managementPort);
        settings.put("DELAYMESH_GRPC_PORT", "" + Ports.free());
        settings.put("DELAYMESH_ETCD_ENDPOINTS", "http://127.0.0.1:" + ETCD.getMappedPort(2379));
        settings.put("DELAYMESH_REDIS_NODES", "127.0.0.1:" + REDIS.getMappedPort(6379));
    }

    private static Path location(Class<?> type) {
        try {
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        } catch (java.net.URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Adds a plugin with one sink, and an older Jackson than that of the server. */
    void plugin(String name, Class<?> sink) throws IOException {
        Path plugin = Files.createDirectories(directory.resolve("plugins").resolve(name));
        try (OutputStream file = Files.newOutputStream(plugin.resolve("example.jar"));
                JarOutputStream jar = new JarOutputStream(file)) {
            jar.putNextEntry(new JarEntry("META-INF/services/com.delaymesh.spi.Sink"));
            jar.write(sink.getName().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            jar.closeEntry();
            try (Stream<Path> classes = Files.list(CLASSES.resolve("com/example"))) {
                for (Path type : classes.toList()) {
                    jar.putNextEntry(new JarEntry("com/example/" + type.getFileName()));
                    jar.write(Files.readAllBytes(type));
                    jar.closeEntry();
                }
            }
        }
        try (Stream<Path> libraries = Files.list(CLASSES.resolveSibling("plugin-lib"))) {
            // The last two belong to the server, but some plugins bring them by mistake.
            Stream<Path> all =
                    Stream.concat(
                            libraries, Stream.of(location(Sink.class), location(Logger.class)));
            for (Path library : all.toList()) {
                if (Files.isDirectory(library)) {
                    throw new IllegalStateException(library + " is not a JAR");
                }
                Files.copy(library, plugin.resolve(library.getFileName()));
            }
        }
    }

    Server start() throws IOException {
        String classPath =
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx256m",
                        "-cp",
                        Arrays.stream(classPath.split(File.pathSeparator))
                                .filter(entry -> !Path.of(entry).equals(CLASSES))
                                .collect(Collectors.joining(File.pathSeparator)),
                        "com.delaymesh.server.DelayMeshServer");
        builder.environment().keySet().removeIf(name -> name.startsWith("DELAYMESH_"));
        builder.environment().putAll(settings);
        builder.directory(directory.toFile());
        builder.redirectErrorStream(true).redirectOutput(directory.resolve("log").toFile());
        process = builder.start();
        return this;
    }

    Server ready() {
        until(
                40,
                () -> {
                    assertTrue(process.isAlive(), this::log);
                    return ready(managementPort);
                });
        return this;
    }

    private static boolean ready(int port) {
        try {
            return send(HttpRequest.newBuilder(uri(port, "/ready"))).statusCode() == 200;
        } catch (UncheckedIOException e) {
            return false;
        }
    }

    static void until(int seconds, BooleanSupplier condition) {
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, () -> "not within " + seconds + " seconds");
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    String log() {
        try {
            return Files.readString(directory.resolve("log"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Sends SIGTERM, unless the process has ended already, and returns its status. */
    int stop(boolean signal) {
        if (signal) {
            process.destroy();
        }
        try {
            assertTrue(process.waitFor(45, TimeUnit.SECONDS), () -> "still running\n" + log());
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        return process.exitValue();
    }

    private static URI uri(int port, String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private static HttpResponse<String> send(HttpRequest.Builder request) {
        try {
            return HTTP.send(
                    request.timeout(Duration.ofSeconds(12)).build(), BodyHandlers.ofString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private Reply call(HttpRequest.Builder request) {
        HttpResponse<String> response = send(request);
        return new Reply(
                response.statusCode(), JsonMapper.builder().build().readTree(response.body()));
    }

    /** Submits a message that is due in a second. */
    Reply submit(String type, String config, String payload) {
        String body =
                """
                {"delay_seconds": 1, "sink_type": "%s", "sink_config": %s, "payload": "%s"}
                """
                        .formatted(type, config, payload);
        return call(
                HttpRequest.newBuilder(uri(port, "/api/v1/messages"))
                        .header("Content-Type", "application/json")
                        .POST(BodyPublishers.ofString(body)));
    }

    /** Returns a message as it is now. */
    JsonNode find(Reply submitted) {
        assertEquals(201, submitted.status(), () -> submitted.body().toString());
        String path = "/api/v1/messages/" + submitted.body().get("message_id").stringValue();
        return call(HttpRequest.newBuilder(uri(port, path))).body();
    }

    /** Waits until a message has one of the final states, and returns it. */
    JsonNode finished(Reply submitted) {
        JsonNode[] found = {null};
        until(
                20,
                () -> {
                    found[0] = find(submitted);
                    String status = found[0].get("status").stringValue();
                    return status.equals("delivered") || status.equals("failed");
                });
        return found[0];
    }

    @Override
    public void close() {
        if (process != null) {
            process.destroyForcibly().onExit().orTimeout(10, TimeUnit.SECONDS).join();
        }
    }
}
