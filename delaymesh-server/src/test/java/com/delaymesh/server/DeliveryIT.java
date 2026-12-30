// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static com.delaymesh.server.TestNode.await;
import static com.delaymesh.server.TestNode.field;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Messages are delivered by nodes that are processes of their own, so that they can be killed. */
class DeliveryIT {
    private static TestServices services;

    @TempDir private Path directory;
    private final List<Process> processes = new ArrayList<>();

    @BeforeAll
    static void start() {
        services = new TestServices();
    }

    @AfterAll
    static void stop() {
        services.close();
    }

    @AfterEach
    void killProcesses() throws InterruptedException {
        for (Process process : processes) {
            process.destroyForcibly().waitFor();
        }
    }

    /** Starts a process with the settings of a node, and waits until it is ready. */
    private Process run(TestNode node) throws IOException {
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Ddelaymesh.test.sink.file=" + deliveries(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        DelayMeshServer.class.getName());
        builder.environment().putAll(node.settings);
        File log = log(node);
        builder.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log));
        Process process = builder.start();
        processes.add(process);
        await(() -> isReady(node));
        assertTrue(process.isAlive(), "has ended, see " + log);
        return process;
    }

    private static File log(TestNode node) {
        String cluster = node.settings.get("DELAYMESH_CLUSTER_NAME");
        String id = node.settings.get("DELAYMESH_NODE_ID");
        return new File("target", "delivery-it-" + cluster + "-" + id + ".log");
    }

    private static boolean isReady(TestNode node) {
        try {
            return node.management("/ready").statusCode() == 200;
        } catch (IllegalStateException e) {
            // The port is not open yet.
            return false;
        }
    }

    private Path deliveries() {
        return directory.resolve("deliveries.jsonl");
    }

    /** Returns the attempts that have ended, in this order. */
    private List<Integer> attempts() {
        try {
            return Files.exists(deliveries())
                    ? Files.readAllLines(deliveries()).stream()
                            .map(line -> JsonMapper.shared().readTree(line))
                            .map((JsonNode delivery) -> delivery.get("attempt").asInt())
                            .toList()
                    : List.of();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Submits a message that is due in a second. Returns its path. */
    private static String submit(TestNode node, Duration response) {
        String body =
                """
                {"delay_seconds": 1, "sink_type": "test",
                 "sink_config": {"destination": "a", "response_millis": %d}}
                """
                        .formatted(response.toMillis());
        HttpResponse<String> created = node.submit(body, null);
        assertEquals(201, created.statusCode(), created.body());
        return created.headers().firstValue("Location").orElseThrow();
    }

    private static void awaitStatus(TestNode node, String path, String status) {
        await(() -> field(node.find(path), "status").equals(status));
    }

    @Test
    void finishesItsDeliveriesBeforeItStops() throws Exception {
        TestNode node = new TestNode(services, "delivery-stop", "node-1");
        Process process = run(node);
        String path = submit(node, Duration.ofSeconds(5));
        awaitStatus(node, path, "delivering");
        process.destroy();
        assertTrue(process.waitFor(60, TimeUnit.SECONDS));

        assertEquals(List.of(1), attempts());
        run(node);
        assertEquals("delivered", field(node.find(path), "status"));
    }

    /** The slow delivery ends where it has begun, and nobody waits for it or repeats it. */
    @Test
    void handsOverItsTimeWheelsBeforeItStops() throws Exception {
        TestNode first = new TestNode(services, "delivery-handover", "node-1");
        TestNode second = new TestNode(services, "delivery-handover", "node-2");
        Files.deleteIfExists(log(first).toPath());
        Process process = run(first);
        run(second);
        String slow = submit(first, Duration.ofSeconds(20));
        awaitStatus(second, slow, "delivering");
        process.destroy();
        // The other node also accepts new messages for the time wheels that it has taken over.
        await(() -> second.submit(TestNode.BODY, null).statusCode() == 201);
        String fast = submit(second, Duration.ZERO);
        awaitStatus(second, fast, "delivered");
        assertTrue(process.waitFor(60, TimeUnit.SECONDS));

        assertEquals("delivered", field(second.find(slow), "status"));
        assertEquals(List.of(1, 1), attempts());
        String log = Files.readString(log(first).toPath());
        assertTrue(log.contains("The time wheels are handed over"), log);
        assertFalse(log.contains("\"level\":\"ERROR\""), log);
    }

    @Test
    void deliversAMessageAgainAfterACrash() throws Exception {
        TestNode node = new TestNode(services, "delivery-crash", "node-1");
        Process process = run(node);
        String path = submit(node, Duration.ofSeconds(5));
        awaitStatus(node, path, "delivering");
        process.destroyForcibly().waitFor();

        assertEquals(List.of(), attempts());
        run(node);
        awaitStatus(node, path, "delivered");
        assertEquals(List.of(2), attempts());
        assertEquals("0", field(node.find(path), "retry_count"));
    }
}
