// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** Checks 9, 11 and 12. */
class LogTest {
    @Test
    void anOutageOfRedisDoesNotFloodTheLog() throws InterruptedException {
        try (Receiver receiver = new Receiver();
                Node node = new Node(Node.cluster(), "a").start().ready()) {
            for (int i = 0; i < 60; i++) {
                node.send(5 + i, receiver.config("/ok"));
            }
            node.redis.refuse(true);
            int before = node.log().size();
            AtomicBoolean ended = new AtomicBoolean();
            List<Thread> callers =
                    java.util.stream.IntStream.range(0, 8)
                            .mapToObj(i ->
                                    Thread.startVirtualThread(() -> call(node, receiver, ended)))
                            .toList();
            Waiting.sleep(60_000);
            List<JsonNode> during = node.log().stream().skip(before).toList();
            ended.set(true);
            for (Thread caller : callers) {
                caller.join();
            }
            List<JsonNode> visible =
                    during.stream()
                            .filter(entry -> !"DEBUG".equals(Node.text(entry, "level")))
                            .toList();
            assertTrue(visible.size() <= 20, () -> visible.size() + ": " + visible);
            List<JsonNode> unavailable =
                    during.stream()
                            .filter(e -> "dependency.unavailable".equals(Node.text(e, "event")))
                            .toList();
            assertTrue(unavailable.size() >= 3, () -> "" + visible);
            for (JsonNode entry : unavailable) {
                assertEquals("redis", Node.text(entry, "dependency"));
                assertEquals("WARN", Node.text(entry, "level"));
                assertTrue(Node.text(entry, "operation").matches("[a-z_]+"));
            }
            assertTrue(unavailable.getLast().get("suppressed").intValue() > 0);
            assertEquals(0, node.log("dependency.recovered").size());

            node.redis.refuse(false);
            Waiting.until(30, () -> node.log("dependency.recovered").size() == 1);
            Waiting.sleep(3_000);
            assertEquals(1, node.log("dependency.recovered").size());
        }
    }

    private static void call(Node node, Receiver receiver, AtomicBoolean ended) {
        String body = Node.body(1, receiver.config("/ok"), "aGk=");
        while (!ended.get()) {
            try {
                node.submit(body);
            } catch (UncheckedIOException e) {
                // Only the log matters here.
            }
            Waiting.sleep(50);
        }
    }

    /** With all log levels, because an administrator can switch them on. */
    @Test
    void nothingSecretIsShown() {
        String payload = "secret-payload-of-this-test";
        String encoded =
                Base64.getEncoder().encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        try (Receiver receiver = new Receiver();
                Collector collector = new Collector();
                Node node =
                        new Node(Node.cluster(), "a")
                                .with("OTEL_EXPORTER_OTLP_ENDPOINT", collector.endpoint())
                                .with("OTEL_TRACES_SAMPLER_ARG", "1")
                                .with("DELAYMESH_LOG_LEVEL", "DEBUG")
                                .with("DELAYMESH_SINK_SIGNING_KEY", "secret-signing-key")
                                .start()
                                .ready()) {
            for (String path : List.of("/ok/", "/reject/", "/once/")) {
                String config =
                        receiver.config(path + "secret-path?token=secret-token")
                                .replace("}", ", \"headers\": {\"X-Key\": \"secret-header\"}}");
                String id = node.submit(Node.body(1, config, encoded)).id();
                Waiting.until(60, () -> node.status(id).matches("delivered|failed"));
            }
            Waiting.until(
                    15,
                    () ->
                            collector.spans.stream()
                                            .filter(s -> s.attributes().containsKey("attempt"))
                                            .count()
                                    >= 4);
            String metrics = node.management("/metrics").body();
            assertEquals(143, node.stop());
            // Otherwise nothing would be proven. Other libraries log whole commands at this level.
            List<JsonNode> details =
                    node.log().stream()
                            .filter(entry -> "DEBUG".equals(Node.text(entry, "level")))
                            .toList();
            assertFalse(details.isEmpty());
            for (JsonNode entry : details) {
                assertTrue(
                        Node.text(entry, "logger").startsWith("com.delaymesh."), entry::toString);
            }
            for (String secret : List.of("secret-", encoded, "X-Key")) {
                assertFalse(node.output().contains(secret), secret);
                assertFalse(metrics.contains(secret), secret);
                ByteString bytes = ByteString.copyFromUtf8(secret);
                for (ByteString body : collector.bodies) {
                    assertFalse(contains(body, bytes), secret);
                }
            }
        }
    }

    private static boolean contains(ByteString text, ByteString part) {
        return text.toString(StandardCharsets.ISO_8859_1)
                .contains(part.toString(StandardCharsets.ISO_8859_1));
    }

    @Test
    void everyLineIsAnObjectWithTheFixedFields() {
        try (Receiver receiver = new Receiver();
                Node node = new Node(Node.cluster(), "a").start().ready()) {
            String id = node.send(1, receiver.config("/ok"));
            Waiting.until(10, () -> node.status(id).equals("delivered"));
            assertEquals(143, node.stop());
            assertFixedFields(node.log());
            assertEquals(node.output().lines().count(), node.log().size());
            assertTrue(node.output().endsWith("\n"));
        }
    }

    /** Its reason contains the message of an exception, and a stack trace. */
    @Test
    void theReasonOfAFailedStartIsAnObjectToo() {
        try (Node node = new Node(Node.cluster(), "a").with("DELAYMESH_HTTP_PORT", "x").start()) {
            assertEquals(1, node.exit(30));
            assertFixedFields(node.log());
            assertEquals(node.output().lines().count(), node.log().size());
            List<JsonNode> errors =
                    node.log().stream()
                            .filter(entry -> "ERROR".equals(Node.text(entry, "level")))
                            .toList();
            assertTrue(
                    errors.stream()
                            .anyMatch(entry ->
                                    entry.toString().contains("DELAYMESH_HTTP_PORT")
                                            && entry.has("exception")
                                            && Node.text(entry, "exception").contains("\n")),
                    node.output());
        }
    }

    private static void assertFixedFields(List<JsonNode> log) {
        assertFalse(log.isEmpty());
        boolean configured = false;
        for (JsonNode entry : log) {
            String text = entry.toString();
            assertTrue(
                    Node.text(entry, "timestamp")
                            .matches("\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d\\.\\d{3}Z"),
                    text);
            assertTrue(Node.text(entry, "level").matches("INFO|WARN|ERROR"), text);
            assertFalse(Node.text(entry, "logger").isEmpty(), text);
            assertTrue(entry.has("message"), text);
            // From the moment on when it is known, it is always there.
            configured |= entry.has("node_id");
            assertTrue(!configured || "a".equals(Node.text(entry, "node_id")), text);
        }
    }
}
