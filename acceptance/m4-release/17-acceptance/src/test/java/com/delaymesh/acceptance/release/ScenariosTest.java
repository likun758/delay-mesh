// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/** AC-1, AC-2, AC-9 and AC-10, one after the other with the same three nodes. */
@TestMethodOrder(MethodName.class)
class ScenariosTest {
    private static final String ADMIN = "secret-admin-token-0123456789";
    private static final String BUSINESS = "secret-business-token-0123456789";
    private static final String SIGNING_KEY = "secret-signing-key";
    private static final String TOPIC = "secret-topic";
    private static final String[] AS_ADMIN = {"Authorization", "Bearer " + ADMIN};
    private static final long LATE = 1_000;

    private static final List<Node> NODES = new ArrayList<>();

    /** Everything that a node has written, and its last metrics. */
    private static final Map<String, String> WRITTEN = new HashMap<>();

    private static final Random RANDOM = new Random(1);
    private static Receiver receiver;

    @BeforeAll
    static void start() {
        receiver = new Receiver();
        Broker.topic(TOPIC);
        String cluster = Node.cluster();
        for (String id : List.of("a", "b", "c")) {
            Node node =
                    new Node(cluster, id)
                            .with("DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK", "true")
                            .with("DELAYMESH_SINK_HTTP_ALLOWED_HOSTS", "127.0.0.1")
                            .with("DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP", Broker.address())
                            .with("DELAYMESH_SINK_SIGNING_KEY", SIGNING_KEY)
                            .with("DELAYMESH_API_TOKENS", BUSINESS)
                            .with("DELAYMESH_ADMIN_TOKENS", ADMIN)
                            .with("OTEL_EXPORTER_OTLP_ENDPOINT", Collector.endpoint())
                            .with("OTEL_TRACES_SAMPLER_ARG", "1.0");
            NODES.add(node.start());
            node.ready();
        }
        Waiting.until(
                300,
                () ->
                        admin("/cluster")
                                .get("nodes")
                                .valueStream()
                                .allMatch(node -> node.get("leaders").intValue() == 4));
    }

    @AfterAll
    static void stop() {
        NODES.forEach(Node::close);
        receiver.close();
    }

    private static JsonNode admin(String path) {
        Node.Reply reply = NODES.getFirst().admin("GET", path, null, AS_ADMIN);
        assertEquals(200, reply.status(), () -> path + ": " + reply.body());
        return reply.body();
    }

    private static String http(String path) {
        return """
        {"url": "http://127.0.0.1:%d/secret-path%s", "headers": {"X-Key": "secret-header"}}
        """
                .formatted(receiver.port(), path);
    }

    private static String kafka() {
        return """
        {"bootstrap_servers": "%s", "topic": "%s", "key": "secret-record-key"}
        """
                .formatted(Broker.address(), TOPIC);
    }

    /** Contains the same text each time, and bytes that are not a text. */
    private static byte[] payload() {
        byte[] random = new byte[300];
        RANDOM.nextBytes(random);
        byte[] text = "secret-payload".getBytes(UTF_8);
        System.arraycopy(text, 0, random, 0, text.length);
        return random;
    }

    private static Node.Reply submit(
            Node node, String sink, String config, byte[] payload, long due, String... headers) {
        String body =
                """
                {"deliver_at": %d, "sink_type": "%s", "sink_config": %s, "payload": "%s", "business_tag": "release"}
                """
                        .formatted(due, sink, config, Base64.getEncoder().encodeToString(payload));
        String[] all =
                Stream.concat(Stream.of("Authorization", "Bearer " + BUSINESS), Stream.of(headers))
                        .toArray(String[]::new);
        return node.submit(body, all);
    }

    private static String submitHttp(Node node, String path, long due) {
        return submit(node, "http", http(path), payload(), due).id();
    }

    private static JsonNode message(String id) {
        return admin("/messages/" + id).get("message");
    }

    private static String status(String id) {
        return message(id).get("status").stringValue();
    }

    private static void assertPunctual(String id, long due) {
        long late = receiver.of(id).getFirst().time() - due;
        assertTrue(late >= 0 && late <= LATE, () -> id + " is late by " + late + " ms");
    }

    @Test
    void ac01DeliversOverHttpAndKafka() {
        record Sent(String id, String sink, byte[] payload) {}
        List<Sent> sent = new ArrayList<>();
        long due = System.currentTimeMillis() + 40_000;
        for (int i = 0; i < 200; i++) {
            String sink = i % 2 == 0 ? "http" : "kafka";
            String config = i % 2 == 0 ? http("") : kafka();
            byte[] payload = payload();
            Node node = NODES.get(i % 3);
            String[] key = {"Idempotency-Key", "order-" + i};
            String id = submit(node, sink, config, payload, due, key).id();
            sent.add(new Sent(id, sink, payload));
            if (i < 20) {
                Node other = NODES.get((i + 1) % 3);
                Node.Reply again = submit(other, sink, config, payload, due, key);
                assertEquals(200, again.status());
                assertEquals(id, again.body().get("message_id").stringValue());
            }
        }
        assertEquals(200, sent.stream().map(Sent::id).distinct().count());
        for (Sent message : sent.subList(180, 200)) {
            Node.Reply reply =
                    NODES.getFirst().admin("DELETE", "/messages/" + message.id(), null, AS_ADMIN);
            assertEquals(200, reply.status());
        }
        assertTrue(System.currentTimeMillis() < due, "this computer is too slow");
        Waiting.sleep(Math.max(0, due - System.currentTimeMillis()));
        for (Sent message : sent.subList(0, 180)) {
            Waiting.until(30, () -> status(message.id()).equals("delivered"));
        }
        Map<String, List<byte[]>> records = Broker.records(TOPIC);
        for (Sent message : sent) {
            List<byte[]> bodies =
                    message.sink().equals("http")
                            ? receiver.of(message.id()).stream()
                                    .map(Receiver.Request::body)
                                    .toList()
                            : records.getOrDefault(message.id(), List.of());
            boolean cancelled = sent.indexOf(message) >= 180;
            assertEquals(cancelled ? 0 : 1, bodies.size());
            if (cancelled) {
                assertEquals("cancelled", status(message.id()));
                continue;
            }
            assertArrayEquals(message.payload(), bodies.getFirst());
            if (message.sink().equals("http")) {
                assertPunctual(message.id(), due);
                String signature = receiver.of(message.id()).getFirst().signature();
                assertTrue(signature.matches("v1=[0-9a-f]{64}"), signature);
            } else {
                // The records do not tell when they were received.
                JsonNode attempts = admin("/messages/" + message.id()).get("attempts");
                long late = attempts.get(0).get("started_at").longValue() - due;
                assertTrue(late >= 0 && late <= LATE, () -> message + " is late by " + late);
            }
        }
        assertEquals(90, records.size(), "there are other records");
        assertEquals(200, count());
    }

    /** The number of messages in the list. */
    private static long count() {
        long count = 0;
        String cursor = "";
        while (true) {
            JsonNode page = admin("/messages?limit=100" + cursor);
            count += page.get("items").size();
            if (!page.get("has_more").booleanValue()) {
                return count;
            }
            cursor = "&cursor=" + page.get("next_cursor").stringValue();
        }
    }

    @Test
    void ac02ARetrySucceedsWhenTheTargetHasRecovered() {
        String id = submitHttp(NODES.getFirst(), "/recovers", System.currentTimeMillis() + 5_000);
        Waiting.until(60, () -> status(id).equals("delivered"));
        List<Receiver.Request> requests = receiver.of(id);
        assertEquals(List.of(1, 2), requests.stream().map(Receiver.Request::attempt).toList());
        // 30 seconds with a random offset of 20 %, and the time for the delivery itself.
        long pause = requests.get(1).time() - requests.get(0).time();
        assertTrue(pause >= 24_000 && pause <= 36_000 + LATE, () -> "after " + pause + " ms");
    }

    /** Waiting for all retries would take a quarter of an hour, so four of them are left out. */
    @Test
    void ac02AnAdministratorRedeliversWhatHasFailed() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(submitHttp(NODES.get(i % 3), "/broken", System.currentTimeMillis() + 5_000));
        }
        for (String id : ids) {
            Waiting.until(
                    20,
                    () -> {
                        JsonNode message = message(id);
                        return message.get("status").stringValue().equals("pending")
                                && message.get("retry_count").intValue() == 1;
                    });
            String key = Services.redis("--scan", "--pattern", "*:st:" + id).strip();
            assertEquals("0", Services.redis("HSET", key, "retry_count", "5").strip());
        }
        for (String id : ids) {
            Waiting.until(60, () -> status(id).equals("failed"));
            assertEquals(2, receiver.of(id).size());
        }
        receiver.repaired = true;
        String body = "{\"message_ids\": [\"" + String.join("\", \"", ids) + "\"]}";
        Node.Reply reply = NODES.getFirst().admin("POST", "/messages/redeliver", body, AS_ADMIN);
        assertEquals(200, reply.status(), () -> reply.body().toString());
        for (String id : ids) {
            Waiting.until(20, () -> status(id).equals("delivered"));
            assertEquals(3, receiver.of(id).size());
        }
    }

    @Test
    void ac09AMessageIsFollowedByItsTrace() {
        String trace = null;
        String id = null;
        for (int i = 0; trace == null; i++) {
            assertTrue(i < 50, "no message was forwarded");
            String own = "%032x".formatted(0xabc000 + i);
            String parent = "00-" + own + "-00000000000000aa-01";
            long due = System.currentTimeMillis() + 5_000;
            String submitted =
                    submit(NODES.get(1), "http", http(""), payload(), due, "traceparent", parent)
                            .id();
            if (NODES.get(1).log("message.created").stream()
                    .noneMatch(entry -> submitted.equals(Node.text(entry, "message_id")))) {
                trace = own;
                id = submitted;
            }
        }
        String wanted = trace;
        String message = id;
        Waiting.until(20, () -> events(wanted).contains("delivery.succeeded"));
        assertTrue(
                events(wanted)
                        .containsAll(
                                Set.of(
                                        "message.submitted",
                                        "message.created",
                                        "delivery.succeeded")),
                () -> events(wanted).toString());
        assertTrue(found(wanted).map(entry -> Node.text(entry, "node_id")).distinct().count() >= 2);
        assertTrue(
                found(wanted)
                        .allMatch(entry ->
                                message.equals(Node.text(entry, "message_id"))
                                        || Node.text(entry, "message_id") == null));
        Waiting.until(20, () -> !Collector.spans("SpanLink", wanted, message).isEmpty());
        String delivery = Collector.spans("SpanLink", wanted, message).getFirst();
        String links = delivery.substring(delivery.indexOf("SpanLink"));
        assertTrue(links.contains(wanted), delivery);
        assertFalse(delivery.substring(0, delivery.indexOf("SpanLink")).contains(wanted), delivery);
        // The request itself, and what the Leader did for it.
        Waiting.until(20, () -> Collector.spans("Trace ID       : " + wanted).size() >= 2);
    }

    /** The entries of all nodes that belong to a submission. */
    private static Stream<JsonNode> found(String trace) {
        return NODES.stream()
                .flatMap(node -> node.log().stream())
                .filter(entry ->
                        trace.equals(Node.text(entry, "trace_id"))
                                || trace.equals(Node.text(entry, "origin_trace_id")));
    }

    private static Set<String> events(String trace) {
        return found(trace)
                .map(entry -> String.valueOf(Node.text(entry, "event")))
                .collect(Collectors.toSet());
    }

    @Test
    void ac10RefusesTargetsThatAreNotAllowed(@TempDir Path directory) throws IOException {
        Path hosts = Files.writeString(directory.resolve("hosts"), "203.0.113.7 target.test\n");
        try (Node node =
                new Node(Node.cluster(), "alone")
                        .with(
                                "DELAYMESH_SINK_HTTP_ALLOWED_HOSTS",
                                "target.test, 127.0.0.1, 169.254.169.254, 203.0.113.0/24")
                        .with("DELAYMESH_API_TOKENS", BUSINESS)
                        .with("DELAYMESH_ADMIN_TOKENS", ADMIN)
                        .option("-Djdk.net.hosts.file=" + hosts)
                        .option("-Dsun.net.inetaddr.ttl=0")
                        .start()
                        .ready()) {
            for (String url :
                    List.of(
                            "http://169.254.169.254/secret-path",
                            "http://127.0.0.1:" + receiver.port() + "/secret-path",
                            "http://[::1]:" + receiver.port() + "/secret-path",
                            "http://198.51.100.1/secret-path")) {
                Node.Reply reply =
                        submit(
                                node,
                                "http",
                                "{\"url\": \"" + url + "\"}",
                                payload(),
                                System.currentTimeMillis() + 5_000);
                assertEquals(400, reply.status(), url);
                assertEquals(
                        "SINK_TARGET_NOT_ALLOWED", reply.body().get("code").stringValue(), url);
            }
            for (String token : List.of(ADMIN, BUSINESS + "x", "")) {
                HttpRequest.Builder request =
                        node.request("/api/v1/messages/1-1")
                                .header("Authorization", "Bearer " + token);
                assertEquals(401, Node.send(request).statusCode());
            }
            assertEquals(401, Node.send(node.request("/api/v1/messages/1-1")).statusCode());
            assertEquals(401, node.admin("GET", "/cluster", null).status());
            for (String token : List.of(BUSINESS, ADMIN + "x", "")) {
                String[] wrong = {"Authorization", "Bearer " + token};
                assertEquals(401, node.admin("GET", "/cluster", null, wrong).status());
            }
            String config = "{\"url\": \"http://target.test:" + receiver.port() + "/secret-path\"}";
            long due = System.currentTimeMillis() + 3_000;
            String id = submit(node, "http", config, payload(), due).id();
            Files.writeString(hosts, "127.0.0.1 target.test\n");
            Waiting.until(
                    20,
                    () ->
                            node.admin("GET", "/messages/" + id, null, AS_ADMIN)
                                    .body()
                                    .get("message")
                                    .get("status")
                                    .stringValue()
                                    .equals("failed"));
            JsonNode attempts =
                    node.admin("GET", "/messages/" + id, null, AS_ADMIN).body().get("attempts");
            assertEquals(1, attempts.size());
            assertEquals(
                    "SINK_TARGET_NOT_ALLOWED", attempts.get(0).get("error_code").stringValue());
            assertEquals(List.of(), receiver.of(id));
            keepAndStop(node);
        }
    }

    /** Also keeps what it writes while it stops. */
    private static void keepAndStop(Node node) {
        String metrics = node.management("/metrics").body();
        node.stop();
        WRITTEN.put(node.id, node.output() + metrics);
    }

    @Test
    void ac10ZNothingSecretIsShown() {
        for (Node node : NODES) {
            keepAndStop(node);
        }
        assertEquals(Set.of("a", "b", "c", "alone"), WRITTEN.keySet());
        WRITTEN.put("collector", Collector.received());
        WRITTEN.put("answers", String.join("\n", Node.ANSWERS));
        assertNotEquals(0, Collector.spans("message_id").size());
        String encoded =
                Base64.getEncoder()
                        .encodeToString("secret-payload".getBytes(UTF_8))
                        .substring(0, 18);
        WRITTEN.forEach((source, text) ->
                text.lines()
                        .forEach(line ->
                                assertFalse(
                                        line.contains("secret-")
                                                || line.contains(encoded)
                                                || line.contains("target.test")
                                                || line.contains(Broker.address())
                                                || line.contains("127.0.0.1:" + receiver.port()),
                                        () -> source + ": " + line)));
    }
}
