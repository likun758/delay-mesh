// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m3;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.microsoft.playwright.Locator;
import com.microsoft.playwright.assertions.LocatorAssertions.IsVisibleOptions;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.MethodName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/** The scenarios E1 to E8, one after the other with the same three nodes. */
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
    private static Site site;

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
        site = new Site("/").api(NODES.getFirst().managementUri("/"));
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
        if (site != null) {
            site.close();
        }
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
                {"deliver_at": %d, "sink_type": "%s", "sink_config": %s, "payload": "%s", "business_tag": "m3"}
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
    void e1DeliversOverHttpAndKafka() {
        record Sent(String id, String sink, byte[] payload) {}
        List<Sent> sent = new ArrayList<>();
        long due = System.currentTimeMillis() + 20_000;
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
            JsonNode attempts = admin("/messages/" + message.id()).get("attempts");
            long late = attempts.get(0).get("started_at").longValue() - due;
            assertTrue(late >= 0 && late <= LATE, () -> message + " is late by " + late + " ms");
            if (message.sink().equals("http")) {
                String signature = receiver.of(message.id()).getFirst().signature();
                assertTrue(signature.matches("v1=[0-9a-f]{64}"), signature);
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

    /** Waiting for all retries would take a quarter of an hour, so four of them are left out. */
    @Test
    void e2AnAdministratorRedeliversWhatHasFailed() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(submitHttp(NODES.get(i % 3), "/broken", System.currentTimeMillis() + 2_000));
        }
        for (String id : ids) {
            Waiting.until(
                    10,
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
        try (Console console = signedIn()) {
            console.choose("filter-status", 4);
            console.at("filter-search").click();
            console.showsRows(ids.toArray(String[]::new));
            for (String id : ids) {
                console.at("select-" + id).check();
            }
            console.at("redeliver-selected").click();
            console.at("confirm").click();
            for (String id : ids) {
                assertThat(console.at("result-" + id)).isVisible();
                Waiting.until(20, () -> status(id).equals("delivered"));
                assertEquals(3, receiver.of(id).size());
            }
        }
    }

    private static Console signedIn() {
        Console console = new Console(site).open("/messages");
        console.at("token-input").fill(ADMIN);
        console.at("token-submit").click();
        assertThat(console.page.locator("[data-testid^=message-]").first()).isVisible();
        return console;
    }

    @Test
    void e3AMessageIsFollowedByItsTrace() {
        String trace = null;
        String id = null;
        for (int i = 0; trace == null; i++) {
            assertTrue(i < 50, "no message was forwarded");
            String own = "%032x".formatted(0xabc000 + i);
            String parent = "00-" + own + "-00000000000000aa-01";
            long due = System.currentTimeMillis() + 2_000;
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
    void e4RefusesTargetsThatAreNotAllowed(@TempDir Path directory) throws IOException {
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
                                System.currentTimeMillis() + 2_000);
                assertEquals(400, reply.status(), url);
                assertEquals(
                        "SINK_TARGET_NOT_ALLOWED", reply.body().get("code").stringValue(), url);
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
    void e5AStoppedBrokerOnlyDelaysItsOwnMessages() {
        Broker.stop();
        List<String> waiting = new ArrayList<>();
        Map<String, Long> others = new HashMap<>();
        for (int i = 0; i < 100; i++) {
            long due = System.currentTimeMillis() + 2_000;
            waiting.add(submit(NODES.get(i % 3), "kafka", kafka(), payload(), due).id());
            others.put(submitHttp(NODES.get(i % 3), "", due), due);
        }
        Waiting.until(
                20, () -> others.keySet().stream().noneMatch(id -> receiver.of(id).isEmpty()));
        others.forEach(ScenariosTest::assertPunctual);
        for (String id : waiting) {
            Waiting.until(40, () -> message(id).get("retry_count").intValue() > 0);
        }
        Broker.startAgain();
        for (String id : waiting) {
            Waiting.until(150, () -> status(id).equals("delivered"));
        }
        assertTrue(Broker.records(TOPIC).keySet().containsAll(waiting));
    }

    /**
     * Submits 200 messages per second, which are due 3 seconds later. Returns when all of them have
     * been answered.
     *
     * @param warmUp the JVMs have to compile their code first, which can take longer than a request
     *     may. Then a result may be unknown, and the request is repeated with its key
     */
    private static Map<String, Long> load(int seconds, boolean warmUp) throws InterruptedException {
        int rate = 200;
        int count = rate * seconds;
        Map<String, Long> submitted = new ConcurrentHashMap<>();
        Queue<String> problems = new ConcurrentLinkedQueue<>();
        AtomicInteger repeated = new AtomicInteger();
        List<Thread> writers = new ArrayList<>();
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            Waiting.sleep(Math.max(0, i * 1_000L / rate - (System.nanoTime() - start) / 1_000_000));
            Node node = NODES.get(i % 3);
            byte[] payload = payload();
            String[] key = warmUp ? new String[] {"Idempotency-Key", "warm-" + i} : new String[0];
            writers.add(
                    Thread.startVirtualThread(() -> {
                        long due = System.currentTimeMillis() + 3_000;
                        try {
                            Node.Reply reply = submit(node, "http", http(""), payload, due, key);
                            for (int n = 0; warmUp && reply.status() == 503 && n < 3; n++) {
                                repeated.incrementAndGet();
                                reply = submit(node, "http", http(""), payload, due, key);
                            }
                            if (reply.status() == 201 || warmUp && reply.status() == 200) {
                                submitted.put(reply.body().get("message_id").stringValue(), due);
                            } else {
                                problems.add(reply.toString());
                            }
                        } catch (RuntimeException | AssertionError e) {
                            problems.add(e.toString());
                        }
                    }));
        }
        for (Thread writer : writers) {
            writer.join();
        }
        assertEquals(List.of(), List.copyOf(problems));
        assertEquals(count, submitted.size());
        assertTrue(repeated.get() <= count / 20, () -> repeated + " requests were repeated");
        return submitted;
    }

    @Test
    void e6ObservationDoesNotDisturbMessages() throws InterruptedException {
        load(20, true);
        Collector.kill();
        AtomicBoolean ended = new AtomicBoolean();
        Queue<Integer> answers = new ConcurrentLinkedQueue<>();
        List<Thread> readers = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            Node node = NODES.get(i % 3);
            readers.add(
                    Thread.startVirtualThread(() -> {
                        while (!ended.get()) {
                            answers.add(
                                    node.admin("GET", "/messages?limit=100", null, AS_ADMIN)
                                            .status());
                        }
                    }));
        }
        int seconds = 60;
        Map<String, Long> submitted = load(seconds, false);
        List<Integer> statuses = List.copyOf(answers);
        Waiting.until(
                20, () -> submitted.keySet().stream().noneMatch(id -> receiver.of(id).isEmpty()));
        assertTrue(readers.stream().allMatch(Thread::isAlive), "a query has not returned");
        ended.set(true);
        for (Thread reader : readers) {
            reader.join();
        }
        // Queries that fail or wait would hardly be a load.
        long listed = statuses.stream().filter(status -> status == 200).count();
        assertTrue(
                listed >= 2 * seconds && listed >= statuses.size() * 0.95,
                () -> listed + " of " + statuses.size() + " queries were answered");
        assertTrue(Set.of(200, 503).containsAll(answers), answers::toString);
        List<Long> late =
                submitted.entrySet().stream()
                        .map(entry ->
                                receiver.of(entry.getKey()).getFirst().time() - entry.getValue())
                        .sorted()
                        .toList();
        long most = late.get(late.size() * 99 / 100);
        assertTrue(late.getFirst() >= 0 && most <= LATE, () -> "99 % within " + most + " ms");
        double dropped = 0;
        for (Node node : NODES) {
            dropped +=
                    node.management("/metrics")
                            .body()
                            .lines()
                            .filter(line -> line.startsWith("delaymesh_telemetry_dropped_total"))
                            .mapToDouble(line ->
                                    Double.parseDouble(line.substring(line.lastIndexOf(' '))))
                            .sum();
        }
        assertTrue(dropped > 0, "the collector was still there");
    }

    @Test
    void e7TheConsoleShowsWhatTheApiReturns() {
        // They are at the top of the list, and all others have been delivered by now.
        long due = System.currentTimeMillis() + 3_600_000;
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            ids.add(submitHttp(NODES.get(i % 3), "", due + i));
        }
        ids.add(submit(NODES.getFirst(), "kafka", kafka(), payload(), due + 10).id());
        String cancelled = submitHttp(NODES.getFirst(), "", due + 11);
        assertEquals(
                200,
                NODES.getFirst()
                        .admin("DELETE", "/messages/" + cancelled, null, AS_ADMIN)
                        .status());
        ids.add(cancelled);
        // Each Leader adds its own messages to the list.
        Waiting.until(
                20,
                () -> {
                    String listed = admin("/messages").get("items").toString();
                    return ids.stream().allMatch(listed::contains);
                });
        try (Console console = signedIn()) {
            JsonNode items = admin("/messages").get("items");
            Locator rows = console.page.locator("[data-testid^=message-]");
            assertThat(rows).hasCount(items.size());
            for (int i = 0; i < items.size(); i++) {
                String id = items.get(i).get("message_id").stringValue();
                assertThat(rows.nth(i)).hasAttribute("data-testid", "message-" + id);
                console.showsStatus(console.status(id), items.get(i).get("status").stringValue());
            }

            console.at("nav-timewheels").click();
            JsonNode wheels = admin("/timewheels").get("items");
            assertEquals(12, wheels.size());
            assertEquals(
                    7,
                    wheels.valueStream().mapToInt(wheel -> wheel.get("pending").intValue()).sum());
            showsTimeWheels(console);

            console.at("nav-cluster").click();
            assertThat(console.at("controller"))
                    .hasText(admin("/cluster").get("controller").stringValue());
            for (Node node : NODES) {
                console.showsStatus(console.at("node-" + node.id).getByTestId("status"), "ready");
            }
            Node last = NODES.getLast();
            keepAndStop(last);
            Waiting.until(60, () -> admin("/cluster").get("nodes").size() == 2);
            Waiting.until(
                    60,
                    () ->
                            admin("/timewheels")
                                    .get("items")
                                    .valueStream()
                                    .noneMatch(
                                            wheel -> last.id.equals(Node.text(wheel, "leader"))));
            console.at("nav-timewheels").click();
            console.at("shrink").click();
            assertThat(console.at("shrink-ready-count")).hasText("2");
            console.at("shrink-node-count").fill("2");
            console.at("confirm").click();
            assertThat(console.at("notice")).isVisible(new IsVisibleOptions().setTimeout(20_000));
            Waiting.until(
                    30,
                    () ->
                            admin("/timewheels")
                                            .get("items")
                                            .valueStream()
                                            .filter(wheel ->
                                                    "active".equals(Node.text(wheel, "lifecycle")))
                                            .count()
                                    == 8);
            showsTimeWheels(console);
        }
    }

    /** Compares again if something has changed meanwhile. */
    private static void showsTimeWheels(Console console) {
        for (int i = 0; ; i++) {
            JsonNode wheels = admin("/timewheels").get("items");
            try {
                console.page.reload();
                assertThat(console.page.locator("[data-testid^=timewheel-]"))
                        .hasCount(wheels.size());
                for (JsonNode wheel : wheels) {
                    Locator row = console.at("timewheel-" + Node.text(wheel, "tw_id"));
                    assertThat(row).containsText(Node.text(wheel, "leader"));
                    console.showsStatus(row.getByTestId("status"), Node.text(wheel, "status"));
                    console.showsStatus(
                            row.getByTestId("lifecycle"), Node.text(wheel, "lifecycle"));
                    assertThat(row.getByTestId("pending")).hasText(Node.text(wheel, "pending"));
                }
                return;
            } catch (AssertionError e) {
                if (i == 5 || wheels.equals(admin("/timewheels").get("items"))) {
                    throw e;
                }
            }
        }
    }

    @Test
    void e8NothingSecretIsShown() {
        for (Node node : NODES.subList(0, 2)) {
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
