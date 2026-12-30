// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.http.HttpRequest.BodyPublishers;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;

/** Checks 1 and 2 with one node. */
class MetricsTest {
    private static final String SUBMITTED = "delaymesh_messages_submitted_total";
    private static final String DELIVERIES = "delaymesh_deliveries_total";
    private static final String REQUESTS = "delaymesh_http_request_duration_seconds_count";

    @Test
    void everyOperationIsCounted() {
        try (Receiver receiver = new Receiver();
                Node node = new Node(Node.cluster(), "a").start().ready()) {
            Exposition start = node.metrics();
            for (String name : Contract.FROM_THE_START) {
                assertEquals(1, start.find(name).size(), name);
            }
            assertEquals(0, start.sum("delaymesh_telemetry_dropped_total"));
            assertEquals(0, start.sum("delaymesh_reconcile_recovered_total"));
            assertEquals(1, start.sum("delaymesh_controller_elections_total"));
            assertEquals(1, start.sum("delaymesh_etcd_connected"));
            // The first Leader of a new time wheel does not replace anybody.
            assertEquals(0, start.sum("delaymesh_leader_failover_total"));
            assertEquals(0, start.sum("delaymesh_leader_failover_duration_seconds_count"));
            // A node is ready before its time wheels have loaded their messages.
            Waiting.until(
                    20, () -> node.metrics().sum("delaymesh_takeover_load_seconds_count") == 4);
            Waiting.until(
                    20,
                    () -> node.metrics().sum("delaymesh_timewheels", "lifecycle", "active") == 4);
            Waiting.until(
                    20,
                    () -> {
                        var horizons =
                                node.metrics().find("delaymesh_timewheel_load_horizon_seconds");
                        return horizons.size() == 4
                                && horizons.stream().allMatch(h -> h.value() > 1_800);
                    });

            String far = node.send(600, receiver.config("/ok"));
            String key = UUID.randomUUID().toString();
            String good = node.send(1, receiver.config("/ok"), "Idempotency-Key", key);
            String body = Node.body(1, receiver.config("/ok"), "aGk=");
            assertEquals(200, node.submit(body, "Idempotency-Key", key).status());
            assertEquals(400, node.submit(body.replace("\"http\"", "\"none\"")).status());
            assertEquals(400, node.submit("{").status());
            Exposition submitted = node.metrics();
            assertEquals(2, submitted.sum(SUBMITTED, "sink_type", "http", "result", "created"));
            assertEquals(1, submitted.sum(SUBMITTED, "sink_type", "http", "result", "duplicate"));
            assertTrue(submitted.sum(SUBMITTED, "sink_type", "unknown") >= 1);
            assertEquals(0, submitted.sum(SUBMITTED, "sink_type", "none"));
            // The number of pending messages is read once a second.
            Waiting.until(10, () -> node.metrics().sum("delaymesh_pending_messages") == 1);
            Waiting.until(10, () -> node.metrics().sum("delaymesh_timewheel_entries") == 1);
            node.cancel(far);
            Waiting.until(10, () -> node.metrics().sum("delaymesh_pending_messages") == 0);
            Waiting.until(10, () -> node.metrics().sum("delaymesh_timewheel_entries") == 0);

            String slow = node.send(1, receiver.config("/slow"));
            Waiting.until(
                    3,
                    () ->
                            node.metrics().sum("delaymesh_delivery_inflight", "sink_type", "http")
                                    == 1);
            String once = node.send(1, receiver.config("/once"));
            String rejected = node.send(1, receiver.config("/reject"));
            for (String id : List.of(good, slow, once)) {
                Waiting.until(60, () -> node.status(id).equals("delivered"));
            }
            Waiting.until(10, () -> node.status(rejected).equals("failed"));
            Waiting.until(5, () -> node.metrics().sum(DELIVERIES) == 5);

            Exposition end = node.metrics();
            assertEquals(3, end.sum(DELIVERIES, "sink_type", "http", "result", "delivered"));
            assertEquals(1, end.sum(DELIVERIES, "sink_type", "http", "result", "retry"));
            assertEquals(1, end.sum(DELIVERIES, "sink_type", "http", "result", "failed"));
            assertEquals(5, end.sum("delaymesh_delivery_duration_seconds_count"));
            assertTrue(end.sum("delaymesh_delivery_duration_seconds_sum") >= 3);
            // Only the first delivery of each message.
            assertEquals(4, end.sum("delaymesh_delivery_lag_seconds_count"));
            assertEquals(0, end.sum("delaymesh_delivery_inflight"));
            assertEquals(0, end.sum("delaymesh_delivery_waiting"));

            String messages = "/api/v1/messages";
            String one = messages + "/{message_id}";
            assertEquals(5, end.sum(REQUESTS, "route", messages, "status", "201"));
            assertEquals(1, end.sum(REQUESTS, "route", messages, "status", "200"));
            assertEquals(2, end.sum(REQUESTS, "route", messages, "status", "400"));
            assertEquals(1, end.sum(REQUESTS, "route", one, "method", "DELETE", "status", "200"));
            assertTrue(end.sum(REQUESTS, "route", one, "method", "GET", "status", "200") >= 4);
            // Without those to the management port.
            assertEquals(
                    Set.of(messages, one),
                    end.find(REQUESTS).stream()
                            .map(sample -> sample.labels().get("route"))
                            .collect(Collectors.toSet()));
            assertDependencies(end);

            // Everything has appeared, except what needs a second node.
            List<String> problems =
                    Stream.concat(Contract.MODULES.stream(), Contract.SERVER.stream())
                            .filter(each -> !each.name().startsWith("delaymesh_leader_failover_"))
                            .map(contract -> contract.problem(end))
                            .filter(Objects::nonNull)
                            .toList();
            assertEquals(List.of(), problems);
            assertTrue(end.types().keySet().stream().anyMatch(name -> name.startsWith("jvm_")));
            assertTrue(end.types().keySet().stream().anyMatch(name -> name.startsWith("process_")));
        }
    }

    private static void assertDependencies(Exposition metrics) {
        String count = "delaymesh_dependency_requests_total";
        String[][] operations = {
            {"redis", "create"},
            {"redis", "find_state"},
            {"redis", "cancel"},
            {"redis", "claim"},
            {"redis", "complete"},
            {"redis", "reserve"},
            {"etcd", "read_all"},
            {"etcd", "commit"},
            {"etcd", "grant_lease"},
            {"etcd", "keep_alive"}
        };
        for (String[] each : operations) {
            String text = String.join(" ", each);
            assertTrue(
                    metrics.sum(
                                    count,
                                    "dependency",
                                    each[0],
                                    "operation",
                                    each[1],
                                    "result",
                                    "success")
                            > 0,
                    text);
            double timed =
                    metrics.sum(
                            "delaymesh_dependency_request_duration_seconds_count",
                            "dependency",
                            each[0],
                            "operation",
                            each[1]);
            if (each[0].equals("redis")) {
                assertEquals(
                        metrics.sum(count, "dependency", "redis", "operation", each[1]),
                        timed,
                        text);
            } else {
                // Calls in the background can happen between reading the two metrics.
                assertTrue(timed > 0, text);
            }
        }
        assertEquals(0, metrics.sum(count, "result", "failure"));
        // These are not requests of the node.
        assertEquals(List.of(), metrics.find(count, "operation", "type"));
        assertEquals(List.of(), metrics.find(count, "operation", "init"));
    }

    @Test
    void theConnectionToEtcd() {
        try (Node node = new Node(Node.cluster(), "a").start().ready()) {
            node.etcd.refuse(true);
            Waiting.until(15, () -> node.metrics().sum("delaymesh_etcd_connected") == 0);
            Waiting.until(
                    20,
                    () ->
                            node.metrics()
                                            .sum(
                                                    "delaymesh_dependency_requests_total",
                                                    "dependency",
                                                    "etcd",
                                                    "result",
                                                    "failure")
                                    > 0);
            node.etcd.refuse(false);
            Waiting.until(30, () -> node.metrics().sum("delaymesh_etcd_connected") == 1);
        }
    }

    /** Measurements compare a node with and without all this. */
    @Test
    void everythingCanBeSwitchedOff() {
        try (Receiver receiver = new Receiver();
                Node node =
                        new Node(Node.cluster(), "a")
                                .with("MANAGEMENT_METRICS_ENABLE_ALL", "false")
                                .with("LOGGING_LEVEL_ROOT", "OFF")
                                .with("OTEL_TRACES_SAMPLER_ARG", "0")
                                .start()
                                .ready()) {
            String id = node.send(1, receiver.config("/ok"));
            Waiting.until(10, () -> node.status(id).equals("delivered"));
            assertEquals(List.of(), node.metrics().samples());
            assertEquals("", node.output());
        }
    }

    /** The storage works, but knows a later Leader. */
    @Test
    void anOutdatedEpochIsNoFailureOfTheStorage() {
        String cluster = Node.cluster();
        try (Node node = new Node(cluster, "a").start().ready()) {
            Waiting.until(
                    20,
                    () -> node.metrics().sum("delaymesh_timewheels", "lifecycle", "active") == 4);
            Services.raiseEpochs(cluster, 4);
            for (int i = 0; i < 20; i++) {
                assertEquals(
                        503,
                        node.submit(Node.body(1, "{\"url\": \"http://127.0.0.1:1/\"}", "aGk="))
                                .status());
            }
            List<JsonNode> fenced = node.log("timewheel.fenced");
            assertFalse(fenced.isEmpty());
            for (JsonNode entry : fenced) {
                assertEquals("INFO", Node.text(entry, "level"));
                assertTrue(Node.text(entry, "tw_id") != null && entry.has("epoch"));
            }
            assertEquals(
                    0,
                    node.metrics()
                            .sum(
                                    "delaymesh_dependency_requests_total",
                                    "dependency",
                                    "redis",
                                    "result",
                                    "failure"));
            assertEquals(List.of(), node.log("dependency.unavailable"));
        }
    }

    /** Whatever callers send, they cannot create new series. */
    @Test
    @Timeout(300)
    void theNumberOfSeriesDoesNotGrow() throws InterruptedException {
        try (Receiver receiver = new Receiver();
                Node node = new Node(Node.cluster(), "a").start().ready()) {
            for (int i = 0; i < 20; i++) {
                variousRequests(node, receiver, "first" + i);
            }
            Waiting.until(60, () -> node.metrics().sum(DELIVERIES) >= 20);
            Waiting.sleep(6_000);
            long before = series(node);
            try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
                Semaphore permits = new Semaphore(32);
                for (int i = 0; i < 10_000; i++) {
                    permits.acquire();
                    int number = i;
                    threads.execute(() -> {
                        try {
                            if (number % 20 == 0) {
                                variousRequests(node, receiver, "x" + number);
                            } else {
                                submitOwn(node, receiver, "x" + number);
                            }
                        } finally {
                            permits.release();
                        }
                    });
                }
            }
            Waiting.until(60, () -> node.metrics().sum(DELIVERIES) >= 10_020);
            assertEquals(before, series(node), () -> node.management("/metrics").body());
        }
    }

    /** Without those of the JVM, which has more memory pools or threads after a while. */
    private static long series(Node node) {
        return node.metrics().samples().stream()
                .filter(sample -> sample.name().startsWith("delaymesh_"))
                .count();
    }

    private static void submitOwn(Node node, Receiver receiver, String unique) {
        String body =
                Node.body(1, receiver.config("/ok/" + unique), "aGk=")
                        .replace("{\"delay", "{\"business_tag\": \"" + unique + "\", \"delay");
        assertEquals(201, node.submit(body).status());
    }

    private static void variousRequests(Node node, Receiver receiver, String unique) {
        submitOwn(node, receiver, unique);
        String wrong = Node.body(1, receiver.config("/ok"), "aGk=");
        assertEquals(400, node.submit(wrong.replace("\"http\"", "\"" + unique + "\"")).status());
        for (String path :
                List.of("/api/v1/" + unique, "/" + unique, "/api/v1/messages/" + unique)) {
            assertTrue(Node.send(node.request(path)).statusCode() >= 400);
        }
        for (String method : List.of("M" + unique, "PATCH")) {
            var request = node.request("/api/v1/messages").method(method, BodyPublishers.noBody());
            assertTrue(Node.send(request).statusCode() >= 400);
        }
    }
}
