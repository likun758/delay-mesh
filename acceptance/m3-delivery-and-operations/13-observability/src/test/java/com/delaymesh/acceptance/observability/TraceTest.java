// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

/** Checks 4 to 7. */
class TraceTest {
    private static final Set<String> OF_A_DELIVERY =
            Set.of("message_id", "tw_id", "attempt", "sink_type", "result");
    private static final Set<String> ATTRIBUTES =
            Set.of(
                    "message_id",
                    "tw_id",
                    "attempt",
                    "sink_type",
                    "result",
                    "error_code",
                    "http.request.method",
                    "http.route",
                    "http.response.status_code");

    private static String trace() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    private static String parent(String trace, String flags) {
        return "00-" + trace + "-00f067aa0ba902b7-" + flags;
    }

    @Test
    void eachDeliveryHasItsOwnTraceThatIsLinkedToTheSubmission() {
        try (Receiver receiver = new Receiver();
                Collector collector = new Collector();
                Node node =
                        new Node(Node.cluster(), "a")
                                .with("OTEL_EXPORTER_OTLP_ENDPOINT", collector.endpoint())
                                .with("OTEL_TRACES_SAMPLER_ARG", "1")
                                .start()
                                .ready()) {
            String trace = trace();
            String hidden = trace();
            String id =
                    node.send(
                            1,
                            receiver.config("/once"),
                            "traceparent",
                            parent(trace, "01"),
                            "tracestate",
                            "vendor=value");
            // The caller has decided that it is not sampled.
            String other =
                    node.send(1, receiver.config("/ok"), "traceparent", parent(hidden, "00"));
            Waiting.until(60, () -> node.status(id).equals("delivered"));
            Waiting.until(10, () -> node.status(other).equals("delivered"));

            List<Receiver.Request> requests = receiver.of(id);
            assertEquals(2, requests.size());
            Set<String> traces = new HashSet<>(Set.of(trace));
            for (Receiver.Request request : requests) {
                String[] context = request.traceParent().split("-");
                assertTrue(traces.add(context[1]), "not a trace of its own");
                assertTrue(sampled(request.traceParent()), request.traceParent());
                Waiting.until(15, () -> !find(collector, context[1], context[2]).isEmpty());
                Collector.Span span = find(collector, context[1], context[2]).getFirst();
                assertEquals("", span.parentId());
                assertEquals(id, span.attributes().get("message_id"));
                assertEquals(null, request.traceState());
                assertTrue(span.attributes().keySet().containsAll(OF_A_DELIVERY), span::toString);
                assertEquals(1, span.links().size());
                String[] link = span.links().getFirst().split("-");
                assertEquals(trace, link[0]);
                Waiting.until(15, () -> !find(collector, trace, link[1]).isEmpty());
            }
            assertTrue(
                    collector.spans.stream()
                            .anyMatch(span ->
                                    span.traceId().equals(trace)
                                            && span.parentId().equals("00f067aa0ba902b7")
                                            && "/api/v1/messages"
                                                    .equals(span.attributes().get("http.route"))));
            assertTrue(collector.spans.stream().noneMatch(s -> s.traceId().equals(hidden)));
            for (Collector.Span span : collector.spans) {
                assertTrue(
                        ATTRIBUTES.containsAll(span.attributes().keySet()), () -> span.toString());
            }
            assertEquals(0, node.metrics().sum("delaymesh_telemetry_dropped_total"));
        }
    }

    /** Another bit says that the ID of the trace is random. */
    private static boolean sampled(String traceParent) {
        return (Integer.parseInt(traceParent.substring(traceParent.length() - 2), 16) & 1) == 1;
    }

    private static List<Collector.Span> find(Collector collector, String trace, String span) {
        return collector.spans.stream()
                .filter(s -> s.traceId().equals(trace) && s.spanId().equals(span))
                .toList();
    }

    @Test
    void thereIsATraceIdWithoutAnExport() {
        try (Receiver receiver = new Receiver();
                Node node =
                        new Node(Node.cluster(), "a")
                                .with("OTEL_TRACES_SAMPLER_ARG", "0")
                                .start()
                                .ready()) {
            String trace = trace();
            String own = node.send(1, receiver.config("/ok"));
            String given = node.send(1, receiver.config("/ok"), "traceparent", parent(trace, "00"));
            String invalid = node.send(1, receiver.config("/ok"), "traceparent", "00-abc-def-01");
            for (String id : List.of(own, given, invalid)) {
                Waiting.until(10, () -> !log(node, "delivery.succeeded", id).isEmpty());
                String submitted =
                        Node.text(log(node, "message.submitted", id).getFirst(), "trace_id");
                assertTrue(submitted.matches("(?!0{32})[0-9a-f]{32}"), submitted);
                JsonNode delivery = log(node, "delivery.succeeded", id).getFirst();
                assertEquals(submitted, Node.text(delivery, "origin_trace_id"));
                String sent = receiver.of(id).getFirst().traceParent();
                assertEquals(sent.split("-")[1], Node.text(delivery, "trace_id"));
                assertFalse(sampled(sent), sent);
            }
            assertEquals(
                    trace, Node.text(log(node, "message.submitted", given).getFirst(), "trace_id"));
        }
    }

    private static List<JsonNode> log(Node node, String event, String messageId) {
        return node.log(event).stream()
                .filter(entry -> messageId.equals(Node.text(entry, "message_id")))
                .toList();
    }

    @ParameterizedTest
    @ValueSource(strings = {"OTEL_TRACES_SAMPLER_ARG=2", "OTEL_EXPORTER_OTLP_ENDPOINT=nowhere"})
    void aWrongSettingPreventsTheStart(String setting) {
        String[] parts = setting.split("=");
        try (Node node = new Node(Node.cluster(), "a").with(parts[0], parts[1]).start()) {
            assertEquals(1, node.exit(30));
            assertTrue(node.output().contains(parts[0]), node.output());
        }
    }

    @Test
    void theFieldsBelongTogetherWhenManyMessagesAreProcessed() throws InterruptedException {
        try (Receiver receiver = new Receiver();
                Node node = new Node(Node.cluster(), "a").start().ready()) {
            Map<String, String> traces = submit(node, receiver, 1_000);
            Waiting.until(30, () -> node.log("delivery.succeeded").size() == 1_000);
            Map<String, String> deliveries = new HashMap<>();
            receiver.requests.forEach(
                    r -> deliveries.put(r.messageId(), r.traceParent().split("-")[1]));
            for (JsonNode entry : node.log()) {
                String event = Node.text(entry, "event");
                String id = Node.text(entry, "message_id");
                if (event == null || !event.matches("message\\..*|delivery\\..*")) {
                    assertEquals(null, id, entry::toString);
                    continue;
                }
                boolean delivery = event.startsWith("delivery.");
                Map<String, String> expected = delivery ? deliveries : traces;
                assertEquals(expected.get(id), Node.text(entry, "trace_id"), entry::toString);
                if (delivery) {
                    assertEquals(traces.get(id), Node.text(entry, "origin_trace_id"));
                }
            }
            assertEquals(1_000, node.log("message.submitted").size());
            assertEquals(1_000, node.log("message.created").size());
        }
    }

    /** Submits messages that are due in 3 seconds, and returns their traces by their IDs. */
    private static Map<String, String> submit(Node node, Receiver receiver, int count)
            throws InterruptedException {
        Map<String, String> traces = new ConcurrentHashMap<>();
        Semaphore permits = new Semaphore(32);
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                permits.acquire();
                threads.execute(() -> {
                    try {
                        String trace = trace();
                        String context = parent(trace, "01");
                        String config = receiver.config("/ok");
                        traces.put(node.send(3, config, "traceparent", context), trace);
                    } finally {
                        permits.release();
                    }
                });
            }
        }
        assertEquals(count, traces.size());
        return traces;
    }

    @Test
    void aCollectorThatDoesNotAnswerHoldsUpNothing() throws Exception {
        List<Socket> sockets = new CopyOnWriteArrayList<>();
        try (Receiver receiver = new Receiver();
                ServerSocket silent = new ServerSocket(0, 100, InetAddress.getLoopbackAddress());
                Node node =
                        new Node(Node.cluster(), "a")
                                .with(
                                        "OTEL_EXPORTER_OTLP_ENDPOINT",
                                        "http://127.0.0.1:" + silent.getLocalPort())
                                .with("OTEL_TRACES_SAMPLER_ARG", "1")
                                .start()
                                .ready()) {
            Thread.ofVirtual().start(() -> accept(silent, sockets));
            // The first requests also load classes.
            submit(node, receiver, 100);
            Waiting.until(20, () -> node.log("delivery.succeeded").size() == 100);
            Exposition before = node.metrics();
            long begin = System.nanoTime();
            // Their spans are several times as many as the queue takes.
            submit(node, receiver, 4_000);
            // If each request waited for an export, this would take minutes, and nothing be late.
            assertTrue(System.nanoTime() - begin < 30_000_000_000L);
            Waiting.until(20, () -> node.log("delivery.succeeded").size() == 4_100);
            Exposition after = node.metrics();
            String lag = "delaymesh_delivery_lag_seconds";
            double all = after.sum(lag + "_count") - before.sum(lag + "_count");
            double inTime =
                    after.sum(lag + "_bucket", "le", "5.0")
                            - before.sum(lag + "_bucket", "le", "5.0");
            assertEquals(4_000, all);
            // A busy computer needs up to two seconds even without an export. Deliveries that wait
            // for the export, which takes 3 seconds each time, need far more than five.
            assertTrue(inTime >= 0.99 * all, () -> inTime + " of " + all);
            assertFalse(sockets.isEmpty());
            Waiting.until(20, () -> node.metrics().sum("delaymesh_telemetry_dropped_total") > 0);
            long start = System.nanoTime();
            assertEquals(143, node.stop());
            assertTrue(System.nanoTime() - start < 25_000_000_000L);
        } finally {
            for (Socket socket : sockets) {
                socket.close();
            }
        }
    }

    @Test
    void whatCannotBeExportedIsCounted() {
        try (Receiver receiver = new Receiver();
                Node node =
                        new Node(Node.cluster(), "a")
                                .with(
                                        "OTEL_EXPORTER_OTLP_ENDPOINT",
                                        "http://127.0.0.1:" + Services.freePort())
                                .with("OTEL_TRACES_SAMPLER_ARG", "1")
                                .start()
                                .ready()) {
            for (int i = 0; i < 5; i++) {
                node.send(1, receiver.config("/ok"));
            }
            // At least one for each request and one for each delivery, far fewer than fit into the
            // queue.
            Waiting.until(20, () -> node.metrics().sum("delaymesh_telemetry_dropped_total") >= 10);
        }
    }

    private static void accept(ServerSocket server, List<Socket> sockets) {
        try {
            while (true) {
                sockets.add(server.accept());
            }
        } catch (IOException e) {
            // The test has ended.
        }
    }
}
