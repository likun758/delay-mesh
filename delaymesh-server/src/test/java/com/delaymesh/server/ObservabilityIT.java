// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static com.delaymesh.server.TestNode.await;
import static com.delaymesh.server.TestNode.field;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.server.RecordedLogs.Entry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Two nodes in one process, which share the SDK of OpenTelemetry. The first one leads all time
 * wheels until they are balanced after 30 seconds, so the second one has to forward everything.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ObservabilityIT {
    private static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";
    private static final String PARENT_ID = "b7ad6b7169203331";

    @RegisterExtension
    static final OpenTelemetryExtension TELEMETRY = OpenTelemetryExtension.create();

    private static RecordedLogs logs;
    private static TestServices services;
    private static TestNode leader;
    private static TestNode other;

    @BeforeAll
    static void start() {
        services = new TestServices();
        leader = new TestNode(services, "observability", "node-1").start();
        logs = new RecordedLogs();
        other = new TestNode(services, "observability", "node-2").start();
    }

    @AfterAll
    static void stop() {
        for (AutoCloseable closeable : new AutoCloseable[] {other, leader, services, logs}) {
            if (closeable != null) {
                assertDoesNotThrow(closeable::close);
            }
        }
    }

    private static String submit(TestNode node, String sinkConfig, Map<String, String> headers) {
        HttpResponse<String> created =
                node.submitWith(
                        """
                        {"delay_seconds": 1, "sink_type": "test", "sink_config": %s}
                        """
                                .formatted(sinkConfig),
                        headers);
        assertEquals(201, created.statusCode(), created.body());
        return field(created, "message_id");
    }

    private static Entry entry(String event, String messageId) {
        List<Entry> found =
                logs.of(event).stream()
                        .filter(entry -> messageId.equals(entry.field("message_id")))
                        .toList();
        assertEquals(1, found.size(), event);
        return found.getFirst();
    }

    private static void awaitEvent(String event, String messageId) {
        await(() ->
                logs.of(event).stream()
                        .anyMatch(entry -> messageId.equals(entry.field("message_id"))));
    }

    private static List<SpanData> trace(String traceId) {
        return TELEMETRY.getSpans().stream()
                .filter(span -> span.getTraceId().equals(traceId))
                .toList();
    }

    private static String attribute(SpanData span, String name) {
        return span.getAttributes().get(AttributeKey.stringKey(name));
    }

    /** Must be the first one, as long as the first node leads everything. */
    @Test
    @Order(1)
    void aTraceCoversBothNodesAndTheDeliveryIsLinkedToIt() {
        String id =
                submit(
                        other,
                        "{\"destination\": \"a\"}",
                        Map.of(
                                "traceparent",
                                "00-" + TRACE_ID + "-" + PARENT_ID + "-01",
                                "tracestate",
                                "vendor=secret"));
        awaitEvent("delivery.succeeded", id);

        await(() -> trace(TRACE_ID).size() == 2);
        SpanData request =
                trace(TRACE_ID).stream()
                        .filter(span -> span.getName().equals("POST /api/v1/messages"))
                        .findFirst()
                        .orElseThrow();
        SpanData forwarded =
                trace(TRACE_ID).stream().filter(span -> span != request).findFirst().orElseThrow();
        assertEquals(PARENT_ID, request.getParentSpanId());
        assertEquals(SpanKind.SERVER, request.getKind());
        assertEquals(3, request.getAttributes().size());
        assertEquals("POST", attribute(request, "http.request.method"));
        assertEquals("/api/v1/messages", attribute(request, "http.route"));
        assertEquals(
                201L,
                request.getAttributes().get(AttributeKey.longKey("http.response.status_code")));
        assertEquals(request.getSpanId(), forwarded.getParentSpanId());
        assertTrue(forwarded.getParentSpanContext().isRemote());
        assertEquals(SpanKind.SERVER, forwarded.getKind());
        assertEquals(id, attribute(forwarded, "message_id"));

        Entry succeeded = entry("delivery.succeeded", id);
        await(() -> trace(succeeded.traceId()).size() == 1);
        SpanData delivery = trace(succeeded.traceId()).getFirst();
        assertNotEquals(TRACE_ID, delivery.getTraceId());
        assertEquals(SpanId.getInvalid(), delivery.getParentSpanId());
        assertEquals(1, delivery.getLinks().size());
        assertEquals(TRACE_ID, delivery.getLinks().getFirst().getSpanContext().getTraceId());
        assertEquals("delivered", attribute(delivery, "result"));
        assertEquals(id, attribute(delivery, "message_id"));

        // It could contain anything, and is neither accepted nor passed on.
        for (SpanData span : List.of(request, forwarded, delivery)) {
            assertTrue(span.getSpanContext().getTraceState().isEmpty());
            assertTrue(span.getParentSpanContext().getTraceState().isEmpty());
        }

        assertEquals(TRACE_ID, entry("message.submitted", id).traceId());
        assertEquals("created", entry("message.submitted", id).field("result"));
        assertEquals(TRACE_ID, entry("message.created", id).traceId());
        assertEquals(TRACE_ID, succeeded.field("origin_trace_id"));
    }

    @Test
    @Order(2)
    void failuresAreLoggedWithTheirReason() {
        String retried = submit(other, "{\"destination\": \"a\", \"fail_times\": 1}", Map.of());
        String failed =
                submit(other, "{\"destination\": \"a\", \"permanent_failure\": true}", Map.of());
        awaitEvent("delivery.retry_scheduled", retried);
        awaitEvent("delivery.failed", failed);

        Entry retry = entry("delivery.retry_scheduled", retried);
        assertEquals("TEST_RETRYABLE", retry.field("error_code"));
        assertTrue(retry.fields().containsKey("next_attempt_at"));
        Entry failure = entry("delivery.failed", failed);
        assertEquals("TEST_PERMANENT", failure.field("error_code"));
        assertFalse(failure.fields().containsKey("next_attempt_at"));
        for (Entry entry : List.of(retry, failure)) {
            assertEquals("WARN", entry.level().toString());
            assertTrue(entry.fields().containsKey("duration_ms"));
        }

        assertEquals(200, leader.cancel("/api/v1/messages/" + retried).statusCode());
        assertEquals("INFO", entry("message.cancelled", retried).level().toString());
    }

    @Test
    @Order(2)
    void nothingIsExportedWithoutAnAddress() {
        assertTrue(
                Thread.getAllStackTraces().keySet().stream()
                        .noneMatch(thread -> thread.getName().equals("dm-server-span-export")));
    }

    /** Neither the nodes nor their metrics are shared, although they are in the same process. */
    @Test
    @Order(3)
    void eachNodeHasItsOwnMetrics() {
        String elections = "delaymesh_controller_elections_total ";
        await(() -> leader.management("/metrics").body().contains(elections + "1.0"));
        String metrics = other.management("/metrics").body();

        assertTrue(metrics.contains(elections + "0.0"), metrics);
        assertTrue(metrics.contains("delaymesh_etcd_connected 1.0"), metrics);
        assertTrue(metrics.contains("delaymesh_telemetry_dropped_total 0.0"), metrics);
        assertTrue(metrics.contains("jvm_memory_used_bytes"), metrics);
        assertFalse(metrics.contains("NaN"), metrics);
        assertEquals(404, other.find("/metrics").statusCode());
    }

    /** At first 4 to 0, so two of the four time wheels are handed over. */
    @Test
    @Order(4)
    void balancingIsLogged() {
        await(() -> logs.of("controller.balanced").size() >= 2);
        // Not only the events of the first Leader, which took over all time wheels in epoch 1.
        await(() -> timeWheels("timewheel.lost", 1).size() >= 2);
        await(() -> timeWheels("timewheel.acquired", 2).size() >= 2);

        Set<Object> balanced = timeWheels("controller.balanced", 2);
        assertEquals(2, balanced.size());
        assertEquals(2, logs.of("controller.balanced").size());
        assertEquals(balanced, timeWheels("controller.assigned", 2));
        assertEquals(balanced, timeWheels("timewheel.lost", 1));
        assertEquals(balanced, timeWheels("timewheel.acquired", 2));
    }

    private static Set<Object> timeWheels(String event, long epoch) {
        return logs.of(event).stream()
                .filter(entry -> entry.field("epoch").equals(epoch))
                .map(entry -> entry.field("tw_id"))
                .collect(Collectors.toSet());
    }

    @Test
    @Order(5)
    void aNodeThatStopsDoesNotEndTheTracingOfTheOthers() {
        other.close();
        String id = submit(leader, "{\"destination\": \"a\"}", Map.of());
        awaitEvent("delivery.succeeded", id);

        for (String traceId :
                Stream.of("message.submitted", "delivery.succeeded")
                        .map(event -> entry(event, id).traceId())
                        .toList()) {
            await(() -> !trace(traceId).isEmpty());
        }
    }
}
