// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class NodeMetricsTest {
    private static final Tracing TRACING = new Tracing(new TelemetrySettings(null, 0, true));

    @Test
    void showsEverythingInTheFormatOfPrometheus() {
        try (NodeMetrics metrics = new NodeMetrics(true, TRACING)) {
            metrics.modules().submitted("http", "created");
            metrics.requestEnded("/api/v1/messages", "POST", 201, Duration.ofMillis(20));
            String text = metrics.scrape();

            for (String line :
                    List.of(
                            "# TYPE delaymesh_telemetry_dropped_total counter",
                            "delaymesh_telemetry_dropped_total 0.0",
                            "# TYPE delaymesh_http_request_duration_seconds histogram",
                            "delaymesh_messages_submitted_total{result=\"created\",sink_type=\"http\"}"
                                    + " 1.0")) {
                assertTrue(text.contains(line + "\n"), text);
            }
            String bucket =
                    "delaymesh_http_request_duration_seconds_bucket{method=\"POST\","
                            + "route=\"/api/v1/messages\",status=\"201\",le=\"%s\"} %s\n";
            assertTrue(text.contains(bucket.formatted("0.01", "0")), text);
            assertTrue(text.contains(bucket.formatted("0.025", "1")), text);
            assertTrue(text.contains("jvm_threads_live_threads"), text);
            assertTrue(text.contains("process_uptime_seconds"), text);
            assertFalse(text.contains("NaN"), text);
        }
    }

    @Test
    void aFailureDoesNotReachTheRequest() {
        try (NodeMetrics metrics = new NodeMetrics(true, TRACING)) {
            assertDoesNotThrow(() -> metrics.requestEnded("/api/v1/messages", "POST", 201, null));
        }
    }

    @Test
    void showsNothingWhenSwitchedOff() {
        try (NodeMetrics metrics = new NodeMetrics(false, TRACING)) {
            metrics.modules().submitted("http", "created");
            metrics.modules().gauge(Gauge.PENDING_MESSAGES, "1", () -> 1).close();
            metrics.requestEnded("/api/v1/messages", "POST", 201, Duration.ofMillis(20));

            assertEquals("", metrics.scrape());
        }
    }
}
