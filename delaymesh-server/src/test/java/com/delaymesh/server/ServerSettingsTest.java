// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.delivery.DeliveryConfig;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ServerSettingsTest {
    private final Map<String, String> settings = TestSettings.required();

    private ServerSettings read() {
        return ServerSettings.read(TestSettings.source(settings));
    }

    private String problem() {
        return assertThrows(IllegalArgumentException.class, this::read).getMessage();
    }

    @Test
    void hasDefaults() {
        ServerSettings server = read();
        assertEquals(8080, server.httpPort());
        assertEquals(8081, server.managementPort());
        assertEquals(9080, server.cluster().grpcPort());
        assertEquals("default", server.cluster().clusterName());
        assertEquals(4, server.cluster().timeWheelsPerNode());
        assertEquals(2_000_000, server.timeWheels().maxEntriesPerNode());
        assertEquals(500_000, server.timeWheels().maxPendingPerWheel());
        assertEquals(new DeliveryConfig(1_000, 200), server.delivery());
        assertEquals(
                Map.of(
                        "mode",
                        "standalone",
                        "nodes",
                        "redis:6379",
                        "status-retention",
                        "604800000"),
                server.redis());
        assertNull(server.logLevel());
        assertFalse(server.access().business().areRequired());
        assertFalse(server.access().admin().areRequired());
        assertEquals(Set.of(), server.access().adminOrigins());
    }

    @Test
    void readsTheSettingsForTelemetry() {
        assertEquals(new TelemetrySettings(null, 0.1, true), read().telemetry());

        settings.put("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318");
        settings.put("OTEL_TRACES_SAMPLER_ARG", "1");
        settings.put("MANAGEMENT_METRICS_ENABLE_ALL", "false");
        assertEquals(
                new TelemetrySettings("http://collector:4318/v1/traces", 1, false),
                read().telemetry());

        settings.put("OTEL_EXPORTER_OTLP_ENDPOINT", "https://[::1]/otlp/");
        settings.put("OTEL_TRACES_SAMPLER_ARG", ".5e-1");
        assertEquals(
                new TelemetrySettings("https://[::1]/otlp/v1/traces", 0.05, false),
                read().telemetry());
    }

    @ParameterizedTest
    @CsvSource({
        "OTEL_EXPORTER_OTLP_ENDPOINT, collector:4318",
        "OTEL_EXPORTER_OTLP_ENDPOINT, grpc://collector:4317",
        "OTEL_EXPORTER_OTLP_ENDPOINT, http://user:s3cret@collector:4318",
        "OTEL_EXPORTER_OTLP_ENDPOINT, http://collector:4318?token=s3cret",
        "OTEL_EXPORTER_OTLP_ENDPOINT, http://collector:4318#s3cret",
        "OTEL_EXPORTER_OTLP_ENDPOINT, http://collector:70000",
        "OTEL_EXPORTER_OTLP_ENDPOINT, http://s3cret not a url",
        "OTEL_TRACES_SAMPLER_ARG, 1.1",
        "OTEL_TRACES_SAMPLER_ARG, -0.1",
        "OTEL_TRACES_SAMPLER_ARG, NaN",
        "OTEL_TRACES_SAMPLER_ARG, s3cret",
        "MANAGEMENT_METRICS_ENABLE_ALL, s3cret"
    })
    void refusesWrongSettingsForTelemetry(String name, String value) {
        settings.put(name, value);
        String problem = problem();

        String shown = name.startsWith("OTEL") ? name : "management.metrics.enable.all";
        assertTrue(problem.contains(shown), problem);
        assertFalse(problem.contains("s3cret"), problem);
    }

    @Test
    void readsEverything() {
        settings.put("DELAYMESH_ETCD_ENDPOINTS", "http://a:1, http://b:2");
        settings.put("DELAYMESH_ETCD_USERNAME", "root");
        settings.put("DELAYMESH_ETCD_PASSWORD", "s3cret");
        settings.put("DELAYMESH_REDIS_MODE", "sentinel");
        settings.put("DELAYMESH_REDIS_NODES", "a:1, b:2");
        settings.put("DELAYMESH_REDIS_SENTINEL_MASTER", "main");
        settings.put("DELAYMESH_REDIS_USERNAME", "user");
        settings.put("DELAYMESH_REDIS_PASSWORD", "s3cret");
        settings.put("DELAYMESH_STATUS_RETENTION", "365d");
        settings.put("DELAYMESH_DELIVERY_MAX_INFLIGHT", "100000");
        settings.put("DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION", "1");
        settings.put("DELAYMESH_LOG_LEVEL", "DEBUG");
        settings.put("DELAYMESH_API_TOKENS", "s3cret-0123456789, s3cret~!9876543210");
        settings.put("DELAYMESH_ADMIN_TOKENS", "s3cret".repeat(42) + "1234");
        settings.put(
                "DELAYMESH_ADMIN_CORS_ORIGINS",
                "https://Console.example:443, http://localhost:5173,http://[::1]:80");
        ServerSettings server = read();
        assertEquals(List.of("http://a:1", "http://b:2"), server.etcd().endpoints());
        assertEquals("s3cret", server.etcd().password());
        assertEquals(
                Map.of(
                        "mode", "sentinel",
                        "nodes", "a:1,b:2",
                        "sentinel-master", "main",
                        "username", "user",
                        "password", "s3cret",
                        "status-retention", "31536000000"),
                server.redis());
        assertEquals(new DeliveryConfig(100_000, 1), server.delivery());
        assertEquals("DEBUG", server.logLevel());
        assertTrue(server.access().business().areRequired());
        assertTrue(server.access().admin().areRequired());
        assertEquals(
                Set.of("https://console.example", "http://localhost:5173", "http://[::1]"),
                server.access().adminOrigins());
        assertFalse(server.access().toString().contains("s3cret"));
        assertFalse(server.toString().contains("s3cret"));
    }

    @Test
    void passwordsAreNotChanged() {
        settings.put("DELAYMESH_ETCD_USERNAME", "root");
        settings.put("DELAYMESH_ETCD_PASSWORD", " a${b ");
        settings.put("DELAYMESH_REDIS_PASSWORD", " ${c:d} ");
        ServerSettings server = read();
        assertEquals(" a${b ", server.etcd().password());
        assertEquals(" ${c:d} ", server.redis().get("password"));
    }

    @Test
    void blankPasswordsAreMissing() {
        settings.put("DELAYMESH_REDIS_PASSWORD", "  ");
        assertFalse(read().redis().containsKey("password"));
        settings.put("DELAYMESH_ETCD_USERNAME", "root");
        settings.put("DELAYMESH_ETCD_PASSWORD", "  ");
        assertTrue(problem().contains("DELAYMESH_ETCD_PASSWORD must be set together"));
    }

    @ParameterizedTest
    @CsvSource({"5s, 5000", "2m, 120000", "1h, 3600000", "1d, 86400000"})
    void readsTheUnitsOfTheRetention(String value, String expected) {
        settings.put("DELAYMESH_STATUS_RETENTION", value);
        assertEquals(expected, read().redis().get("status-retention"));
    }

    @Test
    void reportsAllProblemsAtOnce() {
        settings.remove("DELAYMESH_ETCD_ENDPOINTS");
        settings.put("DELAYMESH_REDIS_NODES", " ");
        settings.put("DELAYMESH_HTTP_PORT", "0");
        String problem = problem();
        assertTrue(problem.contains("DELAYMESH_ETCD_ENDPOINTS is required"), problem);
        assertTrue(problem.contains("DELAYMESH_REDIS_NODES is required"), problem);
        assertTrue(problem.contains("DELAYMESH_HTTP_PORT must be"), problem);
    }

    @ParameterizedTest
    @CsvSource({
        "DELAYMESH_HTTP_PORT, 8081",
        "DELAYMESH_MANAGEMENT_PORT, 65536",
        "DELAYMESH_GRPC_PORT, -77",
        "DELAYMESH_CLUSTER_NAME, Lm42",
        "DELAYMESH_NODE_ID, Lm42/a",
        "DELAYMESH_ADVERTISED_HOST, Lm42 a",
        "DELAYMESH_ETCD_ENDPOINTS, 'http://a:1,https://Lm42:2'",
        "DELAYMESH_ETCD_USERNAME, Lm42",
        "DELAYMESH_REDIS_MODE, Lm42",
        "DELAYMESH_REDIS_NODES, 'Lm42:1,Lm42:2'",
        "DELAYMESH_REDIS_NODES, Lm42@redis:6379",
        "DELAYMESH_REDIS_NODES, Lm42:65536",
        "DELAYMESH_STATUS_RETENTION, 0s",
        "DELAYMESH_STATUS_RETENTION, 366d",
        "DELAYMESH_STATUS_RETENTION, 7w",
        "DELAYMESH_TIMEWHEELS_PER_NODE, 65",
        "DELAYMESH_TIMEWHEEL_MAX_ENTRIES, 0",
        "DELAYMESH_TIMEWHEEL_MAX_PENDING, 99999999999999999999",
        "DELAYMESH_DELIVERY_MAX_INFLIGHT, 0",
        "DELAYMESH_DELIVERY_MAX_INFLIGHT, 100001",
        "DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION, Lm42",
        "DELAYMESH_LOG_LEVEL, Lm42",
        "DELAYMESH_API_TOKENS, Lm42-too-short",
        "DELAYMESH_API_TOKENS, 'Lm42-0123456789ab,'",
        "DELAYMESH_API_TOKENS, ','",
        "DELAYMESH_ADMIN_TOKENS, 'Lm42-0123456789ab,,Lm42-0123456789cd'",
        "DELAYMESH_ADMIN_TOKENS, Lm42 with a space 0123",
        "DELAYMESH_ADMIN_TOKENS, Lm42-0123456789-\u00e9",
        "DELAYMESH_ADMIN_CORS_ORIGINS, *",
        "DELAYMESH_ADMIN_CORS_ORIGINS, 'https://Lm42,*'",
        "DELAYMESH_ADMIN_CORS_ORIGINS, https://*.Lm42",
        "DELAYMESH_ADMIN_CORS_ORIGINS, https://Lm42/",
        "DELAYMESH_ADMIN_CORS_ORIGINS, https://Lm42:0",
        "DELAYMESH_ADMIN_CORS_ORIGINS, https://Lm42:65536",
        "DELAYMESH_ADMIN_CORS_ORIGINS, https://user@Lm42",
        "DELAYMESH_ADMIN_CORS_ORIGINS, ftp://Lm42",
        "DELAYMESH_ADMIN_CORS_ORIGINS, 'https://Lm42,'",
        "DELAYMESH_ADMIN_CORS_ORIGINS, null"
    })
    void namesInvalidSettingsButNotTheirValues(String name, String value) {
        settings.put(name, value);
        String problem = problem();
        assertTrue(problem.contains(name), problem);
        assertFalse(problem.contains("Lm42"), problem);
    }

    @Test
    void tokensHaveAMaximumLength() {
        settings.put("DELAYMESH_API_TOKENS", "x".repeat(256));
        assertTrue(read().access().business().areRequired());
        settings.put("DELAYMESH_API_TOKENS", "x".repeat(257));
        assertTrue(problem().contains("DELAYMESH_API_TOKENS"));
    }

    @Test
    void sinksOnlyGetTheirOwnSettings() {
        settings.put("DELAYMESH_SINK_TEST_MAX_SIZE", "5");
        settings.put("DELAYMESH_SINK_TEST_EMPTY", "");
        settings.put("DELAYMESH_SINK_TEST_", "nameless");
        settings.put("DELAYMESH_SINK_TEST_MORE_X", "6");
        settings.put("DELAYMESH_SINK_OTHER_X", "7");
        SettingsSource source = TestSettings.source(settings);
        List<String> types = List.of("test", "test-more");
        assertEquals(Map.of("max-size", "5"), source.ofSink("test", types));
        assertEquals(Map.of("x", "6"), source.ofSink("test-more", types));
        assertEquals(
                Map.of("max-size", "5", "more-x", "6"), source.ofSink("test", List.of("test")));
    }
}
