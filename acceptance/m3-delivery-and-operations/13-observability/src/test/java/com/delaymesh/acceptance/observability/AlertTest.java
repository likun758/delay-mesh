// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Check 10: the alerts and the dashboard, with the tools of Prometheus. */
class AlertTest {
    private static final Path DIRECTORY = root().resolve("observability");
    private static final Path ALERTS = DIRECTORY.resolve("prometheus/alerts.yml");
    private static final Path DASHBOARD = DIRECTORY.resolve("grafana/delaymesh.json");
    private static final Pattern METRIC = Pattern.compile("\\bdelaymesh_[a-z_]+");

    private static final List<String> NAMES =
            List.of(
                    "DelayMeshDeliveryLate",
                    "DelayMeshLoadingBehind",
                    "DelayMeshTimeWheelNearlyFull",
                    "DelayMeshDeliveriesFailing",
                    "DelayMeshEtcdDisconnected",
                    "DelayMeshFrequentFailovers",
                    "DelayMeshRedisUnavailable");

    private static final GenericContainer<?> PROMETHEUS =
            new GenericContainer<>("prom/prometheus:v3.5.0")
                    .withCreateContainerCmdModifier(
                            command -> command.withEntrypoint("sleep").withCmd("600"));

    /** A series is given as name, labels, and the notation of promtool for its values. */
    record Case(String name, String alert, int minutes, boolean fires, List<String> series) {
        @Override
        public String toString() {
            return name;
        }
    }

    private static final List<String> SHOWN =
            List.of(
                    "delaymesh_messages_submitted_total",
                    "delaymesh_deliveries_total",
                    "delaymesh_delivery_lag_seconds",
                    "delaymesh_delivery_duration_seconds",
                    "delaymesh_delivery_waiting",
                    "delaymesh_delivery_inflight",
                    "delaymesh_pending_messages",
                    "delaymesh_timewheel_load_horizon_seconds",
                    "delaymesh_leader_failover_total",
                    "delaymesh_dependency_requests_total",
                    "delaymesh_http_request_duration_seconds");

    private static Path root() {
        Path directory = Path.of("").toAbsolutePath();
        while (!Files.exists(directory.resolve("loop.yaml"))) {
            directory = directory.getParent();
        }
        return directory;
    }

    @BeforeAll
    static void start() {
        PROMETHEUS.start();
        PROMETHEUS.copyFileToContainer(MountableFile.forHostPath(ALERTS), "/tmp/alerts.yml");
    }

    @AfterAll
    static void stop() {
        PROMETHEUS.stop();
    }

    private static void promtool(String... arguments) throws Exception {
        String[] command =
                Stream.concat(Stream.of("promtool"), Stream.of(arguments)).toArray(String[]::new);
        ExecResult result = PROMETHEUS.execInContainer(command);
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    @Test
    void theRulesAreValid() throws Exception {
        promtool("check", "rules", "/tmp/alerts.yml");
        String rules = Files.readString(ALERTS);
        Matcher names = Pattern.compile("(?m)^\\s*-?\\s*alert:\\s*\"?(\\w+)").matcher(rules);
        assertEquals(
                new TreeSet<>(NAMES),
                names.results().map(match -> match.group(1)).collect(Collectors.toSet()));
        for (String field : List.of("severity:", "summary:")) {
            assertEquals(NAMES.size(), rules.split(field, -1).length - 1, field);
        }
    }

    @Test
    void theReadmeExplainsEachAlert() throws IOException {
        String text = Files.readString(DASHBOARD.resolve("../../README.md").normalize());
        for (String name : NAMES) {
            assertTrue(text.contains(name), name);
        }
    }

    @Test
    void onlyKnownMetricsAreUsed() throws IOException {
        assertKnown(Files.readString(ALERTS));
        assertKnown(Files.readString(DASHBOARD));
    }

    private static void assertKnown(String text) {
        Set<String> known =
                Stream.concat(Contract.MODULES.stream(), Contract.SERVER.stream())
                        .flatMap(contract ->
                                contract.buckets().isEmpty()
                                        ? Stream.of(contract.name())
                                        : Stream.of("_bucket", "_sum", "_count")
                                                .map(suffix -> contract.name() + suffix))
                        .collect(Collectors.toSet());
        Set<String> used =
                METRIC.matcher(text).results().map(m -> m.group()).collect(Collectors.toSet());
        assertFalse(used.isEmpty());
        used.removeAll(known);
        assertEquals(Set.of(), used);
    }

    @Test
    void theDashboardHasPanelsWithQueries() throws Exception {
        JsonNode dashboard = JsonMapper.shared().readTree(Files.readString(DASHBOARD));
        List<String> queries =
                dashboard.findValues("expr").stream().map(JsonNode::stringValue).toList();
        for (String metric : SHOWN) {
            assertTrue(queries.stream().anyMatch(query -> query.contains(metric)), metric);
        }
        assertTrue(
                dashboard.path("templating").path("list").findValues("type").stream()
                        .anyMatch(type -> type.stringValue().equals("datasource")));
        for (String query : queries) {
            // Those of Grafana are replaced before Prometheus sees them.
            String complete =
                    query.replaceAll("\\$__\\w+|\\$\\{__\\w+}", "5m").replaceAll("\\$\\w+", "x");
            promtool("promql", "--experimental", "format", complete);
        }
    }

    private static Case fires(String name, String alert, int minutes, String... series) {
        return new Case(name + " fires", alert, minutes, true, List.of(series));
    }

    private static Case quiet(String name, String alert, int minutes, String... series) {
        return new Case(name + " does not fire", alert, minutes, false, List.of(series));
    }

    /** The values of the histogram for 100 deliveries every 30 seconds. */
    private static String[] lag(int within1, int within5, int within10) {
        String name = "delaymesh_delivery_lag_seconds_bucket{sink_type=\"http\",le=\"%s\"}";
        return new String[] {
            name.formatted("1.0") + " 0+" + within1 + "x60",
            name.formatted("5.0") + " 0+" + within5 + "x60",
            name.formatted("10.0") + " 0+" + within10 + "x60",
            name.formatted("+Inf") + " 0+100x60"
        };
    }

    private static String deliveries(String result, int count) {
        return "delaymesh_deliveries_total{sink_type=\"http\",result=\"%s\"} 0+%dx60"
                .formatted(result, count);
    }

    private static String failovers(String node, String reason, String values) {
        return "delaymesh_leader_failover_total{instance=\"%s\",reason=\"%s\"} %s"
                .formatted(node, reason, values);
    }

    private static String dependency(String name, String result, int count) {
        return ("delaymesh_dependency_requests_total{dependency=\"%s\",operation=\"claim\","
                        + "result=\"%s\"} 0+%dx60")
                .formatted(name, result, count);
    }

    static Stream<Case> cases() {
        String horizon = "delaymesh_timewheel_load_horizon_seconds{tw_id=\"1\"} ";
        String pending = "delaymesh_pending_messages{tw_id=\"1\"} ";
        String etcd = "delaymesh_etcd_connected{instance=\"a\"} ";
        return Stream.of(
                fires("2 % after 5 s", "DelayMeshDeliveryLate", 20, lag(90, 98, 100)),
                quiet(
                        "0.5 % after 5 s",
                        "DelayMeshDeliveryLate",
                        20,
                        lag(90, 99, 100)[0],
                        lag(0, 0, 0)[1].replace("0+0x", "0+199x"),
                        lag(0, 0, 0)[2].replace("0+0x", "0+200x"),
                        lag(0, 0, 0)[3].replace("0+100x", "0+200x")),
                quiet("nothing delivered", "DelayMeshDeliveryLate", 20, lag(0, 0, 0)[0]),
                fires("1,700 s loaded", "DelayMeshLoadingBehind", 7, horizon + "1700x60"),
                quiet("for 4 minutes", "DelayMeshLoadingBehind", 4, horizon + "1700x60"),
                quiet("1,900 s loaded", "DelayMeshLoadingBehind", 20, horizon + "1900x60"),
                fires("401,000", "DelayMeshTimeWheelNearlyFull", 12, pending + "401000x60"),
                quiet("for 9 minutes", "DelayMeshTimeWheelNearlyFull", 9, pending + "401000x60"),
                quiet("399,000", "DelayMeshTimeWheelNearlyFull", 20, pending + "399000x60"),
                fires(
                        "7 % failed",
                        "DelayMeshDeliveriesFailing",
                        20,
                        deliveries("delivered", 93),
                        deliveries("failed", 7)),
                fires(
                        "7 % failed, many retries",
                        "DelayMeshDeliveriesFailing",
                        20,
                        deliveries("delivered", 93),
                        deliveries("failed", 7),
                        deliveries("retry", 900)),
                fires(
                        "everything failed",
                        "DelayMeshDeliveriesFailing",
                        20,
                        deliveries("failed", 7)),
                quiet(
                        "4 % failed",
                        "DelayMeshDeliveriesFailing",
                        20,
                        deliveries("delivered", 96),
                        deliveries("failed", 4)),
                quiet(
                        "only retries",
                        "DelayMeshDeliveriesFailing",
                        20,
                        deliveries("delivered", 10),
                        deliveries("retry", 90)),
                fires("disconnected", "DelayMeshEtcdDisconnected", 3, etcd + "0x60"),
                quiet("for 30 s", "DelayMeshEtcdDisconnected", 3, etcd + "1x4 0x60"),
                quiet("connected", "DelayMeshEtcdDisconnected", 20, etcd + "1x60"),
                fires(
                        "8 failovers of two nodes",
                        "DelayMeshFrequentFailovers",
                        12,
                        failovers("a", "failover", "0x8 4x60"),
                        failovers("b", "failover", "0x10 4x60")),
                quiet(
                        "4 failovers",
                        "DelayMeshFrequentFailovers",
                        12,
                        failovers("a", "failover", "0x8 4x60")),
                quiet(
                        "20 planned",
                        "DelayMeshFrequentFailovers",
                        12,
                        failovers("a", "planned", "0x8 20x60")),
                quiet(
                        "8 an hour ago",
                        "DelayMeshFrequentFailovers",
                        60,
                        failovers("a", "failover", "0x8 8x120")),
                fires(
                        "60 % of Redis",
                        "DelayMeshRedisUnavailable",
                        20,
                        dependency("redis", "success", 40),
                        dependency("redis", "failure", 60)),
                fires(
                        "all of Redis",
                        "DelayMeshRedisUnavailable",
                        20,
                        dependency("redis", "failure", 60)),
                quiet(
                        "40 % of Redis",
                        "DelayMeshRedisUnavailable",
                        20,
                        dependency("redis", "success", 60),
                        dependency("redis", "failure", 40)),
                quiet(
                        "only ETCD",
                        "DelayMeshRedisUnavailable",
                        20,
                        dependency("redis", "success", 40),
                        dependency("etcd", "failure", 900)));
    }

    /** It is queried like a metric, so that its other labels and texts can be chosen freely. */
    @ParameterizedTest
    @MethodSource("cases")
    void theAlert(Case test) throws Exception {
        StringBuilder file =
                new StringBuilder(
                        """
                        rule_files: [/tmp/alerts.yml]
                        evaluation_interval: 30s
                        tests:
                          - interval: 30s
                            input_series:
                        """);
        for (String series : test.series()) {
            int end = series.indexOf("} ") + 1;
            file.append("      - series: '").append(series, 0, end).append("'\n");
            file.append("        values: '").append(series.substring(end + 1)).append("'\n");
        }
        file.append("    promql_expr_test:\n");
        for (String alert : NAMES) {
            String query = "count(ALERTS{alertname=\"%s\",alertstate=\"firing\"}) > bool 0";
            file.append("      - expr: '")
                    .append(query.formatted(alert))
                    .append(" or vector(0)'\n        eval_time: ")
                    .append(test.minutes())
                    .append("m\n        exp_samples: [{labels: '{}', value: ")
                    .append(test.fires() && alert.equals(test.alert()) ? 1 : 0)
                    .append("}]\n");
        }
        String path = "/tmp/" + Integer.toHexString(test.name().hashCode()) + ".yml";
        PROMETHEUS.copyFileToContainer(
                org.testcontainers.images.builder.Transferable.of(file.toString()), path);
        promtool("test", "rules", path);
    }
}
