// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import java.util.List;
import java.util.Set;

/** The metrics of the technical design, section 13.1, and the buckets of the spec, section 6.1. */
record Contract(String name, String type, Set<String> labels, List<Double> buckets) {
    private static final List<Double> LONG = List.of(0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0);

    /** Those that are recorded through {@code DelayMeshMetrics}. */
    static final List<Contract> MODULES =
            List.of(
                    counter("delaymesh_messages_submitted_total", "sink_type", "result"),
                    gauge("delaymesh_pending_messages", "tw_id"),
                    gauge("delaymesh_timewheel_entries", "tw_id"),
                    gauge("delaymesh_timewheel_load_horizon_seconds", "tw_id"),
                    gauge("delaymesh_delivery_waiting", "sink_type"),
                    gauge("delaymesh_delivery_inflight", "sink_type"),
                    counter("delaymesh_deliveries_total", "sink_type", "result"),
                    histogram(
                            "delaymesh_delivery_duration_seconds",
                            List.of(0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0),
                            "sink_type"),
                    histogram(
                            "delaymesh_delivery_lag_seconds",
                            List.of(0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0),
                            "sink_type"),
                    counter("delaymesh_lease_recovered_total"),
                    counter("delaymesh_reconcile_recovered_total"),
                    counter("delaymesh_controller_elections_total"),
                    counter("delaymesh_leader_failover_total", "reason"),
                    histogram("delaymesh_leader_failover_duration_seconds", LONG),
                    histogram("delaymesh_takeover_load_seconds", LONG),
                    gauge("delaymesh_timewheels", "lifecycle"),
                    gauge("delaymesh_etcd_connected"),
                    counter(
                            "delaymesh_dependency_requests_total",
                            "dependency",
                            "operation",
                            "result"),
                    histogram(
                            "delaymesh_dependency_request_duration_seconds",
                            List.of(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5, 1.0, 3.0),
                            "dependency",
                            "operation"));

    /** Those that only a node has. */
    static final List<Contract> SERVER =
            List.of(
                    histogram(
                            "delaymesh_http_request_duration_seconds",
                            List.of(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 3.0, 10.0),
                            "route",
                            "method",
                            "status"),
                    counter("delaymesh_telemetry_dropped_total"));

    /** They have to be there before anything has been counted. */
    static final List<String> FROM_THE_START =
            List.of(
                    "delaymesh_lease_recovered_total",
                    "delaymesh_reconcile_recovered_total",
                    "delaymesh_controller_elections_total");

    private static Contract counter(String name, String... labels) {
        return new Contract(name, "counter", Set.of(labels), List.of());
    }

    private static Contract gauge(String name, String... labels) {
        return new Contract(name, "gauge", Set.of(labels), List.of());
    }

    private static Contract histogram(String name, List<Double> buckets, String... labels) {
        return new Contract(name, "histogram", Set.of(labels), buckets);
    }

    /** Describes what is wrong, or returns null. */
    String problem(Exposition metrics) {
        if (!type.equals(metrics.types().get(name))) {
            return name + " is a " + metrics.types().get(name) + ", not a " + type;
        }
        String sample = buckets.isEmpty() ? name : name + "_count";
        List<Exposition.Sample> found = metrics.find(sample);
        if (found.isEmpty()) {
            return name + " has no values";
        }
        for (Exposition.Sample each : found) {
            if (!each.labels().keySet().equals(labels)) {
                return name + " has the labels " + each.labels();
            }
            if (!Double.isFinite(each.value())) {
                return name + " is " + each.value();
            }
            if (!buckets.isEmpty()) {
                List<Double> limits =
                        metrics.find(name + "_bucket", pairs(each)).stream()
                                .map(bucket -> bucket.labels().get("le"))
                                .filter(limit -> !limit.equals("+Inf"))
                                .map(Double::valueOf)
                                .toList();
                if (!limits.equals(buckets)) {
                    return name + " has the buckets " + limits;
                }
            }
        }
        return null;
    }

    private static String[] pairs(Exposition.Sample sample) {
        return sample.labels().entrySet().stream()
                .flatMap(label -> java.util.stream.Stream.of(label.getKey(), label.getValue()))
                .toArray(String[]::new);
    }
}
