// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.observability.DelayMeshMetrics.Registration;
import com.delaymesh.observability.MicrometerMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Check 1, for each method of the interface that all modules use. */
class RegistryTest {
    private final PrometheusMeterRegistry registry =
            new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final DelayMeshMetrics metrics = new MicrometerMetrics(registry);

    private Exposition scrape() {
        return Exposition.parse(registry.scrape());
    }

    @Test
    void namesTypesLabelsAndBuckets() {
        metrics.submitted("http", "created");
        metrics.deliveryStarted("http", Duration.ofMillis(300));
        metrics.deliveryFinished("http", "delivered", Duration.ofMillis(20));
        metrics.leaseRecovered(2);
        metrics.reconcileRecovered(3);
        metrics.controllerElected();
        metrics.leaderSwitched("failover", Duration.ofSeconds(4));
        metrics.takeoverLoaded(Duration.ofMillis(200));
        metrics.dependencyCalled("redis", "find_state", "success", Duration.ofMillis(2));
        for (Gauge gauge : Gauge.values()) {
            metrics.gauge(gauge, gauge == Gauge.ETCD_CONNECTED ? "" : "x", () -> 7);
        }
        Exposition found = scrape();
        List<String> problems =
                Contract.MODULES.stream()
                        .map(contract -> contract.problem(found))
                        .filter(Objects::nonNull)
                        .toList();
        assertEquals(List.of(), problems);

        assertEquals(1, found.sum("delaymesh_messages_submitted_total", "result", "created"));
        assertEquals(1, found.sum("delaymesh_deliveries_total", "result", "delivered"));
        assertEquals(2, found.sum("delaymesh_lease_recovered_total"));
        assertEquals(3, found.sum("delaymesh_reconcile_recovered_total"));
        assertEquals(1, found.sum("delaymesh_controller_elections_total"));
        assertEquals(1, found.sum("delaymesh_leader_failover_total", "reason", "failover"));
        assertEquals(0.3, found.sum("delaymesh_delivery_lag_seconds_sum"), 0.001);
        assertEquals(0.02, found.sum("delaymesh_delivery_duration_seconds_sum"), 0.001);
        assertEquals(4, found.sum("delaymesh_leader_failover_duration_seconds_sum"), 0.001);
        assertEquals(0.2, found.sum("delaymesh_takeover_load_seconds_sum"), 0.001);
        assertEquals(0.002, found.sum("delaymesh_dependency_request_duration_seconds_sum"), 0.0001);
        assertEquals(
                1,
                found.sum(
                        "delaymesh_dependency_requests_total",
                        "dependency",
                        "redis",
                        "operation",
                        "find_state",
                        "result",
                        "success"));
        // Each gauge has its own name: none of them may be mixed up.
        Map<String, String> gauges =
                Map.of(
                        "delaymesh_pending_messages", "tw_id",
                        "delaymesh_timewheel_entries", "tw_id",
                        "delaymesh_timewheel_load_horizon_seconds", "tw_id",
                        "delaymesh_delivery_waiting", "sink_type",
                        "delaymesh_delivery_inflight", "sink_type",
                        "delaymesh_timewheels", "lifecycle");
        gauges.forEach((name, label) -> assertEquals(7, found.sum(name, label, "x"), name));
        assertEquals(7, found.sum("delaymesh_etcd_connected"));
    }

    /** Otherwise, the first increase would not be seen by a query. */
    @Test
    void countersStartAtZero() {
        Exposition found = scrape();
        for (String name : Contract.FROM_THE_START) {
            assertEquals(1, found.find(name).size(), name);
            assertEquals(0, found.sum(name), name);
        }
        for (String reason : List.of("failover", "planned")) {
            String name = "delaymesh_leader_failover_total";
            assertEquals(1, found.find(name, "reason", reason).size(), reason);
            assertEquals(0, found.sum(name), reason);
        }
    }

    @Test
    void eachGaugeHasItsOwnValue() {
        long value = 1;
        for (Gauge gauge : Gauge.values()) {
            long own = value++;
            metrics.gauge(gauge, gauge == Gauge.ETCD_CONNECTED ? "" : "x", () -> own);
        }
        Exposition found = scrape();
        assertEquals(1, found.sum("delaymesh_pending_messages"));
        assertEquals(2, found.sum("delaymesh_timewheel_entries"));
        assertEquals(3, found.sum("delaymesh_timewheel_load_horizon_seconds"));
        assertEquals(4, found.sum("delaymesh_delivery_waiting"));
        assertEquals(5, found.sum("delaymesh_delivery_inflight"));
        assertEquals(6, found.sum("delaymesh_timewheels"));
        assertEquals(7, found.sum("delaymesh_etcd_connected"));
    }

    /** Micrometer only keeps a weak reference to what a gauge reads. */
    @Test
    void aGaugeSurvivesTheGarbageCollection() {
        AtomicLong value = new AtomicLong(5);
        metrics.gauge(Gauge.PENDING_MESSAGES, "1", value::get);
        WeakReference<Object> collected = new WeakReference<>(new Object());
        Waiting.until(
                20,
                () -> {
                    System.gc();
                    return collected.get() == null;
                });
        value.set(6);
        assertEquals(6, scrape().sum("delaymesh_pending_messages", "tw_id", "1"));
    }

    /** A time wheel can come back while its former registration is still being closed. */
    @Test
    void aClosedGaugeDisappearsAndDoesNotTakeTheNextOneWithIt() {
        Registration first = metrics.gauge(Gauge.PENDING_MESSAGES, "1", () -> 1);
        metrics.gauge(Gauge.PENDING_MESSAGES, "2", () -> 2);
        first.close();
        assertEquals(List.of(), scrape().find("delaymesh_pending_messages", "tw_id", "1"));
        assertEquals(2, scrape().sum("delaymesh_pending_messages"));

        metrics.gauge(Gauge.PENDING_MESSAGES, "1", () -> 3);
        first.close();
        assertEquals(3, scrape().sum("delaymesh_pending_messages", "tw_id", "1"));
    }

    @Test
    void aNewGaugeReplacesTheOneThatIsStillOpen() {
        Registration first = metrics.gauge(Gauge.TIMEWHEEL_ENTRIES, "1", () -> 1);
        metrics.gauge(Gauge.TIMEWHEEL_ENTRIES, "1", () -> 2);
        assertEquals(2, scrape().sum("delaymesh_timewheel_entries"));
        first.close();
        assertEquals(2, scrape().sum("delaymesh_timewheel_entries"));
    }

    /** Neither the caller nor the other metrics may notice it. */
    @Test
    void aGaugeThatFailsAffectsNothingElse() {
        metrics.gauge(
                Gauge.PENDING_MESSAGES,
                "1",
                () -> {
                    throw new IllegalStateException("intended by the test");
                });
        metrics.gauge(Gauge.PENDING_MESSAGES, "2", () -> 2);
        assertEquals(2, scrape().sum("delaymesh_pending_messages", "tw_id", "2"));
    }

    @Test
    void theRegistryIsRequired() {
        assertThrows(NullPointerException.class, () -> new MicrometerMetrics(null));
    }
}
