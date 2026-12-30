// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.observability.MicrometerMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class InstalledSinkTypesTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final DelayMeshMetrics metrics =
            new InstalledSinkTypes(new MicrometerMetrics(registry), "http"::equals);

    private double waiting(String sinkType) {
        return registry.get("delaymesh_delivery_waiting")
                .tag("sink_type", sinkType)
                .gauge()
                .value();
    }

    private boolean hasGauge(String sinkType) {
        return registry.find("delaymesh_delivery_waiting").tag("sink_type", sinkType).gauge()
                != null;
    }

    @Test
    void onlyInstalledTypesBecomeLabels() {
        for (String type : List.of("http", "a", "b")) {
            metrics.submitted(type, "created");
            metrics.deliveryStarted(type, Duration.ofSeconds(1));
            metrics.deliveryFinished(type, "delivered", Duration.ofSeconds(1));
        }

        for (String name :
                List.of("delaymesh_messages_submitted_total", "delaymesh_deliveries_total")) {
            assertEquals(2, registry.find(name).counters().size(), name);
            assertEquals(1, registry.get(name).tag("sink_type", "http").counter().count());
            assertEquals(2, registry.get(name).tag("sink_type", "unknown").counter().count());
        }
        assertEquals(
                2,
                registry.get("delaymesh_delivery_lag_seconds")
                        .tag("sink_type", "unknown")
                        .timer()
                        .count());
    }

    @Test
    void addsTheGaugesOfTheOthers() {
        DelayMeshMetrics.Registration http = metrics.gauge(Gauge.DELIVERY_WAITING, "http", () -> 1);
        DelayMeshMetrics.Registration a = metrics.gauge(Gauge.DELIVERY_WAITING, "a", () -> 10);
        DelayMeshMetrics.Registration b = metrics.gauge(Gauge.DELIVERY_WAITING, "b", () -> 100);
        assertEquals(1, waiting("http"));
        assertEquals(110, waiting("unknown"));

        a.close();
        a.close();
        assertEquals(100, waiting("unknown"));

        b.close();
        assertFalse(hasGauge("unknown"));

        metrics.gauge(Gauge.DELIVERY_WAITING, "c", () -> 5);
        assertEquals(5, waiting("unknown"));
        b.close();
        assertEquals(5, waiting("unknown"));

        http.close();
        assertFalse(hasGauge("http"));
    }

    @Test
    void passesEverythingElseOn() {
        metrics.leaseRecovered(2);
        metrics.reconcileRecovered(3);
        metrics.controllerElected();
        metrics.leaderSwitched("failover", Duration.ofSeconds(1));
        metrics.takeoverLoaded(Duration.ofSeconds(1));
        metrics.dependencyCalled("redis", "claim", "success", Duration.ofSeconds(1));
        metrics.gauge(Gauge.PENDING_MESSAGES, "17", () -> 4);

        assertEquals(2, registry.get("delaymesh_lease_recovered_total").counter().count());
        assertEquals(3, registry.get("delaymesh_reconcile_recovered_total").counter().count());
        assertEquals(1, registry.get("delaymesh_controller_elections_total").counter().count());
        assertEquals(
                1,
                registry.get("delaymesh_leader_failover_total")
                        .tag("reason", "failover")
                        .counter()
                        .count());
        assertEquals(1, registry.get("delaymesh_takeover_load_seconds").timer().count());
        assertEquals(1, registry.get("delaymesh_dependency_requests_total").counter().count());
        assertTrue(registry.find("delaymesh_pending_messages").tag("tw_id", "17").gauge() != null);
    }
}
