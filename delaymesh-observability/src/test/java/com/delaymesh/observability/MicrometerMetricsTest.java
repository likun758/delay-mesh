// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.observability.DelayMeshMetrics.Registration;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.distribution.CountAtBucket;
import io.micrometer.core.instrument.simple.CountingMode;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class MicrometerMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final DelayMeshMetrics metrics = new MicrometerMetrics(registry);

    private Counter counter(String name, String... tags) {
        return registry.get(name).tags(tags).counter();
    }

    private Timer timer(String name, String... tags) {
        return registry.get(name).tags(tags).timer();
    }

    private Double gauge(String name, String... tags) {
        io.micrometer.core.instrument.Gauge found = registry.find(name).tags(tags).gauge();
        return found == null ? null : found.value();
    }

    @Test
    void recordsEachEvent() {
        metrics.submitted("http", "duplicate");
        metrics.deliveryStarted("http", Duration.ofMillis(40));
        metrics.deliveryFinished("kafka", "retry", Duration.ofMillis(30));
        metrics.leaseRecovered(2);
        metrics.reconcileRecovered(3);
        metrics.controllerElected();
        metrics.leaderSwitched("planned", Duration.ofMillis(20));
        metrics.takeoverLoaded(Duration.ofMillis(10));
        metrics.dependencyCalled("etcd", "commit", "failure", Duration.ofMillis(5));

        assertEquals(
                1,
                counter(
                                "delaymesh_messages_submitted_total",
                                "sink_type",
                                "http",
                                "result",
                                "duplicate")
                        .count());
        assertEquals(
                40,
                timer("delaymesh_delivery_lag_seconds", "sink_type", "http")
                        .totalTime(TimeUnit.MILLISECONDS));
        assertEquals(
                1,
                counter("delaymesh_deliveries_total", "sink_type", "kafka", "result", "retry")
                        .count());
        assertEquals(
                30,
                timer("delaymesh_delivery_duration_seconds", "sink_type", "kafka")
                        .totalTime(TimeUnit.MILLISECONDS));
        assertEquals(2, counter("delaymesh_lease_recovered_total").count());
        assertEquals(3, counter("delaymesh_reconcile_recovered_total").count());
        assertEquals(1, counter("delaymesh_controller_elections_total").count());
        assertEquals(1, counter("delaymesh_leader_failover_total", "reason", "planned").count());
        assertEquals(0, counter("delaymesh_leader_failover_total", "reason", "failover").count());
        assertEquals(1, timer("delaymesh_leader_failover_duration_seconds").count());
        assertEquals(1, timer("delaymesh_takeover_load_seconds").count());
        assertEquals(
                1,
                counter(
                                "delaymesh_dependency_requests_total",
                                "dependency",
                                "etcd",
                                "operation",
                                "commit",
                                "result",
                                "failure")
                        .count());
        assertEquals(
                1,
                timer(
                                "delaymesh_dependency_request_duration_seconds",
                                "dependency",
                                "etcd",
                                "operation",
                                "commit")
                        .count());
    }

    @Test
    void theBucketsAreExact() {
        SimpleConfig cumulative =
                new SimpleConfig() {
                    @Override
                    public String get(String key) {
                        return null;
                    }

                    @Override
                    public CountingMode mode() {
                        return CountingMode.CUMULATIVE;
                    }
                };
        SimpleMeterRegistry exact = new SimpleMeterRegistry(cumulative, new MockClock());

        new MicrometerMetrics(exact)
                .dependencyCalled("redis", "claim", "success", Duration.ofMillis(2));

        CountAtBucket[] buckets =
                exact.get("delaymesh_dependency_request_duration_seconds")
                        .timer()
                        .takeSnapshot()
                        .histogramCounts();
        assertArrayEquals(
                new double[] {1, 2.5, 5, 10, 25, 50, 100, 500, 1_000, 3_000},
                Arrays.stream(buckets)
                        .mapToDouble(bucket -> bucket.bucket(TimeUnit.MILLISECONDS))
                        .toArray());
    }

    @Test
    void everythingIsDescribed() {
        for (Gauge gauge : Gauge.values()) {
            metrics.gauge(gauge, "a", () -> 1);
        }
        recordsEachEvent();

        for (Meter meter : registry.getMeters()) {
            // This registry, unlike that of Prometheus, has a gauge of its own for each bucket.
            if (meter.getId().getName().endsWith(".histogram")) {
                continue;
            }
            assertNotNull(meter.getId().getDescription(), meter.getId()::getName);
        }
    }

    /** The clocks of two computers differ. The event counts nevertheless. */
    @Test
    void aNegativeTimeCountsAsZero() {
        metrics.deliveryStarted("http", Duration.ofMillis(-5));

        assertEquals(1, timer("delaymesh_delivery_lag_seconds").count());
        assertEquals(0, timer("delaymesh_delivery_lag_seconds").totalTime(TimeUnit.MILLISECONDS));
    }

    @Test
    void aGaugeEndsWithItsOwnRegistration() {
        Registration first = metrics.gauge(Gauge.PENDING_MESSAGES, "1", () -> 1);
        Registration second = metrics.gauge(Gauge.PENDING_MESSAGES, "1", () -> 2);
        metrics.gauge(Gauge.PENDING_MESSAGES, "2", () -> 5);
        assertEquals(2, gauge("delaymesh_pending_messages", "tw_id", "1"));

        first.close();
        assertEquals(2, gauge("delaymesh_pending_messages", "tw_id", "1"));

        second.close();
        second.close();
        assertNull(gauge("delaymesh_pending_messages", "tw_id", "1"));
        assertEquals(5, gauge("delaymesh_pending_messages", "tw_id", "2"));
    }

    @Test
    void theConnectionToEtcdHasNoLabel() {
        metrics.gauge(Gauge.ETCD_CONNECTED, "", () -> 1);

        assertEquals(List.of(), registry.get("delaymesh_etcd_connected").gauge().getId().getTags());
    }

    /** The registry of an operator can have any filter. */
    @Test
    void aFailureOfTheRegistryIsNotPassedOn() {
        registry.config()
                .meterFilter(
                        new MeterFilter() {
                            @Override
                            public Meter.Id map(Meter.Id id) {
                                throw new IllegalStateException("intended by the test");
                            }
                        });

        assertDoesNotThrow(() -> {
            metrics.submitted("http", "created");
            metrics.dependencyCalled("redis", "claim", "success", Duration.ZERO);
            metrics.gauge(Gauge.TIMEWHEELS, "active", () -> 1).close();
        });
    }

    @Test
    void nothingIsRegisteredIfEverythingIsDenied() {
        SimpleMeterRegistry denied = new SimpleMeterRegistry();
        denied.config().meterFilter(MeterFilter.deny());
        DelayMeshMetrics off = new MicrometerMetrics(denied);

        off.submitted("http", "created");
        off.gauge(Gauge.TIMEWHEELS, "active", () -> 1).close();

        assertTrue(denied.getMeters().isEmpty());
        assertFalse(registry.getMeters().isEmpty());
    }

    @Test
    void theRegistryIsRequired() {
        assertThrows(NullPointerException.class, () -> new MicrometerMetrics(null));
    }
}
