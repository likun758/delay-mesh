// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Records the metrics in a registry of Micrometer. Defines their names, labels and buckets. */
public final class MicrometerMetrics implements DelayMeshMetrics {

    private static final Logger LOG = LoggerFactory.getLogger(MicrometerMetrics.class);

    private static final String SINK_TYPE = "sink_type";
    private static final String RESULT = "result";
    private static final String REASON = "reason";
    private static final String DEPENDENCY = "dependency";
    private static final String OPERATION = "operation";

    /** For what takes seconds rather than milliseconds. */
    private static final double[] LONG_BUCKETS = {0.1, 0.5, 1, 2, 5, 10, 30};

    private final MeterRegistry registry;

    private final Meter.MeterProvider<Counter> submitted;
    private final Meter.MeterProvider<Timer> deliveryLag;
    private final Meter.MeterProvider<Counter> deliveries;
    private final Meter.MeterProvider<Timer> deliveryDuration;
    private final Counter leaseRecovered;
    private final Counter reconcileRecovered;
    private final Counter elections;
    private final Meter.MeterProvider<Counter> failovers;
    private final Timer failoverDuration;
    private final Timer takeoverLoad;
    private final Meter.MeterProvider<Counter> dependencyRequests;
    private final Meter.MeterProvider<Timer> dependencyDuration;

    /** Those that are open. Guarded by itself. */
    private final Map<GaugeKey, RegisteredGauge> gauges = new HashMap<>();

    /** Registers what has no label right now, so that the first increase can be seen. */
    public MicrometerMetrics(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
        submitted =
                counter(
                        "delaymesh_messages_submitted_total",
                        "Submissions, by the sink type and by their result");
        deliveryLag =
                timer(
                        "delaymesh_delivery_lag_seconds",
                        "Time in seconds between deliver_at and the start of the first delivery",
                        0.05,
                        0.1,
                        0.25,
                        0.5,
                        1,
                        2,
                        5,
                        10,
                        30,
                        60,
                        300);
        deliveries =
                counter(
                        "delaymesh_deliveries_total",
                        "Deliveries that have ended, by the sink type and by their result");
        deliveryDuration =
                timer(
                        "delaymesh_delivery_duration_seconds",
                        "Time in seconds that a sink has taken for a delivery",
                        0.01,
                        0.05,
                        0.1,
                        0.5,
                        1,
                        5,
                        10,
                        30);
        leaseRecovered =
                counter(
                                "delaymesh_lease_recovered_total",
                                "Interrupted deliveries that have become pending again")
                        .withTags();
        reconcileRecovered =
                counter(
                                "delaymesh_reconcile_recovered_total",
                                "Messages that were missing in a time wheel and have been added")
                        .withTags();
        elections =
                counter(
                                "delaymesh_controller_elections_total",
                                "How often this node has become the Controller")
                        .withTags();
        failovers =
                counter(
                        "delaymesh_leader_failover_total",
                        "Changes of the Leader of a time wheel, by their reason");
        failovers.withTag(REASON, "failover");
        failovers.withTag(REASON, "planned");
        failoverDuration =
                timer(
                                "delaymesh_leader_failover_duration_seconds",
                                "Time in seconds until the next Leader of a time wheel was running",
                                LONG_BUCKETS)
                        .withTags();
        takeoverLoad =
                timer(
                                "delaymesh_takeover_load_seconds",
                                "Time in seconds that a new Leader has taken to load the messages"
                                        + " that are due soon",
                                LONG_BUCKETS)
                        .withTags();
        dependencyRequests =
                counter(
                        "delaymesh_dependency_requests_total",
                        "Requests to Redis and ETCD, by their operation and result");
        dependencyDuration =
                timer(
                        "delaymesh_dependency_request_duration_seconds",
                        "Time in seconds of the requests to Redis and ETCD",
                        0.001,
                        0.0025,
                        0.005,
                        0.01,
                        0.025,
                        0.05,
                        0.1,
                        0.5,
                        1,
                        3);
    }

    private Meter.MeterProvider<Counter> counter(String name, String help) {
        return Counter.builder(name).description(help).withRegistry(registry);
    }

    private Meter.MeterProvider<Timer> timer(String name, String help, double... buckets) {
        Duration[] limits =
                Arrays.stream(buckets)
                        .mapToObj(seconds -> Duration.ofNanos(Math.round(seconds * 1e9)))
                        .toArray(Duration[]::new);
        return Timer.builder(name)
                .description(help)
                .serviceLevelObjectives(limits)
                .withRegistry(registry);
    }

    /** What is measured must never fail because of the measuring. */
    private static void safely(Runnable recording) {
        try {
            recording.run();
        } catch (RuntimeException e) {
            // There could be one for every message.
            LOG.debug("A metric has not been recorded", e);
        }
    }

    /** Micrometer ignores negative times, but clocks of several computers can lead to them. */
    private static Duration atLeastZero(Duration duration) {
        return duration.isNegative() ? Duration.ZERO : duration;
    }

    @Override
    public void submitted(String sinkType, String result) {
        safely(() -> submitted.withTags(SINK_TYPE, sinkType, RESULT, result).increment());
    }

    @Override
    public void deliveryStarted(String sinkType, Duration lag) {
        safely(() -> deliveryLag.withTag(SINK_TYPE, sinkType).record(atLeastZero(lag)));
    }

    @Override
    public void deliveryFinished(String sinkType, String result, Duration duration) {
        safely(() -> {
            deliveries.withTags(SINK_TYPE, sinkType, RESULT, result).increment();
            deliveryDuration.withTag(SINK_TYPE, sinkType).record(atLeastZero(duration));
        });
    }

    @Override
    public void leaseRecovered(int count) {
        safely(() -> leaseRecovered.increment(count));
    }

    @Override
    public void reconcileRecovered(int count) {
        safely(() -> reconcileRecovered.increment(count));
    }

    @Override
    public void controllerElected() {
        safely(elections::increment);
    }

    @Override
    public void leaderSwitched(String reason, Duration duration) {
        safely(() -> {
            failovers.withTag(REASON, reason).increment();
            failoverDuration.record(atLeastZero(duration));
        });
    }

    @Override
    public void takeoverLoaded(Duration duration) {
        safely(() -> takeoverLoad.record(atLeastZero(duration)));
    }

    @Override
    public void dependencyCalled(
            String dependency, String operation, String result, Duration duration) {
        safely(() -> {
            dependencyRequests
                    .withTags(DEPENDENCY, dependency, OPERATION, operation, RESULT, result)
                    .increment();
            dependencyDuration
                    .withTags(DEPENDENCY, dependency, OPERATION, operation)
                    .record(atLeastZero(duration));
        });
    }

    /** A new gauge with the same label replaces the one before it. */
    @Override
    public Registration gauge(Gauge gauge, String label, LongSupplier value) {
        RegisteredGauge created = new RegisteredGauge(new GaugeKey(gauge, label));
        safely(() -> created.open(value));
        return created;
    }

    private record GaugeKey(Gauge gauge, String label) {}

    private final class RegisteredGauge implements Registration {

        private final GaugeKey key;

        /** Guarded by {@link #gauges}. Null if it could not be registered. */
        private Meter meter;

        RegisteredGauge(GaugeKey key) {
            this.key = key;
        }

        void open(LongSupplier value) {
            synchronized (gauges) {
                RegisteredGauge former = gauges.put(key, this);
                // The registry would keep the former one instead of this.
                if (former != null && former.meter != null) {
                    registry.remove(former.meter);
                }
                Description description = Description.of(key.gauge());
                // Otherwise, the registry only has a weak reference to the function.
                meter =
                        io.micrometer.core.instrument.Gauge.builder(
                                        description.name(), value::getAsLong)
                                .strongReference(true)
                                .description(description.help())
                                .tags(description.tags(key.label()))
                                .register(registry);
            }
        }

        @Override
        public void close() {
            safely(() -> {
                synchronized (gauges) {
                    // Another one with the same label may be registered by now.
                    if (gauges.remove(key, this) && meter != null) {
                        registry.remove(meter);
                    }
                }
            });
        }
    }

    /**
     * How a gauge appears.
     *
     * @param labels the name of its label, or none
     */
    private record Description(String name, String help, List<String> labels) {

        static Description of(Gauge gauge) {
            return switch (gauge) {
                case PENDING_MESSAGES ->
                        new Description(
                                "delaymesh_pending_messages",
                                "Messages of a time wheel that wait for their delivery",
                                List.of("tw_id"));
                case TIMEWHEEL_ENTRIES ->
                        new Description(
                                "delaymesh_timewheel_entries",
                                "Messages of a time wheel that are in memory",
                                List.of("tw_id"));
                case LOAD_HORIZON_SECONDS ->
                        new Description(
                                "delaymesh_timewheel_load_horizon_seconds",
                                "How many seconds ahead all messages of a time wheel are in memory",
                                List.of("tw_id"));
                case DELIVERY_WAITING ->
                        new Description(
                                "delaymesh_delivery_waiting",
                                "Messages that are due and wait for a free place",
                                List.of(SINK_TYPE));
                case DELIVERY_INFLIGHT ->
                        new Description(
                                "delaymesh_delivery_inflight",
                                "Deliveries that are running",
                                List.of(SINK_TYPE));
                case TIMEWHEELS ->
                        new Description(
                                "delaymesh_timewheels",
                                "Time wheels of the cluster, by their lifecycle",
                                List.of("lifecycle"));
                case ETCD_CONNECTED ->
                        new Description(
                                "delaymesh_etcd_connected",
                                "1 if this node is connected to ETCD, otherwise 0",
                                List.of());
            };
        }

        Tags tags(String value) {
            return labels.isEmpty() ? Tags.empty() : Tags.of(labels.getFirst(), value);
        }
    }
}
