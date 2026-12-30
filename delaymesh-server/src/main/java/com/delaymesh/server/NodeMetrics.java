// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.MicrometerMetrics;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.FileDescriptorMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** All metrics of a node: those of the modules, of the HTTP requests and of the JVM. */
final class NodeMetrics implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(NodeMetrics.class);

    private static final Duration[] REQUEST_BUCKETS = {
        Duration.ofMillis(5),
        Duration.ofMillis(10),
        Duration.ofMillis(25),
        Duration.ofMillis(50),
        Duration.ofMillis(100),
        Duration.ofMillis(250),
        Duration.ofMillis(500),
        Duration.ofSeconds(1),
        Duration.ofSeconds(3),
        Duration.ofSeconds(10)
    };

    private final PrometheusMeterRegistry registry =
            new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final JvmGcMetrics garbageCollection = new JvmGcMetrics();
    private final DelayMeshMetrics modules;
    private final Meter.MeterProvider<Timer> requests;

    /**
     * @param enabled if false, nothing is measured and {@link #scrape} returns nothing
     * @param tracing counts the spans that were dropped
     */
    NodeMetrics(boolean enabled, Tracing tracing) {
        if (enabled) {
            List.of(
                            new JvmMemoryMetrics(),
                            garbageCollection,
                            new JvmThreadMetrics(),
                            new ClassLoaderMetrics(),
                            new ProcessorMetrics(),
                            new UptimeMetrics(),
                            new FileDescriptorMetrics())
                    .forEach(metrics -> metrics.bindTo(registry));
        } else {
            registry.config().meterFilter(MeterFilter.deny());
        }
        modules = new MicrometerMetrics(registry);
        requests =
                Timer.builder("delaymesh_http_request_duration_seconds")
                        .description(
                                "Time in seconds of the requests to the API, by their route,"
                                        + " method and status")
                        .serviceLevelObjectives(REQUEST_BUCKETS)
                        .withRegistry(registry);
        // The registry has only a weak reference to it, but it lives as long as the process.
        FunctionCounter.builder("delaymesh_telemetry_dropped_total", tracing, Tracing::dropped)
                .description("Spans that were not exported, because it failed or took too long")
                .register(registry);
    }

    /** Returns where the modules record their metrics. */
    DelayMeshMetrics modules() {
        return modules;
    }

    /**
     * Records a request to the API. The arguments become labels, so their number is limited. Never
     * fails, because the request must not.
     */
    void requestEnded(String route, String method, int status, Duration duration) {
        try {
            requests.withTags("route", route, "method", method, "status", Integer.toString(status))
                    .record(duration);
        } catch (RuntimeException e) {
            // There could be one for every request.
            LOG.debug("A request has not been recorded", e);
        }
    }

    /** Returns all metrics in the text format of Prometheus. */
    String scrape() {
        return registry.scrape();
    }

    @Override
    public void close() {
        garbageCollection.close();
        registry.close();
    }
}
