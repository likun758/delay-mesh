// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/** The number of messages that wait and that are being delivered, by sink type. Thread-safe. */
final class SinkTypeGauges implements AutoCloseable {
    private final DelayMeshMetrics metrics;
    private final ConcurrentMap<String, Counts> types = new ConcurrentHashMap<>();
    private volatile boolean closed;

    SinkTypeGauges(DelayMeshMetrics metrics) {
        this.metrics = metrics;
    }

    /** The values of one sink type. */
    static final class Counts {
        final AtomicInteger waiting = new AtomicInteger();
        final AtomicInteger inflight = new AtomicInteger();
        private volatile List<DelayMeshMetrics.Registration> registrations = List.of();

        private void register(DelayMeshMetrics metrics, String sinkType) {
            registrations =
                    List.of(
                            metrics.gauge(Gauge.DELIVERY_WAITING, sinkType, waiting::get),
                            metrics.gauge(Gauge.DELIVERY_INFLIGHT, sinkType, inflight::get));
        }

        private void unregister() {
            registrations.forEach(DelayMeshMetrics.Registration::close);
        }
    }

    /**
     * Returns the values of a sink type, which are registered when it appears for the first time.
     */
    Counts of(String sinkType) {
        Counts existing = types.get(sinkType);
        if (existing != null) {
            return existing;
        }
        Counts created = new Counts();
        existing = types.putIfAbsent(sinkType, created);
        if (existing != null) {
            return existing;
        }
        created.register(metrics, sinkType);
        // Checked after the registration: either this sees the end, or close() sees the gauges.
        if (closed) {
            created.unregister();
        }
        return created;
    }

    /** Ends the output of all values. */
    @Override
    public void close() {
        closed = true;
        types.values().forEach(Counts::unregister);
    }
}
