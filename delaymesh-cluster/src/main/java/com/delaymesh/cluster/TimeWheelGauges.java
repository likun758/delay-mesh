// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Reports the number of time wheels in each stage, but only while this node is the Controller. */
final class TimeWheelGauges {
    private final DelayMeshMetrics metrics;
    private final StateReader reader;

    // Guarded by this.
    private final List<DelayMeshMetrics.Registration> registrations = new ArrayList<>();
    private boolean closed;

    TimeWheelGauges(DelayMeshMetrics metrics, StateReader reader) {
        this.metrics = metrics;
        this.reader = reader;
    }

    synchronized void start() {
        if (closed) {
            return;
        }
        for (TimeWheelLifecycle lifecycle : TimeWheelLifecycle.values()) {
            registrations.add(
                    metrics.gauge(
                            DelayMeshMetrics.Gauge.TIMEWHEELS,
                            lifecycle.name().toLowerCase(Locale.ROOT),
                            () -> count(lifecycle)));
        }
    }

    private long count(TimeWheelLifecycle lifecycle) {
        return reader.current().timeWheels().values().stream()
                .filter(timeWheel -> timeWheel.value().lifecycle() == lifecycle)
                .count();
    }

    synchronized void stop() {
        registrations.forEach(DelayMeshMetrics.Registration::close);
        registrations.clear();
    }

    /** Stops, and never starts again. */
    synchronized void close() {
        closed = true;
        stop();
    }
}
