// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.observability.DelayMeshMetrics;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/** Remembers which values are reported. */
final class TestMetrics implements DelayMeshMetrics {
    record Switch(String reason, Duration duration) {}

    final Map<String, LongSupplier> gauges = new ConcurrentHashMap<>();
    final AtomicInteger elections = new AtomicInteger();

    final List<Switch> switches = new CopyOnWriteArrayList<>();

    @Override
    public void leaderSwitched(String reason, Duration duration) {
        switches.add(new Switch(reason, duration));
    }

    @Override
    public void controllerElected() {
        elections.incrementAndGet();
    }

    @Override
    public Registration gauge(Gauge gauge, String label, LongSupplier value) {
        String name = gauge + "/" + label;
        gauges.put(name, value);
        return () -> gauges.remove(name, value);
    }

    /** Returns -1 if the value is not reported. */
    long value(Gauge gauge, String label) {
        LongSupplier value = gauges.get(gauge + "/" + label);
        return value == null ? -1 : value.getAsLong();
    }
}
