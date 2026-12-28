// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.observability.DelayMeshMetrics;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/** Remembers the metrics. */
final class TestMetrics implements DelayMeshMetrics {
    final List<String> results = new CopyOnWriteArrayList<>();
    final AtomicInteger recovered = new AtomicInteger();
    final Map<Gauge, LongSupplier> gauges = new ConcurrentHashMap<>();

    long value(Gauge gauge) {
        return gauges.getOrDefault(gauge, () -> 0).getAsLong();
    }

    @Override
    public void deliveryFinished(String sinkType, String result, Duration duration) {
        results.add(result);
    }

    @Override
    public void leaseRecovered(int count) {
        recovered.addAndGet(count);
    }

    @Override
    public Registration gauge(Gauge gauge, String label, LongSupplier value) {
        gauges.put(gauge, value);
        return () -> gauges.remove(gauge, value);
    }
}
