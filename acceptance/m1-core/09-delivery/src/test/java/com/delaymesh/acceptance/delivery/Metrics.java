// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import com.delaymesh.observability.DelayMeshMetrics;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

/** Records what the delivery reports. */
final class Metrics implements DelayMeshMetrics {
    final List<String> started = new CopyOnWriteArrayList<>();
    final List<String> finished = new CopyOnWriteArrayList<>();
    final Map<String, LongSupplier> gauges = new ConcurrentHashMap<>();
    final AtomicInteger recovered = new AtomicInteger();

    long value(Gauge gauge, String label) {
        LongSupplier value = gauges.get(gauge + ":" + label);
        return value == null ? -1 : value.getAsLong();
    }

    @Override
    public void deliveryStarted(String sinkType, Duration lag) {
        started.add(sinkType + ":" + lag.toMillis());
    }

    @Override
    public void deliveryFinished(String sinkType, String result, Duration duration) {
        finished.add(sinkType + ":" + result + ":" + duration.toMillis());
    }

    @Override
    public void leaseRecovered(int count) {
        recovered.addAndGet(count);
    }

    @Override
    public Registration gauge(Gauge gauge, String label, LongSupplier value) {
        String name = gauge + ":" + label;
        if (gauges.putIfAbsent(name, value) != null) {
            throw new AssertionError(name + " is registered twice");
        }
        return () -> gauges.remove(name, value);
    }
}
