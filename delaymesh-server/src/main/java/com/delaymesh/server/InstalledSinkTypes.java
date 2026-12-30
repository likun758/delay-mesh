// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.observability.DelayMeshMetrics;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Replaces the sink types that are not installed on this node by {@code unknown} before they become
 * labels. Callers can send any type, and stored messages may need a sink that only other nodes
 * have. Passes everything else on. Thread-safe.
 */
final class InstalledSinkTypes implements DelayMeshMetrics {

    private static final String UNKNOWN = "unknown";

    private final DelayMeshMetrics metrics;
    private final Predicate<String> isInstalled;

    /** What belongs to the label {@code unknown}. Guarded by itself. */
    private final Map<Gauge, Sum> others = new EnumMap<>(Gauge.class);

    InstalledSinkTypes(DelayMeshMetrics metrics, Predicate<String> isInstalled) {
        this.metrics = metrics;
        this.isInstalled = isInstalled;
    }

    /** One gauge for several types. */
    private static final class Sum {
        final List<LongSupplier> values = new CopyOnWriteArrayList<>();
        Registration registration;

        long value() {
            return values.stream().mapToLong(LongSupplier::getAsLong).sum();
        }
    }

    private String labelOf(String sinkType) {
        return isInstalled.test(sinkType) ? sinkType : UNKNOWN;
    }

    @Override
    public void submitted(String sinkType, String result) {
        metrics.submitted(labelOf(sinkType), result);
    }

    @Override
    public void deliveryStarted(String sinkType, Duration lag) {
        metrics.deliveryStarted(labelOf(sinkType), lag);
    }

    @Override
    public void deliveryFinished(String sinkType, String result, Duration duration) {
        metrics.deliveryFinished(labelOf(sinkType), result, duration);
    }

    @Override
    public void leaseRecovered(int count) {
        metrics.leaseRecovered(count);
    }

    @Override
    public void reconcileRecovered(int count) {
        metrics.reconcileRecovered(count);
    }

    @Override
    public void controllerElected() {
        metrics.controllerElected();
    }

    @Override
    public void leaderSwitched(String reason, Duration duration) {
        metrics.leaderSwitched(reason, duration);
    }

    @Override
    public void takeoverLoaded(Duration duration) {
        metrics.takeoverLoaded(duration);
    }

    @Override
    public void dependencyCalled(
            String dependency, String operation, String result, Duration duration) {
        metrics.dependencyCalled(dependency, operation, result, duration);
    }

    @Override
    public Registration gauge(Gauge gauge, String label, LongSupplier value) {
        boolean isSinkType = gauge == Gauge.DELIVERY_WAITING || gauge == Gauge.DELIVERY_INFLIGHT;
        if (!isSinkType || isInstalled.test(label)) {
            return metrics.gauge(gauge, label, value);
        }
        synchronized (others) {
            Sum sum = others.computeIfAbsent(gauge, unused -> new Sum());
            sum.values.add(value);
            if (sum.registration == null) {
                sum.registration = metrics.gauge(gauge, UNKNOWN, sum::value);
            }
        }
        return () -> remove(gauge, value);
    }

    private void remove(Gauge gauge, LongSupplier value) {
        synchronized (others) {
            Sum sum = others.get(gauge);
            if (sum != null && sum.values.remove(value) && sum.values.isEmpty()) {
                sum.registration.close();
                others.remove(gauge);
            }
        }
    }
}
