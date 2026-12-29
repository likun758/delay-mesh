// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.balancing;

import com.delaymesh.observability.DelayMeshMetrics;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

/** Records the switches that a node reports. */
final class Metrics implements DelayMeshMetrics {
    record Switch(String reason, Duration duration) {}

    final List<Switch> switches = new CopyOnWriteArrayList<>();

    @Override
    public void leaderSwitched(String reason, Duration duration) {
        switches.add(new Switch(reason.toLowerCase(Locale.ROOT), duration));
    }

    @Override
    public Registration gauge(Gauge gauge, String label, java.util.function.LongSupplier value) {
        return () -> {};
    }
}
