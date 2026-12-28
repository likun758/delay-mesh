// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Check 11. */
class MetricsTest {
    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    private static void waitForActiveTimeWheels(Node node, long number) {
        Waiting.until(
                Cluster.LIMIT,
                () -> node.metrics.value(Gauge.TIMEWHEELS, "active") == number,
                number + " active time wheels");
    }

    @Test
    void onlyTheControllerReportsTheTimeWheels() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Node second = cluster.start("b");
        waitForActiveTimeWheels(first, 4);
        for (String lifecycle : new String[] {"creating", "retiring", "deleting"}) {
            assertEquals(0, first.metrics.value(Gauge.TIMEWHEELS, lifecycle), lifecycle);
        }
        assertEquals(-1, second.metrics.value(Gauge.TIMEWHEELS, "active"));
        assertEquals(1, first.metrics.elections.get());
        assertEquals(0, second.metrics.elections.get());

        first.module.controller().close();
        assertEquals(-1, first.metrics.value(Gauge.TIMEWHEELS, "active"));
        waitForActiveTimeWheels(second, 4);
        assertEquals(1, second.metrics.elections.get());

        first.proxy.refuse(true);
        Waiting.until(
                Cluster.LIMIT,
                () -> first.metrics.value(Gauge.ETCD_CONNECTED, "") == 0,
                "disconnected");
        first.proxy.refuse(false);
        Waiting.until(
                Cluster.LIMIT,
                () -> first.metrics.value(Gauge.ETCD_CONNECTED, "") == 1,
                "connected");
        first.close();
        second.close();
        assertEquals(Map.of(), first.metrics.gauges);
        assertEquals(Map.of(), second.metrics.gauges);
    }

    @Test
    void aFormerControllerStopsReporting() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        waitForActiveTimeWheels(first, 4);
        Node second = cluster.start("b");
        first.proxy.refuse(true);
        Etcd.expire(cluster.prefix + "nodes/a");
        waitForActiveTimeWheels(second, 4);
        first.proxy.refuse(false);
        waitForActiveTimeWheels(first, -1);
    }
}
