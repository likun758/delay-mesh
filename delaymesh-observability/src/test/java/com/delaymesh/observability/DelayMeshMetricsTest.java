// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class DelayMeshMetricsTest {

    @Test
    void theDefaultImplementationDoesNothing() {
        DelayMeshMetrics metrics = DelayMeshMetrics.NOOP;
        assertDoesNotThrow(() -> {
            metrics.submitted("test", "created");
            metrics.deliveryStarted("test", Duration.ZERO);
            metrics.deliveryFinished("test", "success", Duration.ZERO);
            metrics.leaseRecovered(1);
            metrics.reconcileRecovered(1);
            metrics.controllerElected();
            metrics.leaderSwitched("failover", Duration.ZERO);
            metrics.takeoverLoaded(Duration.ZERO);
            metrics.dependencyCalled("redis", "claim", "success", Duration.ZERO);
        });
    }

    @Test
    void theDefaultGaugeIsNeverRead() {
        DelayMeshMetrics.Registration registration =
                DelayMeshMetrics.NOOP.gauge(
                        DelayMeshMetrics.Gauge.ETCD_CONNECTED, "", () -> fail("read"));
        registration.close();
        assertDoesNotThrow(registration::close);
    }
}
