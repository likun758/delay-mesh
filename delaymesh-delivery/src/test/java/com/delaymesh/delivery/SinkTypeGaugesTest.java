// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SinkTypeGaugesTest {
    private final TestMetrics metrics = new TestMetrics();
    private final SinkTypeGauges gauges = new SinkTypeGauges(metrics);

    @Test
    void registersATypeWhenItAppears() {
        assertEquals(Map.of(), metrics.gauges);
        SinkTypeGauges.Counts counts = gauges.of("test");
        counts.waiting.set(3);
        counts.inflight.set(2);
        assertEquals(3, metrics.value(Gauge.DELIVERY_WAITING));
        assertEquals(2, metrics.value(Gauge.DELIVERY_INFLIGHT));
        assertSame(counts, gauges.of("test"));
    }

    @Test
    void nothingRemainsAfterTheEnd() {
        gauges.of("test");
        gauges.close();
        assertEquals(Map.of(), metrics.gauges);
        // A message may be on its way to a queue while the engine is closed.
        gauges.of("other");
        assertEquals(Map.of(), metrics.gauges);
    }
}
