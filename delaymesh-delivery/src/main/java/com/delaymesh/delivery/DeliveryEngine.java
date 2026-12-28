// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.time.Duration;

/**
 * Delivers the messages that are due, records the results and recovers interrupted deliveries.
 * Thread-safe.
 */
public interface DeliveryEngine extends DueMessageHandler, LeadershipListener, AutoCloseable {
    /**
     * Creates an engine, which begins to work immediately.
     *
     * @throws IllegalArgumentException if a limit is out of range
     */
    static DeliveryEngine create(
            StoragePlugin storage,
            SinkRegistry sinks,
            TimeWheelRegistry timeWheels,
            RetryPolicy retryPolicy,
            DelayMeshMetrics metrics,
            Clock clock,
            DeliveryConfig config) {
        DefaultDeliveryEngine engine =
                new DefaultDeliveryEngine(
                        storage, sinks, timeWheels, retryPolicy, metrics, clock, config);
        engine.start();
        return engine;
    }

    /** Returns the number of deliveries that have started and not ended yet. */
    int inflight();

    /** The same for a single time wheel. */
    int inflight(String twId);

    /**
     * Waits until all deliveries that have started have ended. Does not consider messages that
     * still wait for their delivery.
     *
     * @return whether they ended in time
     */
    boolean awaitIdle(Duration timeout) throws InterruptedException;

    /**
     * Accepts and starts nothing more, and waits up to 30 seconds for the deliveries that have
     * started. They are never interrupted. Closing it again has no effect.
     */
    @Override
    void close();
}
