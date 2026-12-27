// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;

/**
 * Runs the time wheels whose Leader is this node: it loads their messages from the storage and
 * tells the {@link DueMessageHandler} when they are due. Thread-safe.
 */
public interface TimeWheelManager extends TimeWheelRegistry, LeadershipListener, AutoCloseable {
    /** Creates a manager without time wheels. The storage must stay open until it is closed. */
    static TimeWheelManager create(
            StoragePlugin storage,
            DueMessageHandler handler,
            DelayMeshMetrics metrics,
            Clock clock,
            TimeWheelConfig config) {
        return new DefaultTimeWheelManager(
                storage,
                handler,
                metrics,
                clock,
                config,
                DefaultTimeWheelManager.createWorkers(),
                NettyTimerBackend::new);
    }

    /**
     * Stops all time wheels and threads. Returns within 5 seconds, even if the storage does not
     * respond. Afterwards, {@link #onAcquired} throws an {@link IllegalStateException}.
     */
    @Override
    void close();
}
