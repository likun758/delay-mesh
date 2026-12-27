// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.observability;

import java.time.Duration;
import java.util.function.LongSupplier;

/**
 * Records metrics. By default, every method does nothing.
 *
 * <p>Implementations are thread-safe, return immediately and never throw. Arguments that become
 * labels only have a limited number of values: never pass message IDs, URLs or topics.
 */
public interface DelayMeshMetrics {
    /** Discards everything. */
    DelayMeshMetrics NOOP = new DelayMeshMetrics() {};

    default void submitted(String sinkType, String result) {}

    /** Records the time between {@code deliver_at} and the first delivery. Not for later ones. */
    default void deliveryStarted(String sinkType, Duration lag) {}

    default void deliveryFinished(String sinkType, String result, Duration duration) {}

    default void leaseRecovered(int count) {}

    default void reconcileRecovered(int count) {}

    default void controllerElected() {}

    default void leaderSwitched(String reason, Duration duration) {}

    default void takeoverLoaded(Duration duration) {}

    default void dependencyCalled(
            String dependency, String operation, String result, Duration duration) {}

    /**
     * Registers a value that is read whenever metrics are collected.
     *
     * @param label the value of the label, an empty string if the gauge has none
     * @return ends the output of the value when it is closed
     */
    default Registration gauge(Gauge gauge, String label, LongSupplier value) {
        return () -> {};
    }

    /** The values that can be registered, and what their label is. */
    enum Gauge {
        /** By {@code tw_id}. */
        PENDING_MESSAGES,
        /** By {@code tw_id}. */
        TIMEWHEEL_ENTRIES,
        /** By {@code tw_id}. */
        LOAD_HORIZON_SECONDS,
        /** By {@code sink_type}. */
        DELIVERY_WAITING,
        /** By {@code sink_type}. */
        DELIVERY_INFLIGHT,
        /** By {@code lifecycle}. */
        TIMEWHEELS,
        /** Without a label. */
        ETCD_CONNECTED
    }

    /** A registered value. Closing it again has no effect. */
    interface Registration extends AutoCloseable {
        @Override
        void close();
    }
}
