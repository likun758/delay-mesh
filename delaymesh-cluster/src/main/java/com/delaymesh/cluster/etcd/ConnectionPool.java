// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Provides the current connection, and replaces it when it is broken. */
final class ConnectionPool implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectionPool.class);

    private final List<String> endpoints;
    private final Function<List<String>, EtcdConnection> factory;
    private final ScheduledExecutorService timer;
    private final LongSupplier nanoTime;

    // Guarded by this.
    private EtcdConnection current;
    private final Set<EtcdConnection> replaced = new HashSet<>();
    private int opened;
    private long lastOpened;
    private int failures;
    private boolean closed;

    /**
     * @param factory creates a connection that tries the endpoints in the given order
     * @param timer closes the replaced connections
     */
    ConnectionPool(
            List<String> endpoints,
            Function<List<String>, EtcdConnection> factory,
            ScheduledExecutorService timer,
            LongSupplier nanoTime) {
        this.endpoints = endpoints;
        this.factory = factory;
        this.timer = timer;
        this.nanoTime = nanoTime;
    }

    /**
     * Returns the current connection, or a new one if that is broken.
     *
     * @throws EtcdUnavailableException if it is too early to connect again
     * @throws IllegalStateException if the pool is closed
     */
    EtcdConnection get() {
        EtcdConnection connection;
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("the store is closed");
            }
            if (current != null) {
                return current;
            }
            long now = nanoTime.getAsLong();
            // Without a failure, the shortest delay still applies: connections that break as soon
            // as they are made must not follow each other without a pause.
            Duration delay = EtcdLimits.reconnectDelay(failures);
            if (opened > 0 && now - lastOpened < delay.toNanos()) {
                throw new EtcdUnavailableException(
                        "waiting before the next connection to ETCD", null);
            }
            connection = factory.apply(inNextOrder());
            current = connection;
            opened++;
            lastOpened = now;
        }
        connection.broken().thenAccept(reason -> replace(connection, reason));
        return connection;
    }

    /**
     * Starts with another endpoint each time. The connection always uses the first one that accepts
     * it, even if that does not answer.
     */
    private List<String> inNextOrder() {
        int first = opened % endpoints.size();
        List<String> order = new ArrayList<>(endpoints.subList(first, endpoints.size()));
        order.addAll(endpoints.subList(0, first));
        return order;
    }

    private void replace(EtcdConnection connection, Status reason) {
        synchronized (this) {
            if (closed) {
                return;
            }
            current = null;
            failures = connection.answered() ? 0 : failures + 1;
            replaced.add(connection);
        }
        LOG.debug("The connection to ETCD does not work: {}", Failures.describe(reason));
        // Other calls may still get their results.
        timer.schedule(
                () -> closeReplaced(connection),
                EtcdLimits.OPERATION_TIMEOUT.toMillis(),
                TimeUnit.MILLISECONDS);
    }

    private void closeReplaced(EtcdConnection connection) {
        connection.close();
        synchronized (this) {
            replaced.remove(connection);
        }
    }

    @Override
    public void close() {
        List<EtcdConnection> connections;
        synchronized (this) {
            closed = true;
            connections = new ArrayList<>(replaced);
            if (current != null) {
                connections.add(current);
            }
            replaced.clear();
            current = null;
        }
        connections.forEach(EtcdConnection::close);
    }
}
