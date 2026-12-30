// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/** Access of one node to an {@link InMemoryEtcd}, whose connection can be interrupted. */
public final class InMemoryEtcdStore implements EtcdStore {
    private static final int MAX_TRANSACTION_SIZE = 128;

    private final InMemoryEtcd etcd;

    // Guarded by this.
    private final Set<InMemoryWatch> watches = new HashSet<>();
    private boolean connected = true;
    private boolean losesNextResponse;
    private boolean closed;

    InMemoryEtcdStore(InMemoryEtcd etcd) {
        this.etcd = etcd;
    }

    /** Interrupts or restores the connection of this node. Other nodes are not affected. */
    public void setConnected(boolean value) {
        Set<InMemoryWatch> ended = Set.of();
        synchronized (this) {
            connected = value;
            if (!value) {
                ended = Set.copyOf(watches);
            }
        }
        for (InMemoryWatch watch : ended) {
            etcd.removeWatch(watch);
            watch.end();
        }
    }

    /**
     * Returns whether this node has been told about all changes until now. Also true if nothing
     * tells it about changes: without a connection, and until it watches again afterwards.
     */
    public synchronized boolean isUpToDate() {
        return watches.stream().allMatch(InMemoryWatch::isUpToDate);
    }

    /** Executes the next operation, but reports that its result is not known. */
    public synchronized void loseNextResponse() {
        losesNextResponse = true;
    }

    private <T> T call(Supplier<T> operation) {
        boolean lost;
        synchronized (this) {
            requireOpen();
            if (!connected) {
                throw new EtcdUnavailableException("not connected", null);
            }
            lost = losesNextResponse;
            losesNextResponse = false;
        }
        T result = operation.get();
        if (lost) {
            throw new EtcdTimeoutException("the response was lost", null);
        }
        return result;
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("the store is closed");
        }
    }

    @Override
    public EtcdSnapshot readAll() {
        return call(etcd::snapshot);
    }

    @Override
    public boolean commit(List<Condition> conditions, List<Write> writes) {
        if (conditions.isEmpty()
                || conditions.size() > MAX_TRANSACTION_SIZE
                || writes.size() > MAX_TRANSACTION_SIZE) {
            throw new IllegalArgumentException("no condition, or too many conditions or writes");
        }
        return call(() -> etcd.commit(conditions, writes));
    }

    @Override
    public long grantLease(Duration ttl) {
        return call(etcd::grantLease);
    }

    @Override
    public boolean keepAlive(long leaseId) {
        return call(() -> etcd.hasLease(leaseId));
    }

    @Override
    public void revoke(long leaseId) {
        if (!call(() -> etcd.endLease(leaseId))) {
            throw new EtcdUnavailableException("the lease does not exist", null);
        }
    }

    @Override
    public AutoCloseable watch(long fromRevision, WatchHandler handler) {
        InMemoryWatch watch = new InMemoryWatch(handler);
        synchronized (this) {
            requireOpen();
            watches.add(watch);
            // Like the real one, it ends if ETCD has gone back to an earlier revision.
            if (!connected || !etcd.addWatch(watch, fromRevision)) {
                watch.end();
            }
        }
        return () -> stop(watch);
    }

    private void stop(InMemoryWatch watch) {
        synchronized (this) {
            watches.remove(watch);
        }
        etcd.removeWatch(watch);
        watch.stop();
    }

    @Override
    public void close() {
        Set<InMemoryWatch> open;
        synchronized (this) {
            closed = true;
            open = Set.copyOf(watches);
        }
        open.forEach(this::stop);
    }
}
