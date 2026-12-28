// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;
import java.util.List;

/** Lets a test change single operations. */
public class DelegatingStore implements EtcdStore {
    private final EtcdStore store;

    public DelegatingStore(EtcdStore store) {
        this.store = store;
    }

    EtcdStore target() {
        return store;
    }

    @Override
    public EtcdSnapshot readAll() {
        return target().readAll();
    }

    @Override
    public boolean commit(List<Condition> conditions, List<Write> writes) {
        return target().commit(conditions, writes);
    }

    @Override
    public long grantLease(Duration ttl) {
        return target().grantLease(ttl);
    }

    @Override
    public boolean keepAlive(long leaseId) {
        return target().keepAlive(leaseId);
    }

    @Override
    public void revoke(long leaseId) {
        target().revoke(leaseId);
    }

    @Override
    public AutoCloseable watch(long fromRevision, WatchHandler handler) {
        return target().watch(fromRevision, handler);
    }

    @Override
    public void close() {
        target().close();
    }
}
