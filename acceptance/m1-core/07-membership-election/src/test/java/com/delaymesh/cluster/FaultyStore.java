// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.WatchHandler;
import com.delaymesh.cluster.etcd.Write;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/** Records the transactions of a node, and runs code before and after each of them. */
final class FaultyStore implements EtcdStore {
    record Commit(List<Condition> conditions, List<Write> writes, boolean done) {
        boolean changes(String prefix) {
            return writes.stream().anyMatch(write -> key(write).startsWith(prefix));
        }

        boolean creates(String prefix) {
            return conditions.stream()
                            .anyMatch(condition ->
                                    condition instanceof Condition.Absent absent
                                            && absent.key().startsWith(prefix))
                    && changes(prefix);
        }
    }

    private final EtcdStore store;
    final List<Commit> commits = new CopyOnWriteArrayList<>();
    volatile Consumer<Commit> before = commit -> {};
    volatile Consumer<Commit> after = commit -> {};

    FaultyStore(EtcdStore store) {
        this.store = store;
    }

    static String key(Write write) {
        return switch (write) {
            case Write.Put put -> put.key();
            case Write.Delete delete -> delete.key();
        };
    }

    @Override
    public boolean commit(List<Condition> conditions, List<Write> writes) {
        before.accept(new Commit(conditions, writes, false));
        boolean done = store.commit(conditions, writes);
        Commit commit = new Commit(List.copyOf(conditions), List.copyOf(writes), done);
        commits.add(commit);
        after.accept(commit);
        return done;
    }

    @Override
    public EtcdSnapshot readAll() {
        return store.readAll();
    }

    @Override
    public long grantLease(Duration ttl) {
        return store.grantLease(ttl);
    }

    @Override
    public boolean keepAlive(long leaseId) {
        return store.keepAlive(leaseId);
    }

    @Override
    public void revoke(long leaseId) {
        store.revoke(leaseId);
    }

    @Override
    public AutoCloseable watch(long fromRevision, WatchHandler handler) {
        return store.watch(fromRevision, handler);
    }

    @Override
    public void close() {
        store.close();
    }
}
