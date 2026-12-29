// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.SwitchReason;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.LongSupplier;

/** One node, which records what its listener is told. */
final class TestNode implements LeadershipListener, AutoCloseable {
    static final int TIME_WHEELS = 4;

    /** Such as {@code +1@2} for time wheel 1 in epoch 2. */
    final List<String> events = new CopyOnWriteArrayList<>();

    /** The reasons for the takeovers, in the same form. */
    final Map<String, SwitchReason> reasons = new ConcurrentHashMap<>();

    /** Called before a takeover ends, which may wait or fail. */
    volatile Runnable takingOver = () -> {};

    final HookedStore store;
    final TestMetrics metrics = new TestMetrics();
    final ClusterModule module;

    /**
     * @param store for everything but the lease, like {@code renewals} closed by the node
     */
    TestNode(String id, EtcdStore store, EtcdStore renewals, TestStorage storage, Clock clock) {
        this(id, store, renewals, storage, clock, System::nanoTime);
    }

    TestNode(
            String id,
            EtcdStore store,
            EtcdStore renewals,
            TestStorage storage,
            Clock clock,
            LongSupplier nanoTime) {
        this.store = new HookedStore(store);
        module =
                new DefaultClusterModule(
                        new ClusterConfig("test", id, id + ".test", 9_000, TIME_WHEELS),
                        this.store,
                        renewals,
                        storage.plugin(),
                        List.of(this),
                        metrics,
                        clock,
                        nanoTime);
    }

    /** Starts like the server does. */
    void start() {
        module.membership().start();
        module.controller().start();
        module.membership().updateStatus(NodeStatus.READY);
    }

    boolean active() {
        return module.controller().active();
    }

    LocalNode local() {
        return module.view().localNode().orElseThrow();
    }

    @Override
    public void onAcquired(Leadership leadership, SwitchReason reason) {
        String takeover = "+" + leadership.twId() + "@" + leadership.epoch();
        reasons.put(takeover, reason);
        events.add(takeover);
        takingOver.run();
    }

    @Override
    public void onLost(String twId, long epoch) {
        events.add("-" + twId + "@" + epoch);
    }

    @Override
    public void close() {
        module.close();
    }
}
