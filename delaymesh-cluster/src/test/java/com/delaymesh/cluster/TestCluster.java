// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.InMemoryEtcd;
import com.delaymesh.cluster.etcd.InMemoryEtcdStore;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.TimeWheelLifecycle;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/** Several nodes with an ETCD in memory. */
final class TestCluster implements AutoCloseable {
    final InMemoryEtcd etcd = new InMemoryEtcd();
    final TestStorage storage = new TestStorage();
    final ManualClock clock = new ManualClock();

    /** Makes the time that the nodes measure pass faster. */
    final AtomicLong skippedNanos = new AtomicLong();

    /** Called each time that a node reads the time it measures, which may wait. */
    volatile Runnable readingTime = () -> {};

    private final InMemoryEtcdStore reader = etcd.open();
    private final List<TestNode> nodes = new ArrayList<>();
    private final Map<TestNode, List<InMemoryEtcdStore>> connections = new HashMap<>();

    TestNode node(String id) {
        InMemoryEtcdStore store = etcd.open();
        InMemoryEtcdStore renewals = etcd.open();
        TestNode node =
                new TestNode(
                        id,
                        store,
                        renewals,
                        storage,
                        clock,
                        () -> {
                            readingTime.run();
                            return System.nanoTime() + skippedNanos.get();
                        });
        nodes.add(node);
        connections.put(node, List.of(store, renewals));
        return node;
    }

    TestNode start(String id) {
        TestNode node = node(id);
        node.start();
        return node;
    }

    void setConnected(TestNode node, boolean value) {
        connections.get(node).forEach(store -> store.setConnected(value));
    }

    /** Waits until all nodes know what is in ETCD now, which they learn a moment later. */
    void awaitUpToDate() {
        Await.until(
                "all nodes are up to date",
                () ->
                        connections.values().stream()
                                .flatMap(List::stream)
                                .allMatch(InMemoryEtcdStore::isUpToDate));
    }

    /** Ends a node like a process that is killed: ETCD notices it when the lease expires. */
    void kill(TestNode node, String id) {
        setConnected(node, false);
        if (state().nodes().containsKey(id)) {
            etcd.expire(EtcdKeys.node(id));
        }
        node.close();
    }

    /**
     * Lets the nodes measure more time than has passed. They notice it with the next change. What
     * is in ETCD now must not seem to arrive that much later.
     */
    void skip(Duration duration) {
        awaitUpToDate();
        skippedNanos.addAndGet(duration.toNanos());
    }

    /** Returns the value of a key that exists. */
    String value(String key) {
        return reader.readAll().entries().get(key).value();
    }

    ClusterState state() {
        return new ClusterState(reader.readAll());
    }

    Map<String, TimeWheelRecord> timeWheels() {
        Map<String, TimeWheelRecord> all = new TreeMap<>();
        state().timeWheels().forEach((twId, timeWheel) -> all.put(twId, timeWheel.value()));
        return all;
    }

    void put(String twId, TimeWheelRecord timeWheel) {
        etcd.put(EtcdKeys.timeWheel(twId), timeWheel.toJson());
    }

    boolean isRunning() {
        ClusterState state = state();
        return !state.timeWheels().isEmpty()
                && state.timeWheels().values().stream()
                        .map(Versioned::value)
                        .allMatch(timeWheel ->
                                timeWheel.lifecycle() == TimeWheelLifecycle.ACTIVE
                                        && timeWheel.status() == TimeWheelStatus.RUNNING
                                        && state.hasValidLeader(timeWheel));
    }

    void awaitRunning() {
        Await.until("all time wheels are running", this::isRunning);
    }

    /** Waits for the first time wheels, which must have been created exactly once. */
    void awaitFirstTimeWheels() {
        awaitRunning();
        ClusterState state = state();
        assertEquals(TestNode.TIME_WHEELS, state.timeWheels().size());
        assertEquals(TestNode.TIME_WHEELS + 1L, state.nextNumber().value());
        assertEquals(1, state.ring().value().version());
        assertEquals(List.copyOf(state.timeWheels().keySet()), state.ring().value().twIds());
        Map<String, String> saved = new TreeMap<>();
        storage.loadMeta().timeWheels().forEach(t -> saved.put(t.twId(), t.hashTag()));
        Map<String, String> expected = new TreeMap<>();
        timeWheels().forEach((twId, timeWheel) -> expected.put(twId, timeWheel.hashTag()));
        assertEquals(expected, saved);
    }

    void awaitEpochs(long epoch) {
        Await.until(
                "epoch " + epoch,
                () ->
                        isRunning()
                                && timeWheels().values().stream()
                                        .allMatch(t -> t.epoch() == epoch));
    }

    @Override
    public void close() {
        nodes.forEach(TestNode::close);
        reader.close();
    }
}
