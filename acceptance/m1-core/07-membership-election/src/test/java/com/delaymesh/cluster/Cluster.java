// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/** Several nodes in one process, with one storage. */
final class Cluster implements AutoCloseable {
    static final Duration LIMIT = Duration.ofSeconds(20);

    final String name = "test-" + UUID.randomUUID().toString().substring(0, 8);
    final String prefix = "/delaymesh/" + name + "/";
    final StoragePlugin storage = new InMemoryStoragePlugin();

    /** What the nodes use. */
    final FaultyStorage faulty = new FaultyStorage(storage);

    final List<Node> nodes = new ArrayList<>();
    private long start = Etcd.revision() + 1;

    int timeWheels = 4;

    Cluster() {
        storage.init(
                new PluginContext() {
                    @Override
                    public String clusterName() {
                        return name;
                    }

                    @Override
                    public Map<String, String> config() {
                        return Map.of();
                    }

                    @Override
                    public Clock clock() {
                        return Clock.systemUTC();
                    }
                });
    }

    Node node(String id, LeadershipListener... more) {
        Node node = new Node(id, more);
        nodes.add(node);
        return node;
    }

    /** Starts a node like the server does, and reports it as ready. */
    Node start(String id, LeadershipListener... more) {
        Node node = node(id, more);
        node.start();
        return node;
    }

    Map<String, TimeWheelRecord> wheels() {
        Map<String, TimeWheelRecord> wheels = new TreeMap<>();
        Etcd.read(prefix + "timewheels/")
                .forEach((id, json) -> wheels.put(id, TimeWheelRecord.parse(json)));
        return wheels;
    }

    RingRecord ring() {
        String json = Etcd.read(prefix).get("ring");
        return json == null ? new RingRecord(0, List.of()) : RingRecord.parse(json);
    }

    long nextNumber() {
        return Long.parseLong(Etcd.read(prefix).get("config/next_tw_id"));
    }

    boolean running() {
        Map<String, String> registered = Etcd.read(prefix + "nodes/");
        Map<String, TimeWheelRecord> wheels = wheels();
        return !wheels.isEmpty()
                && wheels.values().stream()
                        .allMatch(wheel ->
                                wheel.lifecycle() == TimeWheelLifecycle.ACTIVE
                                        && wheel.status() == TimeWheelStatus.RUNNING
                                        && registered
                                                .getOrDefault(wheel.leader(), "")
                                                .contains(wheel.leaderInstance()));
    }

    void waitUntilRunning() {
        Waiting.until(LIMIT, this::running, "all time wheels are running");
    }

    /** Checks the state after the initialization, which must have happened exactly once. */
    void checkFirstTimeWheels() {
        waitUntilRunning();
        assertEquals(timeWheels, wheels().size());
        assertEquals(timeWheels + 1L, nextNumber());
        assertEquals(1, ring().version());
        assertEquals(timeWheels, ring().twIds().size());
        assertEquals(timeWheels, storage.loadMeta().timeWheels().size());
        wheels().forEach((id, wheel) ->
                assertEquals(
                        wheel.hashTag(),
                        storage.loadMeta().timeWheels().stream()
                                .filter(meta -> meta.twId().equals(id))
                                .findFirst()
                                .orElseThrow()
                                .hashTag()));
    }

    /** The history before a loss of data has nothing to do with the one after it. */
    void loseHistory() {
        History.check(prefix, start);
        Etcd.deleteAll(prefix);
        start = Etcd.revision() + 1;
    }

    /** Stops all nodes, which no longer are part of the cluster. */
    void stopNodes() {
        nodes.forEach(Node::close);
        nodes.clear();
    }

    @Override
    public void close() {
        stopNodes();
        History.check(prefix, start);
        Etcd.deleteAll(prefix);
        storage.close();
    }

    final class Node implements LeadershipListener, AutoCloseable {
        final String id;
        final TcpProxy proxy;
        final FaultyStore store;
        final Metrics metrics = new Metrics();
        final ClusterModule module;

        /** What this node was told, such as {@code +1@2} for time wheel 1 in epoch 2. */
        final List<String> events = new CopyOnWriteArrayList<>();

        private boolean closed;

        Node(String id, LeadershipListener... more) {
            this.id = id;
            try {
                proxy = new TcpProxy(Etcd.port());
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            store = new FaultyStore(Etcd.open(name, proxy.port()));
            List<LeadershipListener> listeners = new ArrayList<>(List.of(this));
            listeners.addAll(List.of(more));
            module =
                    new DefaultClusterModule(
                            new ClusterConfig(name, id, id + ".test", 9000, timeWheels),
                            store,
                            Etcd.open(name, proxy.port()),
                            faulty.plugin,
                            listeners,
                            metrics,
                            Clock.systemUTC());
        }

        void start() {
            module.membership().start();
            module.controller().start();
            module.membership().updateStatus(NodeStatus.READY);
        }

        String instance() {
            return module.view().localNode().orElseThrow().instanceId();
        }

        boolean active() {
            return module.controller().active();
        }

        /** Like the end of the process: nothing is written any more, and the lease expires. */
        void crash() {
            String key = prefix + "nodes/" + id;
            proxy.refuse(true);
            Etcd.expire(key);
            close();
        }

        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            assertEquals(id, leadership.leader().nodeId());
            events.add("+" + leadership.twId() + "@" + leadership.epoch());
        }

        @Override
        public void onLost(String twId, long epoch) {
            events.add("-" + twId + "@" + epoch);
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            module.close();
            try {
                proxy.close();
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
