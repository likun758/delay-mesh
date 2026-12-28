// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.failover;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.ClusterConfig;
import com.delaymesh.cluster.ClusterMembership;
import com.delaymesh.cluster.ClusterModule;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.function.Predicate;

/** Several nodes in one process, with one storage. The first one leads all four time wheels. */
final class Cluster implements AutoCloseable {
    static final Duration LIMIT = Duration.ofSeconds(20);

    /** For what has to happen at once, on a slow computer. */
    static final Duration SOON = Duration.ofSeconds(5);

    private static final int TIME_WHEELS = 4;

    private final String name = "test-" + UUID.randomUUID().toString().substring(0, 8);
    private final String prefix = "/delaymesh/" + name + "/";
    private final StoragePlugin storage = new InMemoryStoragePlugin();
    private final List<Node> nodes = new ArrayList<>();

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

    /** Starts a node like the server does, and waits until everything is running. */
    Node start(String id) {
        return start(id, true);
    }

    Node start(String id, boolean wait) {
        Node node = new Node(id);
        nodes.add(node);
        node.module.membership().start();
        node.module.controller().start();
        node.report(NodeStatus.READY);
        if (wait) {
            until(
                    LIMIT,
                    wheel ->
                            wheel.lifecycle() == TimeWheelLifecycle.ACTIVE
                                    && wheel.status() == TimeWheelStatus.RUNNING);
        }
        return node;
    }

    /** The first time wheels. Iteration 11 adds more when there are more nodes. */
    Map<String, TimeWheelRecord> wheels() {
        Map<String, String> found = Etcd.read(prefix + "timewheels/");
        Map<String, TimeWheelRecord> wheels = new TreeMap<>();
        for (int i = 1; i <= TIME_WHEELS; i++) {
            String json = found.get(Integer.toString(i));
            if (json != null) {
                wheels.put(Integer.toString(i), TimeWheelRecord.parse(json));
            }
        }
        return wheels;
    }

    TimeWheelRecord wheel(int number) {
        return wheels().get(Integer.toString(number));
    }

    Map<String, NodeRecord> registered() {
        Map<String, NodeRecord> registered = new TreeMap<>();
        Etcd.read(prefix + "nodes/")
                .forEach((id, json) -> registered.put(id, NodeRecord.parse(json)));
        return registered;
    }

    private void write(int number, TimeWheelRecord wheel) {
        Etcd.put(prefix + "timewheels/" + number, wheel.toJson());
    }

    /**
     * Two time wheels each. They are chosen so that the rules of iteration 11 keep them, and that
     * the node with the fewest Leaders is another one.
     */
    void followers(Node ofTheFirst, Node ofTheOthers) {
        Map<Integer, String> wanted = new TreeMap<>();
        for (int i = 1; i <= TIME_WHEELS; i++) {
            wanted.put(i, i <= 2 ? ofTheFirst.id : ofTheOthers.id);
        }
        // The Controller may be assigning them as well, since iteration 11.
        Waiting.until(
                LIMIT,
                () -> {
                    wanted.forEach(this::follower);
                    Waiting.sleep(300);
                    return wanted.entrySet().stream()
                            .allMatch(e -> e.getValue().equals(wheel(e.getKey()).follower()));
                },
                () -> "the time wheels are " + wheels());
    }

    void follower(int number, String follower) {
        TimeWheelRecord old = wheel(number);
        if (follower.equals(old.follower())) {
            return;
        }
        write(
                number,
                new TimeWheelRecord(
                        old.leader(),
                        old.leaderInstance(),
                        follower,
                        old.hashTag(),
                        old.epoch(),
                        old.status(),
                        old.switchReason(),
                        old.lifecycle(),
                        old.unknown()));
    }

    /** Nobody can become the Controller until {@link #allowControllers} is called. */
    void preventControllers() {
        Etcd.put(prefix + "controller", "\"nobody\"");
    }

    void allowControllers() {
        Etcd.deleteAll(prefix + "controller");
    }

    /** Moves a time wheel, as an earlier failure would have done. */
    void lead(int number, Node leader) {
        TimeWheelRecord old = wheel(number);
        write(
                number,
                new TimeWheelRecord(
                        leader.id,
                        leader.instance(),
                        null,
                        old.hashTag(),
                        old.epoch() + 1,
                        TimeWheelStatus.SWITCHING,
                        SwitchReason.FAILOVER,
                        old.lifecycle(),
                        old.unknown()));
        until(SOON, wheel -> wheel.status() == TimeWheelStatus.RUNNING);
    }

    /** Waits until all time wheels are in the same state. */
    void until(Duration limit, Predicate<TimeWheelRecord> condition) {
        Waiting.until(
                limit,
                () -> {
                    Map<String, TimeWheelRecord> wheels = wheels();
                    return wheels.size() == TIME_WHEELS
                            && wheels.values().stream().allMatch(condition);
                },
                () -> "the time wheels are " + wheels());
    }

    /** Waits until all time wheels run somewhere else than on this node. */
    void untilTakenFrom(Node former, Duration limit) {
        until(
                limit,
                wheel ->
                        wheel.status() == TimeWheelStatus.RUNNING
                                && !former.id.equals(wheel.leader()));
    }

    /** Checks who leads a time wheel, how often it has changed, and why it did so last. */
    void check(int number, String leader, long epoch, SwitchReason reason) {
        TimeWheelRecord wheel = wheel(number);
        String found = number + ": " + wheel;
        assertEquals(leader, wheel.leader(), found);
        assertEquals(epoch, wheel.epoch(), found);
        assertEquals(reason, wheel.switchReason(), found);
    }

    @Override
    public void close() {
        nodes.forEach(node -> node.blocked.countDown());
        nodes.forEach(Node::close);
        Etcd.deleteAll(prefix);
        storage.close();
    }

    final class Node implements LeadershipListener, AutoCloseable {
        final String id;
        final Metrics metrics = new Metrics();

        /** What this node was told, such as {@code +1@2 PLANNED} or {@code -1@2}. */
        final List<String> events = new CopyOnWriteArrayList<>();

        /** Taking over fails while this is set. */
        volatile boolean failing;

        /** Taking over waits for this. */
        volatile CountDownLatch blocked = new CountDownLatch(0);

        private final TcpProxy proxy;
        private final ClusterModule module;
        private boolean closed;

        private Node(String id) {
            this.id = id;
            try {
                proxy = new TcpProxy(Etcd.port());
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            module =
                    ClusterModule.create(
                            new ClusterConfig(name, id, id + ".test", 9000, TIME_WHEELS),
                            new EtcdConfig(List.of("http://127.0.0.1:" + proxy.port()), null, null),
                            storage,
                            List.of(this),
                            metrics,
                            Clock.systemUTC());
        }

        ClusterMembership membership() {
            return module.membership();
        }

        String instance() {
            return module.view().localNode().orElseThrow().instanceId();
        }

        boolean active() {
            return module.controller().active();
        }

        void closeController() {
            module.controller().close();
        }

        /** Reports a status, and waits until everybody can see it. */
        void report(NodeStatus status) {
            membership().updateStatus(status);
            Waiting.until(LIMIT, () -> this.status() == status, () -> "registered " + registered());
        }

        NodeStatus status() {
            NodeRecord record = registered().get(id);
            return record == null ? null : record.status();
        }

        boolean drain(int seconds) {
            try {
                return membership().drain(Duration.ofSeconds(seconds));
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }

        CompletableFuture<Boolean> drainInBackground(int seconds) {
            return CompletableFuture.supplyAsync(
                    () -> drain(seconds), task -> Thread.ofVirtual().start(task));
        }

        /** Cuts the connections to ETCD and ends the lease, without waiting for it to expire. */
        void disconnect() {
            proxy.refuse(true);
            Etcd.expire(prefix + "nodes/" + id);
        }

        /** Ends the lease of a node that stays connected, as if it had been paused. */
        void expire() {
            Etcd.expire(prefix + "nodes/" + id);
        }

        void connect() {
            proxy.refuse(false);
        }

        void cut() {
            proxy.refuse(true);
        }

        /** Like the end of the process: nothing is written any more, and the lease has expired. */
        void crash() {
            disconnect();
            blocked.countDown();
            // Without ETCD this takes a while, which must not delay the test.
            Thread.ofVirtual().start(this::close);
        }

        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            events.add("+" + leadership.twId() + "@" + leadership.epoch() + " " + reason);
            if (failing) {
                throw new IllegalStateException("cannot take over");
            }
            try {
                blocked.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public void onLost(String twId, long epoch) {
            events.add("-" + twId + "@" + epoch);
        }

        @Override
        public synchronized void close() {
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
