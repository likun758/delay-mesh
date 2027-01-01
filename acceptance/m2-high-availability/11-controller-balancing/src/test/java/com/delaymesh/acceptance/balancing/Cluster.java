// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.balancing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.ClusterConfig;
import com.delaymesh.cluster.ClusterModule;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/** Several nodes in one process, with one storage. */
final class Cluster implements AutoCloseable {
    static final Duration LIMIT = Duration.ofSeconds(20);
    static final int PER_NODE = 4;

    private final String name = "test-" + UUID.randomUUID().toString().substring(0, 8);
    final String prefix = "/delaymesh/" + name + "/";
    final StoragePlugin storage = new InMemoryStoragePlugin();
    final List<Node> nodes = new CopyOnWriteArrayList<>();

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

    /** The first Controller restores them, so that a test need not wait for their creation. */
    void prepare(int timeWheels) {
        for (int i = 1; i <= timeWheels; i++) {
            storage.saveTimeWheel(new TimeWheelMeta("" + i, "tw" + i + "-0"), timeWheels + 1L);
        }
    }

    Node start(String id) {
        Node node = new Node(id);
        nodes.add(node);
        node.module.membership().start();
        node.module.controller().start();
        node.module.membership().updateStatus(NodeStatus.READY);
        Waiting.until(
                LIMIT,
                () -> Etcd.read(prefix + "nodes/").getOrDefault(id, "").contains("\"ready\""),
                () -> "the nodes are " + Etcd.read(prefix + "nodes/"));
        return node;
    }

    Node controller() {
        Waiting.until(
                LIMIT, () -> nodes.stream().anyMatch(Node::active), () -> "there is no Controller");
        return nodes.stream().filter(Node::active).findFirst().orElseThrow();
    }

    Map<String, TimeWheelRecord> wheels() {
        Map<String, TimeWheelRecord> wheels = new TreeMap<>();
        Etcd.read(prefix + "timewheels/")
                .forEach((id, json) -> wheels.put(id, TimeWheelRecord.parse(json)));
        return wheels;
    }

    Set<String> in(TimeWheelLifecycle lifecycle) {
        Set<String> found = new TreeSet<>();
        wheels().forEach((id, wheel) -> {
            if (wheel.lifecycle() == lifecycle) {
                found.add(id);
            }
        });
        return found;
    }

    RingRecord ring() {
        String json = Etcd.read(prefix).get("ring");
        return json == null ? new RingRecord(0, List.of()) : RingRecord.parse(json);
    }

    long nextNumber() {
        return Long.parseLong(Etcd.read(prefix).get("config/next_tw_id"));
    }

    /** Waits for another ring, all of whose time wheels must run when it is published. */
    RingRecord untilPublished(long version, Duration limit) {
        AtomicReference<RingRecord> published = new AtomicReference<>();
        Waiting.until(
                limit,
                () -> {
                    Map<String, String> all = Etcd.readWhenChanged(prefix, "ring");
                    RingRecord ring = RingRecord.parse(all.get("ring"));
                    if (ring.version() == version) {
                        return false;
                    }
                    for (String id : ring.twIds()) {
                        TimeWheelRecord wheel = TimeWheelRecord.parse(all.get("timewheels/" + id));
                        assertEquals(TimeWheelLifecycle.ACTIVE, wheel.lifecycle(), id);
                        assertEquals(TimeWheelStatus.RUNNING, wheel.status(), id);
                    }
                    published.set(ring);
                    return true;
                },
                () -> "the time wheels are " + wheels());
        return published.get();
    }

    void until(Duration limit, Predicate<Map<String, TimeWheelRecord>> condition) {
        Waiting.until(
                limit, () -> condition.test(wheels()), () -> "the time wheels are " + wheels());
    }

    /** Waits until there are so many active time wheels and no others, and all are running. */
    void untilActive(int count, Duration limit) {
        until(
                limit,
                wheels ->
                        wheels.size() == count
                                && wheels.values().stream()
                                        .allMatch(wheel ->
                                                wheel.lifecycle() == TimeWheelLifecycle.ACTIVE
                                                        && wheel.status()
                                                                == TimeWheelStatus.RUNNING));
    }

    /** How many time wheels each node leads or follows. */
    Map<String, Integer> count(Function<TimeWheelRecord, String> node) {
        Map<String, Integer> count = new TreeMap<>();
        wheels().values().forEach(wheel -> count.merge("" + node.apply(wheel), 1, Integer::sum));
        return count;
    }

    /** Section 6 of the spec, and that nothing is left over. */
    void check() {
        Map<String, TimeWheelRecord> wheels = wheels();
        assertEquals(in(TimeWheelLifecycle.ACTIVE), new TreeSet<>(ring().twIds()));
        Map<String, String> expected = new TreeMap<>();
        wheels.forEach((id, wheel) -> expected.put(id, wheel.hashTag()));
        Map<String, String> stored = storedHashTags();
        assertTrue(
                stored.entrySet().containsAll(expected.entrySet()),
                () -> "expected " + expected + ", but the storage has only " + stored);
        // A time wheel is deleted from ETCD first, and from the storage afterwards.
        Waiting.until(
                LIMIT,
                () -> expected.equals(storedHashTags()),
                () -> "expected " + expected + ", but the storage has " + storedHashTags());
        wheels.forEach((id, wheel) -> {
            assertTrue(Long.parseLong(id) < nextNumber(), id);
            assertTrue(wheel.leader() == null || !wheel.leader().equals(wheel.follower()), id);
        });
    }

    private Map<String, String> storedHashTags() {
        Map<String, String> tags = new TreeMap<>();
        storage.loadMeta().timeWheels().forEach(meta -> tags.put(meta.twId(), meta.hashTag()));
        return tags;
    }

    /** Creates a message like the time wheel does, with the current epoch. */
    MessageRef create(String twId, long number, Duration delay) {
        MessageRef ref = MessageRef.of(twId, number);
        long now = System.currentTimeMillis();
        CreateCommand command =
                new CreateCommand(
                        ref,
                        "http",
                        "{}",
                        "example.com",
                        new byte[] {1},
                        null,
                        now,
                        now + delay.toMillis(),
                        null,
                        null);
        storage.create(command, storage.currentEpoch(twId));
        return ref;
    }

    @Override
    public void close() {
        List<Thread> closing = new ArrayList<>();
        nodes.forEach(node -> closing.add(Thread.ofVirtual().start(node::close)));
        for (Thread thread : closing) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
        Etcd.deleteAll(prefix);
        storage.close();
    }

    /** One process of the server, whose time wheels only take over. */
    final class Node implements LeadershipListener, AutoCloseable {
        final String id;

        /** What this node was told, such as {@code +1@2} for time wheel 1 in epoch 2. */
        final List<String> events = new CopyOnWriteArrayList<>();

        /** Is told the operation on the storage and the time wheel, before and after it. */
        volatile BiConsumer<String, String> before = (operation, twId) -> {};

        volatile BiConsumer<String, String> after = (operation, twId) -> {};

        final ClusterModule module;

        /** Runs when a time wheel is about to be taken over. */
        volatile Consumer<String> acquiring = twId -> {};

        private final List<String> refused = new CopyOnWriteArrayList<>();
        private final TcpProxy proxy;
        private volatile boolean dead;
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
                            new ClusterConfig(name, id, id + ".test", 9000, PER_NODE),
                            new EtcdConfig(List.of("http://127.0.0.1:" + proxy.port()), null, null),
                            observed(),
                            List.of(this),
                            new Metrics(),
                            Clock.systemUTC());
        }

        private StoragePlugin observed() {
            return (StoragePlugin)
                    Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[] {StoragePlugin.class},
                            (proxy, method, arguments) -> {
                                String twId =
                                        arguments == null
                                                ? ""
                                                : arguments[0] instanceof TimeWheelMeta meta
                                                        ? meta.twId()
                                                        : arguments[0].toString();
                                before.accept(method.getName(), twId);
                                if (dead) {
                                    throw new IllegalStateException("the process has ended");
                                }
                                Object result;
                                try {
                                    result = method.invoke(storage, arguments);
                                } catch (InvocationTargetException e) {
                                    throw e.getCause();
                                }
                                after.accept(method.getName(), twId);
                                return result;
                            });
        }

        ClusterAdmin admin() {
            return module.admin();
        }

        boolean active() {
            return !dead && module.controller().active();
        }

        void cut() {
            proxy.refuse(true);
        }

        void connect() {
            proxy.refuse(false);
        }

        /** Like the end of the process: nothing is written any more, and the lease has expired. */
        void crash() {
            dead = true;
            proxy.refuse(true);
            Etcd.expire(prefix + "nodes/" + id);
            // Without ETCD this takes a while, which must not delay the test.
            Thread.ofVirtual().start(this::close);
        }

        /** How often a time wheel could not be taken over. */
        long refusals() {
            return refused.size();
        }

        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            if (dead) {
                throw new IllegalStateException("the process has ended");
            }
            acquiring.accept(leadership.twId());
            try {
                storage.takeOver(leadership.twId(), leadership.epoch());
            } catch (RuntimeException e) {
                refused.add(leadership.twId() + "@" + leadership.epoch());
                throw e;
            }
            events.add("+" + leadership.twId() + "@" + leadership.epoch());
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
