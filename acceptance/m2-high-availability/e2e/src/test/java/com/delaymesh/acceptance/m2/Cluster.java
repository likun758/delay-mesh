// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/** Nodes in their own processes, each with its own connection to ETCD that can be cut. */
final class Cluster implements AutoCloseable {
    private static final Set<String> FIRST = Set.of("1", "2", "3", "4");

    final String name = Node.cluster();
    final List<Node> nodes = new ArrayList<>();
    private final Map<String, TcpProxy> proxies = new TreeMap<>();
    private final EtcdStore etcd = Services.etcd(name);
    private final Map<String, String> settings;
    private final String heap;

    /** The first node leads all time wheels, because it is alone when they are created. */
    Cluster(int size) {
        this(size, Map.of());
    }

    Cluster(int size, Map<String, String> settings) {
        this(size, settings, "256m");
    }

    Cluster(int size, Map<String, String> settings, String heap) {
        this.heap = heap;
        this.settings = Map.copyOf(settings);
        try {
            start(size);
        } catch (RuntimeException | AssertionError e) {
            // The test never gets this object, so that nobody else would end the processes.
            close();
            throw e;
        }
    }

    private void start(int size) {
        for (int i = 1; i <= size; i++) {
            Node node = add();
            if (i == 1) {
                node.ready();
            }
        }
        nodes.forEach(Node::ready);
    }

    /** Starts one more node. */
    Node add() {
        String id = id(nodes.size() + 1);
        try {
            TcpProxy proxy = new TcpProxy(Services.etcdPort());
            proxies.put(id, proxy);
            Node node = new Node(name, id).heap(heap);
            settings.forEach(node::with);
            node.with("DELAYMESH_ETCD_ENDPOINTS", "http://127.0.0.1:" + proxy.port());
            nodes.add(node);
            return node.start();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    Node node(int number) {
        return nodes.get(number - 1);
    }

    static String id(int number) {
        return "node-" + number;
    }

    void refuseEtcd(int number, boolean value) {
        proxies.get(id(number)).refuse(value);
    }

    /** The first time wheels. Iteration 11 adds more when there are more nodes. */
    Map<String, TimeWheelRecord> wheels() {
        Map<String, TimeWheelRecord> wheels = allWheels();
        wheels.keySet().retainAll(FIRST);
        return wheels;
    }

    Map<String, TimeWheelRecord> allWheels() {
        Map<String, TimeWheelRecord> wheels = new TreeMap<>();
        etcd.readAll()
                .entries()
                .forEach((key, entry) -> {
                    if (key.startsWith("timewheels/")) {
                        wheels.put(
                                key.substring("timewheels/".length()),
                                TimeWheelRecord.parse(entry.value()));
                    }
                });
        return wheels;
    }

    /** The Leader and the epoch of each time wheel. */
    Map<String, String> leaders() {
        Map<String, String> leaders = new TreeMap<>();
        wheels().forEach((id, wheel) -> leaders.put(id, wheel.leader() + "@" + wheel.epoch()));
        return leaders;
    }

    RingRecord ring() {
        return RingRecord.parse(etcd.readAll().entries().get("ring").value());
    }

    /** Whether there is another ring, all of whose time wheels must be running at that moment. */
    boolean published(long version) {
        Map<String, EtcdEntry> all = etcd.readAll().entries();
        RingRecord ring = RingRecord.parse(all.get("ring").value());
        if (ring.version() == version) {
            return false;
        }
        for (String id : ring.twIds()) {
            TimeWheelRecord wheel = TimeWheelRecord.parse(all.get("timewheels/" + id).value());
            assertEquals(TimeWheelLifecycle.ACTIVE, wheel.lifecycle(), id);
            assertEquals(TimeWheelStatus.RUNNING, wheel.status(), id);
        }
        return true;
    }

    /** Whether there are so many time wheels, all running, and as many on each of these nodes. */
    boolean balanced(int count, int... numbers) {
        Map<String, Integer> leaders = new TreeMap<>();
        for (TimeWheelRecord wheel : allWheels().values()) {
            if (wheel.lifecycle() != TimeWheelLifecycle.ACTIVE
                    || wheel.status() != TimeWheelStatus.RUNNING) {
                return false;
            }
            leaders.merge(wheel.leader(), 1, Integer::sum);
        }
        Map<String, Integer> expected = new TreeMap<>();
        for (int number : numbers) {
            expected.put(id(number), count / numbers.length);
        }
        return leaders.equals(expected);
    }

    boolean registered(int number) {
        return etcd.readAll().entries().containsKey("nodes/" + id(number));
    }

    /** Another number means that the lease of the node has expired in between. */
    long registration(int number) {
        return etcd.readAll().entries().get("nodes/" + id(number)).createRevision();
    }

    /** Returns 0 if there is none. */
    int controller() {
        EtcdSnapshot snapshot = etcd.readAll();
        for (int i = 1; i <= nodes.size(); i++) {
            if (snapshot.entries().containsKey("controller")
                    && snapshot.entries().get("controller").value().contains(id(i))) {
                return i;
            }
        }
        return 0;
    }

    /** Whether a node leads none of the first time wheels any more, and they run somewhere. */
    boolean takenFrom(int number) {
        return takenFrom(number, wheels());
    }

    /** The same for all time wheels. */
    boolean allTakenFrom(int number) {
        return takenFrom(number, allWheels());
    }

    private static boolean takenFrom(int number, Map<String, TimeWheelRecord> wheels) {
        return wheels.values().stream()
                .allMatch(wheel ->
                        wheel.status() == TimeWheelStatus.RUNNING
                                && !id(number).equals(wheel.leader()));
    }

    void untilRunning() {
        Waiting.until(20, () -> takenFrom(0));
    }

    /** Gives time wheels to a node, as an earlier failure would have done. */
    void lead(int number, List<String> wheels) {
        for (String id : wheels) {
            // The Controller can change the same time wheel at the same time.
            Waiting.until(10, () -> lead(number, id));
        }
        untilRunning();
    }

    private boolean lead(int number, String id) {
        EtcdSnapshot snapshot = etcd.readAll();
        NodeRecord node = NodeRecord.parse(snapshot.entries().get("nodes/" + id(number)).value());
        EtcdEntry entry = snapshot.entries().get("timewheels/" + id);
        TimeWheelRecord old = TimeWheelRecord.parse(entry.value());
        TimeWheelRecord next =
                new TimeWheelRecord(
                        id(number),
                        node.instanceId(),
                        null,
                        old.hashTag(),
                        old.epoch() + 1,
                        TimeWheelStatus.SWITCHING,
                        SwitchReason.FAILOVER,
                        old.lifecycle(),
                        old.unknown());
        return etcd.commit(
                List.of(new Condition.Unchanged(entry.key(), entry.modRevision())),
                List.of(new Write.Put(entry.key(), next.toJson(), 0)));
    }

    /** One time wheel for each of the others, and the rest for the first node. */
    void spread() {
        for (int i = 2; i <= nodes.size(); i++) {
            lead(i, List.of(Integer.toString(i)));
        }
    }

    /** Waits, and returns how long it took from the given time. */
    static long since(long start, int seconds, BooleanSupplier condition) {
        long left = seconds * 1_000L - (System.currentTimeMillis() - start);
        assertTrue(left > 0, "too late to wait");
        Waiting.until((int) (left / 1_000) + 1, condition);
        return System.currentTimeMillis() - start;
    }

    @Override
    public void close() {
        nodes.forEach(Node::end);
        nodes.forEach(Node::close);
        for (TcpProxy proxy : proxies.values()) {
            try {
                proxy.close();
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
        etcd.close();
    }
}
