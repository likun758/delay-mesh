// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.SwitchReason;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/** Nodes in their own processes, each with its own connection to ETCD that can be cut. */
final class Cluster implements AutoCloseable {
    private static final Set<String> FIRST =
            Set.of("timewheels/1", "timewheels/2", "timewheels/3", "timewheels/4");

    final String name = Node.cluster();
    final List<Node> nodes = new ArrayList<>();
    private final Map<String, TcpProxy> proxies = new TreeMap<>();
    private final EtcdStore etcd = Services.etcd(name);

    /** The first node leads all time wheels, because it is alone when they are created. */
    Cluster(int size) {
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
            String id = "node-" + i;
            try {
                TcpProxy proxy = new TcpProxy(Services.etcdPort());
                proxies.put(id, proxy);
                Node node =
                        new Node(name, id)
                                .with(
                                        "DELAYMESH_ETCD_ENDPOINTS",
                                        "http://127.0.0.1:" + proxy.port());
                nodes.add(node);
                node.start();
                if (i == 1) {
                    node.ready();
                }
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
        nodes.forEach(Node::ready);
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
        Map<String, TimeWheelRecord> wheels = new TreeMap<>();
        etcd.readAll()
                .entries()
                .forEach((key, entry) -> {
                    if (FIRST.contains(key)) {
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

    boolean registered(int number) {
        return etcd.readAll().entries().containsKey("nodes/" + id(number));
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

    /** Whether a node leads nothing any more, and everything runs somewhere. */
    boolean takenFrom(int number) {
        return wheels().values().stream()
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
