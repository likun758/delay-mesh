// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.cluster.etcd.EtcdTimeoutException;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Check 13, and what a node must not do after it has lost its registration. */
class FaultsTest {
    private final Cluster cluster = new Cluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    /** The first matching transaction fails without any effect, and the connection stays up. */
    private static AtomicBoolean failOnce(Node node, Predicate<FaultyStore.Commit> matching) {
        AtomicBoolean failed = new AtomicBoolean();
        node.store.before =
                commit -> {
                    if (matching.test(commit) && failed.compareAndSet(false, true)) {
                        throw new EtcdTimeoutException("fault", null);
                    }
                };
        return failed;
    }

    private static boolean writes(FaultyStore.Commit commit, String prefix, String text) {
        return commit.writes().stream()
                .anyMatch(write ->
                        write instanceof Write.Put put
                                && put.key().startsWith(prefix)
                                && put.value().contains(text));
    }

    private int workerId(Node node) {
        return node.module.view().localNode().orElseThrow().workerId();
    }

    private void unassign(String twId, Map<String, Object> unknown) {
        TimeWheelRecord wheel = cluster.wheels().get(twId);
        Etcd.put(
                cluster.prefix + "timewheels/" + twId,
                new TimeWheelRecord(
                                null,
                                null,
                                null,
                                wheel.hashTag(),
                                wheel.epoch(),
                                TimeWheelStatus.UNASSIGNED,
                                wheel.switchReason(),
                                wheel.lifecycle(),
                                unknown)
                        .toJson());
    }

    @Test
    void confirmsTheTakeoverAgain() {
        cluster.timeWheels = 1;
        Node node = cluster.node("a");
        AtomicBoolean failed = failOnce(node, commit -> writes(commit, "timewheels/", "running"));
        node.start();
        cluster.waitUntilRunning();
        assertTrue(failed.get());
        assertEquals(List.of("+1@1"), node.events);
    }

    @Test
    void reportsTheStatusAgain() {
        Node node = cluster.node("a");
        node.module.membership().start();
        AtomicBoolean failed = failOnce(node, commit -> commit.changes("nodes/"));
        node.module.membership().updateStatus(NodeStatus.READY);
        Waiting.until(
                Cluster.LIMIT,
                () -> Etcd.read(cluster.prefix).get("nodes/a").contains("\"ready\""),
                "ready");
        assertTrue(failed.get());
    }

    @Test
    void savesTheMetadataAgain() {
        AtomicBoolean failed = new AtomicBoolean();
        cluster.faulty.before =
                operation -> {
                    if (operation.equals("saveTimeWheel") && failed.compareAndSet(false, true)) {
                        throw new StorageUnavailableException("fault", null);
                    }
                };
        cluster.start("a");
        cluster.checkFirstTimeWheels();
        assertTrue(failed.get());
    }

    /** The former Controller has created time wheels that the storage does not know. */
    @Test
    void anotherControllerSavesTheMetadata() {
        AtomicBoolean failed = new AtomicBoolean();
        cluster.faulty.before =
                operation -> {
                    if (operation.equals("saveTimeWheel")) {
                        failed.set(true);
                        throw new StorageUnavailableException("fault", null);
                    }
                };
        Node first = cluster.start("a");
        Waiting.until(Cluster.LIMIT, failed::get, "created");
        first.crash();
        assertEquals(0, cluster.storage.loadMeta().timeWheels().size());
        cluster.faulty.before = operation -> {};
        cluster.start("b");
        cluster.checkFirstTimeWheels();
    }

    @Test
    void registersItsWorkerIdAgain() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        int worker = workerId(node);
        Etcd.expire(cluster.prefix + "nodes/a");
        Waiting.until(
                Cluster.LIMIT,
                () -> Etcd.read(cluster.prefix + "nodes/").containsKey("a"),
                "registered again");
        assertEquals(
                Set.of(Integer.toString(worker)), Etcd.read(cluster.prefix + "workers/").keySet());
        // It still belongs to the lease of the node.
        node.crash();
        assertEquals(Set.of(), Etcd.read(cluster.prefix + "workers/").keySet());
    }

    @Test
    void takesAnotherWorkerIdWhenItsOwnIsInUse() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        int worker = workerId(node);
        node.proxy.refuse(true);
        Etcd.expire(cluster.prefix + "nodes/a");
        Etcd.put(cluster.prefix + "workers/" + worker, "\"z\"");
        node.proxy.refuse(false);
        Waiting.until(Cluster.LIMIT, () -> workerId(node) != worker, "another number");
        Waiting.until(
                Cluster.LIMIT,
                () -> Etcd.read(cluster.prefix + "nodes/").containsKey("a"),
                "registered again");
        assertEquals("\"z\"", Etcd.read(cluster.prefix + "workers/").get("" + worker));
        assertEquals("\"a\"", Etcd.read(cluster.prefix + "workers/").get("" + workerId(node)));
    }

    /** Another node takes the number between choosing and writing it. */
    @Test
    void neverOverwritesAWorkerId() {
        Node node = cluster.node("a");
        AtomicReference<String> taken = new AtomicReference<>();
        node.store.before =
                commit ->
                        commit.writes().stream()
                                .map(FaultyStore::key)
                                .filter(key -> key.startsWith("workers/"))
                                .findFirst()
                                .ifPresent(key -> {
                                    if (taken.compareAndSet(null, key)) {
                                        Etcd.put(cluster.prefix + key, "\"z\"");
                                    }
                                });
        node.start();
        assertEquals("\"z\"", Etcd.read(cluster.prefix).get(taken.get()));
        assertNotEquals(taken.get(), "workers/" + workerId(node));
        cluster.waitUntilRunning();
    }

    @Test
    void aFormerControllerDoesNotRemoveTheNextOne() {
        Node first = cluster.start("a");
        cluster.waitUntilRunning();
        Node second = cluster.start("b");
        first.proxy.refuse(true);
        Etcd.expire(cluster.prefix + "nodes/a");
        Waiting.until(Cluster.LIMIT, second::active, "elected");
        first.proxy.refuse(false);
        Waiting.until(Cluster.LIMIT, first.module.membership()::connected, "connected again");
        first.module.controller().close();
        Waiting.sleep(500);
        assertEquals("\"b\"", Etcd.read(cluster.prefix).get("controller"));
        assertEquals(
                1,
                second.store.commits.stream()
                        .filter(commit -> commit.done() && commit.changes("controller"))
                        .count());
    }

    /** The term is another one, although the node is the same. */
    @Test
    void worksAfterItWasElectedAgain() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        Etcd.expire(cluster.prefix + "nodes/a");
        Waiting.until(
                Cluster.LIMIT,
                () -> Etcd.read(cluster.prefix).containsKey("controller"),
                "elected again");
        unassign("1", Map.of("later", "x"));
        cluster.waitUntilRunning();
        TimeWheelRecord wheel = cluster.wheels().get("1");
        assertEquals(2, wheel.epoch());
        assertEquals("a", wheel.leader());
        // A later version of DelayMesh may have written it.
        assertEquals(Map.of("later", "x"), wheel.unknown());
        assertTrue(node.events.contains("+1@2"));
    }

    /** The epochs in ETCD and in the storage are the same after every takeover. */
    @Test
    void anElectionDoesNotChangeTheEpochs() {
        LeadershipListener storage =
                new LeadershipListener() {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        cluster.storage.takeOver(leadership.twId(), leadership.epoch());
                    }

                    @Override
                    public void onLost(String twId, long epoch) {
                        // The storage does not have to know.
                    }
                };
        Node first = cluster.start("a", storage);
        cluster.waitUntilRunning();
        Node second = cluster.start("b", storage);
        first.module.controller().close();
        Waiting.until(Cluster.LIMIT, second::active, "elected");
        Waiting.sleep(1_000);
        cluster.wheels().values().forEach(wheel -> assertEquals(1, wheel.epoch()));
        assertEquals(4, first.events.size());
        assertEquals(List.of(), second.events);
    }

    @Test
    void closesInTimeWithoutEtcd() {
        Node node = cluster.start("a");
        cluster.waitUntilRunning();
        node.proxy.refuse(true);
        Waiting.until(Cluster.LIMIT, () -> !node.module.membership().connected(), "disconnected");
        long start = System.nanoTime();
        node.close();
        assertTrue(System.nanoTime() - start < 15_000_000_000L);
        assertEquals(8, node.events.size());
    }
}
