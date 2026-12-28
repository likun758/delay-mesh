// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.common.LocalNode;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MembershipTest {
    private final TestCluster cluster = new TestCluster();

    @AfterEach
    void close() {
        cluster.close();
    }

    private NodeRecord registration(String id) {
        Versioned<NodeRecord> node = cluster.state().nodes().get(id);
        return node == null ? null : node.value();
    }

    private void awaitStatus(String id, NodeStatus status) {
        Await.until(
                id + " is " + status,
                () -> registration(id) != null && registration(id).status() == status);
    }

    private static CompletableFuture<Void> startInBackground(TestNode node) {
        return CompletableFuture.runAsync(node.module.membership()::start);
    }

    @Test
    void registersTheNode() {
        TestNode node = cluster.node("a");
        node.module.membership().start();
        LocalNode local = node.local();
        assertTrue(local.instanceId().matches("[0-9a-f]{16}"));
        assertEquals("a.test", local.endpoint().host());
        assertEquals(
                new NodeRecord(
                        local.instanceId(),
                        "a.test",
                        9_000,
                        cluster.clock.millis(),
                        NodeStatus.STARTING),
                registration("a"));
        assertEquals("a", cluster.state().worker(local.workerId()).value());
        assertTrue(node.module.membership().connected());
        assertThrows(IllegalStateException.class, node.module.membership()::start);

        node.close();
        assertNull(registration("a"));
        assertNull(cluster.state().worker(local.workerId()));
        node.close();
    }

    @Test
    void writesTheLatestStatusWhenEtcdIsAvailableAgain() {
        TestNode node = cluster.node("a");
        node.module.membership().start();
        AtomicBoolean failed = new AtomicBoolean();
        node.store.before = HookedStore.failOnce("nodes/", failed);
        node.module.membership().updateStatus(NodeStatus.READY);
        awaitStatus("a", NodeStatus.READY);
        assertTrue(failed.get());

        cluster.setConnected(node, false);
        node.module.membership().updateStatus(NodeStatus.DRAINING);
        node.module.membership().updateStatus(NodeStatus.NOT_READY);
        assertEquals(NodeStatus.READY, registration("a").status());
        cluster.setConnected(node, true);
        awaitStatus("a", NodeStatus.NOT_READY);
    }

    /** The first write was successful, but the node does not know it. */
    @Test
    void recognizesItsOwnRegistration() {
        TestNode node = cluster.node("a");
        AtomicBoolean failed = new AtomicBoolean();
        node.store.after = HookedStore.failOnce("nodes/", failed);
        node.module.membership().start();
        assertTrue(failed.get());
        assertEquals(node.local().instanceId(), registration("a").instanceId());
        assertEquals("a", cluster.state().worker(node.local().workerId()).value());
    }

    @Test
    void waitsUntilTheNameIsFree() throws Exception {
        TestNode first = cluster.start("a");
        cluster.awaitRunning();
        TestNode second = cluster.node("a");
        CompletableFuture<Void> start = startInBackground(second);
        Await.until("the second node waits", second.module.membership()::connected);
        assertFalse(start.isDone());
        first.close();
        start.get(10, TimeUnit.SECONDS);
        assertEquals(second.local().instanceId(), registration("a").instanceId());
    }

    @Test
    void failsWhenTheNameStaysInUse() {
        TestNode first = cluster.start("a");
        TestNode second = cluster.node("a");
        CompletableFuture<Void> start = startInBackground(second);
        // The clock moves faster than the node looks at it, once per second.
        Await.until(
                "the start fails",
                () -> {
                    cluster.clock.advance(Duration.ofMillis(100));
                    return start.isDone();
                });
        ExecutionException e = assertThrows(ExecutionException.class, start::get);
        assertInstanceOf(IllegalStateException.class, e.getCause());
        assertEquals(first.local().instanceId(), registration("a").instanceId());
        assertTrue(second.module.view().localNode().isEmpty());
        assertThrows(IllegalStateException.class, second.module.controller()::start);
    }

    @Test
    void closingEndsAStartWithoutEtcd() {
        TestNode node = cluster.node("a");
        cluster.setConnected(node, false);
        CompletableFuture<Void> start = startInBackground(node);
        node.close();
        ExecutionException e =
                assertThrows(ExecutionException.class, () -> start.get(10, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, e.getCause());
    }

    @Test
    void keepsEverythingWhenOnlyTheLeaseExpires() {
        TestNode node = cluster.start("a");
        cluster.awaitRunning();
        LocalNode before = node.local();
        long registered = cluster.state().nodes().get("a").createRevision();
        List<String> events = List.copyOf(node.events);
        cluster.etcd.expire(EtcdKeys.node("a"));
        Await.until(
                "registered again",
                () ->
                        registration("a") != null
                                && cluster.state().nodes().get("a").createRevision() > registered);
        Await.until("elected again", () -> node.metrics.elections.get() == 2 && node.active());
        assertEquals(before, node.local());
        assertEquals(NodeStatus.READY, registration("a").status());
        cluster.awaitEpochs(1);
        assertEquals(events, node.events);
    }

    @Test
    void takesAnotherWorkerIdWhenItsOwnIsUsed() {
        TestNode node = cluster.node("a");
        node.module.membership().start();
        int worker = node.local().workerId();
        cluster.setConnected(node, false);
        cluster.etcd.expire(EtcdKeys.node("a"));
        cluster.etcd.put(EtcdKeys.worker(worker), "\"z\"");
        cluster.setConnected(node, true);
        awaitStatus("a", NodeStatus.STARTING);
        Await.until("another worker ID", () -> node.local().workerId() != worker);
        assertNotEquals(worker, node.local().workerId());
        assertEquals("z", cluster.state().worker(worker).value());
        assertEquals("a", cluster.state().worker(node.local().workerId()).value());
    }

    @Test
    void waitsForAFreeWorkerId() throws Exception {
        for (int id = 0; id <= EtcdKeys.MAX_WORKER_ID; id++) {
            cluster.etcd.put(EtcdKeys.worker(id), "\"z\"");
        }
        TestNode node = cluster.node("a");
        CompletableFuture<Void> start = startInBackground(node);
        Await.until("the node waits", node.module.membership()::connected);
        assertFalse(start.isDone());
        cluster.etcd.delete(EtcdKeys.worker(17));
        start.get(10, TimeUnit.SECONDS);
        assertEquals(17, node.local().workerId());
    }

    /** Another process has the name now. The time wheels go on until they get another Leader. */
    @Test
    void waitsWithoutALimitAfterItHasLostItsName() {
        TestNode node = cluster.start("a");
        cluster.awaitRunning();
        List<String> events = List.copyOf(node.events);
        cluster.setConnected(node, false);
        cluster.etcd.expire(EtcdKeys.node("a"));
        cluster.etcd.put(
                EtcdKeys.node("a"),
                new NodeRecord("other", "host", 1, 0, NodeStatus.STARTING).toJson());
        cluster.setConnected(node, true);
        Await.until("connected", node.module.membership()::connected);
        cluster.clock.advance(Duration.ofMinutes(5));
        node.module.membership().updateStatus(NodeStatus.NOT_READY);
        cluster.clock.advance(Duration.ofMinutes(5));
        node.module.membership().updateStatus(NodeStatus.READY);
        cluster.etcd.delete(EtcdKeys.node("a"));
        Await.until(
                "registered again",
                () ->
                        registration("a") != null
                                && registration("a")
                                        .instanceId()
                                        .equals(node.local().instanceId()));
        cluster.awaitEpochs(1);
        assertEquals(events, node.events);
    }
}
