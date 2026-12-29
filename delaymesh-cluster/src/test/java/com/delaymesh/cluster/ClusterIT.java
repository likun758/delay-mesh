// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdContainer;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TcpProxy;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.TimeWheelLifecycle;
import java.io.IOException;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongPredicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Several nodes with a real ETCD, where leases expire by themselves. */
@Testcontainers
class ClusterIT {
    @Container private static final EtcdContainer ETCD = new EtcdContainer(EtcdContainer.LATEST);

    private final String cluster = EtcdContainer.newClusterName();
    private final EtcdStore reader = EtcdContainer.open(cluster, ETCD.port());
    private final TestStorage storage = new TestStorage();

    @AfterEach
    void close() {
        reader.close();
    }

    private TestNode node(String id, int port) {
        return new TestNode(
                id,
                EtcdContainer.open(cluster, port),
                EtcdContainer.open(cluster, port),
                storage,
                Clock.systemUTC());
    }

    private boolean isRunning(LongPredicate epoch) {
        ClusterState state = new ClusterState(reader.readAll());
        return state.timeWheels().size() == TestNode.TIME_WHEELS
                && state.timeWheels().values().stream()
                        .map(Versioned::value)
                        .allMatch(timeWheel -> isRunning(state, timeWheel, epoch));
    }

    private static boolean isRunning(
            ClusterState state, TimeWheelRecord timeWheel, LongPredicate epoch) {
        return timeWheel.lifecycle() == TimeWheelLifecycle.ACTIVE
                && timeWheel.status() == TimeWheelStatus.RUNNING
                && state.hasValidLeader(timeWheel)
                && epoch.test(timeWheel.epoch());
    }

    @Test
    void theModuleUsesTheConfiguredEtcd() {
        EtcdConfig etcd = new EtcdConfig(List.of("http://127.0.0.1:" + ETCD.port()), null, null);
        ClusterConfig config = new ClusterConfig(cluster, "a", "a.test", 9_000, 4);
        TestMetrics metrics = new TestMetrics();
        try (ClusterModule module =
                ClusterModule.create(
                        config, etcd, storage.plugin(), List.of(), metrics, Clock.systemUTC())) {
            module.membership().start();
            module.controller().start();
            module.membership().updateStatus(NodeStatus.READY);
            Await.until("running", () -> isRunning(epoch -> epoch == 1));
        }
        assertTrue(metrics.gauges.isEmpty());
        ClusterState left = new ClusterState(reader.readAll());
        assertTrue(left.nodes().isEmpty());
        assertEquals(1, left.ring().value().version());
    }

    @Test
    void rejectsInvalidSettings() {
        EtcdConfig etcd = new EtcdConfig(List.of("http://127.0.0.1:" + ETCD.port()), null, null);
        for (ClusterConfig config :
                List.of(
                        new ClusterConfig(cluster, "a/b", "a.test", 9_000, 4),
                        new ClusterConfig(cluster, "a", " ", 9_000, 4),
                        new ClusterConfig(cluster, "a", "a.test", 0, 4),
                        new ClusterConfig(cluster, "a", "a.test", 65_536, 4),
                        new ClusterConfig(cluster, "a", "a.test", 9_000, 0),
                        new ClusterConfig(cluster, "a", "a.test", 9_000, 65),
                        new ClusterConfig("A cluster", "a", "a.test", 9_000, 4))) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ClusterModule.create(
                                    config,
                                    etcd,
                                    storage.plugin(),
                                    List.of(),
                                    new TestMetrics(),
                                    Clock.systemUTC()),
                    config.toString());
        }
    }

    private long followersOf(String nodeId) {
        return new ClusterState(reader.readAll())
                .timeWheels().values().stream()
                        .filter(known -> nodeId.equals(known.value().follower()))
                        .count();
    }

    /** The Controller, which also leads all time wheels, loses its connection until it expires. */
    @Test
    void anotherNodeTakesOverWhenTheLeaseExpires() throws IOException {
        try (TcpProxy proxy = new TcpProxy(ETCD.port());
                TestNode first = node("a", proxy.port());
                TestNode second = node("b", ETCD.port());
                TestNode third = node("c", ETCD.port())) {
            first.start();
            Await.until("running", () -> isRunning(epoch -> epoch == 1));
            List.of(second, third).forEach(node -> CompletableFuture.runAsync(node::start).join());
            Await.until(
                    "both have Followers", () -> followersOf("b") == 2 && followersOf("c") == 2);
            proxy.setConnected(false);
            Await.until("taken over", () -> isRunning(epoch -> epoch == 2));
            assertTrue(second.active() ^ third.active());
            // It does not know yet that it has lost its time wheels.
            assertEquals(4, first.events.size());
            proxy.setConnected(true);
            Await.until("told", () -> first.events.size() == 8);
            Await.until("not elected any more", () -> !first.active());
            Await.until(
                    "registered again",
                    () -> new ClusterState(reader.readAll()).nodes().size() == 3);
            assertTrue(isRunning(epoch -> epoch == 2));
            assertEquals(2, second.events.size());
            assertEquals(2, third.events.size());
        }
    }

    /** A short interruption changes nothing at all. */
    @Test
    void goesOnAfterAShortInterruption() throws IOException {
        try (TcpProxy proxy = new TcpProxy(ETCD.port());
                TestNode node = node("a", proxy.port())) {
            node.start();
            Await.until("running", () -> isRunning(epoch -> epoch == 1));
            proxy.setConnected(false);
            Await.until("disconnected", () -> !node.module.membership().connected());
            assertTrue(node.module.view().leaderOf("1").isPresent());
            proxy.setConnected(true);
            Await.until("connected", node.module.membership()::connected);
            node.module.membership().updateStatus(NodeStatus.NOT_READY);
            Await.until(
                    "the status is written",
                    () -> {
                        var registration = new ClusterState(reader.readAll()).nodes().get("a");
                        return registration != null
                                && registration.value().status() == NodeStatus.NOT_READY;
                    });
            assertTrue(isRunning(epoch -> epoch == 1));
            assertEquals(4, node.events.size());
            assertFalse(node.module.view().ring().twIds().isEmpty());
        }
    }
}
