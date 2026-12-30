// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.spi.storage.CreateResult;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** When connections are reused, replaced and given up. */
class ConnectionIT {
    private final TestLeader leader = new TestLeader();
    private RpcServer server;
    private TcpProxy proxy;
    private LeaderClients clients;

    @BeforeEach
    void start() throws IOException {
        server = RpcServer.create(Ports.free(), leader);
        server.start();
        proxy = new TcpProxy(server.port());
        clients = LeaderClients.create();
    }

    @AfterEach
    void stop() throws IOException {
        clients.close();
        server.close();
        proxy.close();
    }

    private static NodeEndpoint node(int port) {
        return new NodeEndpoint("node-1", "127.0.0.1", port);
    }

    @Test
    void aNodeHasOneConnection() {
        for (int i = 1; i <= 20; i++) {
            clients.forNode(node(proxy.port())).create(TestLeader.command(i));
        }
        assertEquals(1, proxy.accepted());
    }

    @Test
    void aNewAddressReplacesTheOldOneWithoutBreakingItsCalls() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch end = new CountDownLatch(1);
        leader.behavior =
                result -> {
                    started.countDown();
                    OutcomeIT.await(end);
                    return result;
                };
        TestLeader current = new TestLeader();
        try (RpcServer second = RpcServer.create(Ports.free(), current)) {
            second.start();
            LeaderOperations old = clients.forNode(node(proxy.port()));
            CompletableFuture<CreateResult> running =
                    CompletableFuture.supplyAsync(() -> old.create(TestLeader.command(1)));
            started.await();

            clients.forNode(node(second.port())).create(TestLeader.command(2));
            assertEquals(1, current.executed());
            assertEquals(1, proxy.open());
            assertFalse(
                    assertThrows(LeaderCallException.class, () -> old.create(TestLeader.command(3)))
                            .maybeExecuted());

            end.countDown();
            assertEquals(TestLeader.CREATED, running.get(3, TimeUnit.SECONDS));
            proxy.awaitClosed(Duration.ofSeconds(5));
            assertEquals(1, leader.executed());
        }
    }

    /** With the default backoff, these attempts would take about 25 seconds. */
    @Test
    void aFailedConnectionIsAttemptedAgainEverySecond() throws InterruptedException {
        proxy.refuse = true;
        LeaderOperations remote = clients.forNode(node(proxy.port()));
        assertThrows(LeaderCallException.class, () -> remote.create(TestLeader.command(1)));
        proxy.awaitAccepted(7, Duration.ofSeconds(10));
        proxy.refuse = false;
        // The next attempt succeeds, and so does a call that comes after it.
        long end = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        while (leader.executed() == 0) {
            try {
                remote.create(TestLeader.command(2));
            } catch (LeaderCallException e) {
                assertFalse(System.nanoTime() > end, "not connected within 3 seconds");
            }
        }
    }

    @Test
    void aConnectionWithoutAnswersIsClosed() throws InterruptedException {
        LeaderOperations remote = clients.forNode(node(proxy.port()));
        remote.create(TestLeader.command(1));
        proxy.dropRequests = true;
        proxy.dropResponses = true;
        proxy.awaitClosed(Duration.ofSeconds(20));
        proxy.dropRequests = false;
        proxy.dropResponses = false;
        remote.create(TestLeader.command(2));
        assertEquals(2, proxy.accepted());
    }

    @Test
    void anInvalidHostIsReportedAndKeepsTheFormerConnection() {
        LeaderOperations former = clients.forNode(node(proxy.port()));
        former.create(TestLeader.command(1));
        for (String host : List.of("node_1", "")) {
            NodeEndpoint invalid = new NodeEndpoint("node-1", host, 9090);
            assertFalse(
                    assertThrows(LeaderCallException.class, () -> clients.forNode(invalid))
                            .maybeExecuted());
        }
        assertSame(former, clients.forNode(node(proxy.port())));
        former.create(TestLeader.command(2));
        assertEquals(1, proxy.accepted());
    }

    /** The tests of this module run one after the other, so that no other one sees the proxy. */
    @Test
    void theProxySettingsOfTheJvmAreNotUsed() {
        ProxySelector before = ProxySelector.getDefault();
        ProxySelector.setDefault(
                ProxySelector.of(new InetSocketAddress("127.0.0.1", proxy.port())));
        try {
            clients.forNode(node(server.port())).create(TestLeader.command(1));
        } finally {
            ProxySelector.setDefault(before);
        }
        assertEquals(0, proxy.accepted());
        assertEquals(1, leader.executed());
    }
}
