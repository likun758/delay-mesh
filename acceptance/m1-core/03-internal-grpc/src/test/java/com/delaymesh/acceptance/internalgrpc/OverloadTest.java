// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.LeaderCallException;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.RpcServer;
import com.delaymesh.spi.storage.CreateResult;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Check 2: the server executes 2,000 requests at the same time, and rejects further ones. */
@Isolated("all requests must arrive before the deadline of the first one")
class OverloadTest {
    private static final int MAX_CONCURRENT = 2_000;

    private final Leader leader = new Leader();

    @Test
    void tooManyRequestsAreRejectedBeforeTheyAreExecuted() throws Exception {
        try (RpcServer server = RpcServer.create(Ports.free(), leader);
                LeaderClients clients = LeaderClients.create()) {
            server.start();
            LeaderOperations remote =
                    clients.forNode(new NodeEndpoint("node-1", "127.0.0.1", server.port()));
            for (int i = 1; i <= 200; i++) {
                remote.create(Leader.command(i));
            }
            // A slow machine may need several attempts.
            boolean filled = false;
            for (int attempt = 0; attempt < 5 && !filled; attempt++) {
                filled = fill(remote);
            }
            assertTrue(filled, "never " + MAX_CONCURRENT + " requests at the same time");
            // The rejected request has not used up a place, nor have the finished ones.
            leader.create = command -> new CreateResult(CreateResult.Type.CREATED, null);
            remote.create(Leader.command(1));
        }
    }

    /** Returns false if the requests did not arrive in time. */
    private boolean fill(LeaderOperations remote) throws InterruptedException, IOException {
        CountDownLatch end = new CountDownLatch(1);
        leader.create =
                command -> {
                    OutcomeTest.await(end);
                    return new CreateResult(CreateResult.Type.CREATED, null);
                };
        int before = leader.executed.get();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<CreateResult>> calls = new ArrayList<>();
            for (int i = 0; i < MAX_CONCURRENT; i++) {
                long snowflake = i + 1;
                calls.add(executor.submit(() -> remote.create(Leader.command(snowflake))));
            }
            long limit = System.nanoTime() + 1_500_000_000;
            while (leader.executed.get() - before < MAX_CONCURRENT && System.nanoTime() < limit) {
                Leader.sleep(10);
            }
            boolean filled = leader.executed.get() - before == MAX_CONCURRENT;
            if (filled) {
                LeaderCallException rejected =
                        assertThrows(
                                LeaderCallException.class, () -> remote.create(Leader.command(1)));
                assertFalse(rejected.maybeExecuted());
                assertEquals(MAX_CONCURRENT, leader.executed.get() - before);
            }
            end.countDown();
            for (Future<CreateResult> call : calls) {
                try {
                    call.get();
                } catch (ExecutionException e) {
                    assertTrue(e.getCause() instanceof LeaderCallException, e::toString);
                    filled = false;
                }
            }
            return filled;
        }
    }
}
