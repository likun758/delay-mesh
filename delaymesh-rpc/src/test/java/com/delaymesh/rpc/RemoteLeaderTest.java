// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * gRPC does not end a call that is cancelled between its start and its request. In a separate
 * thread, because an interrupt would not end a test that waits forever.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class RemoteLeaderTest {
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch cancelled = new CountDownLatch(1);
    private final RequestGate calls = new RequestGate(1);
    private final RemoteLeader leader =
            new RemoteLeader(
                    new NodeEndpoint("node-1", "localhost", 1), new SilentChannel(), calls);

    @Test
    void aCallThatNeverEndsIsGivenUp() throws InterruptedException {
        LeaderCallException e = giveUp();
        assertInstanceOf(TimeoutException.class, e.getCause());
        assertTrue(e.maybeExecuted(), "it could still be sent");
        assertEquals(0, cancelled.getCount());
        calls.close();
        assertTrue(calls.awaitEmpty(0), "closing would wait for it");
    }

    @Test
    void anInterruptDoesNotRemoveTheLimit() {
        Thread.currentThread().interrupt();
        LeaderCallException e = giveUp();
        assertTrue(Thread.interrupted(), "the interrupt is lost");
        assertTrue(e.maybeExecuted());
        assertEquals(0, cancelled.getCount());
    }

    private LeaderCallException giveUp() {
        long start = System.nanoTime();
        LeaderCallException e =
                assertThrows(LeaderCallException.class, () -> leader.create(TestLeader.command(1)));
        long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        // After the deadline, so that gRPC can report whether the call was sent.
        assertTrue(millis >= 3_500, () -> "after " + millis + " ms");
        assertEquals(0, started.getCount());
        return e;
    }

    private final class SilentChannel extends ManagedChannel {
        @Override
        public <Q, P> ClientCall<Q, P> newCall(MethodDescriptor<Q, P> method, CallOptions options) {
            return new ClientCall<>() {
                @Override
                public void start(Listener<P> listener, Metadata headers) {
                    started.countDown();
                }

                @Override
                public void request(int count) {}

                @Override
                public void cancel(String message, Throwable cause) {
                    cancelled.countDown();
                }

                @Override
                public void halfClose() {}

                @Override
                public void sendMessage(Q message) {}
            };
        }

        @Override
        public String authority() {
            return "node-1";
        }

        @Override
        public ManagedChannel shutdown() {
            return this;
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public ManagedChannel shutdownNow() {
            return this;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return false;
        }
    }
}
