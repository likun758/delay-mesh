// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.rpc.proto.CancelReply;
import com.delaymesh.rpc.proto.CancelRequest;
import com.delaymesh.rpc.proto.CreateReply;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.RedeliverReply;
import com.delaymesh.rpc.proto.RedeliverRequest;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

class LeaderServiceTest {
    private static final CreateRequest REQUEST = RequestConverter.toProto(TestLeader.command(1));

    private final TestLeader leader = new TestLeader();
    private final RequestGate gate = new RequestGate(1);
    private final LeaderService service = new LeaderService(leader, new RequestHandler(gate));

    private static final class Recorder<T> implements StreamObserver<T> {
        private T reply;
        private Throwable error;
        private boolean completed;

        @Override
        public void onNext(T value) {
            reply = value;
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
            completed = true;
        }
    }

    private Recorder<CreateReply> create(CreateRequest request) {
        Recorder<CreateReply> recorder = new Recorder<>();
        service.create(request, recorder);
        return recorder;
    }

    @Test
    void rejectsRequestsAboveTheLimitWithoutExecutingThem() {
        leader.behavior =
                result -> {
                    // The only place is taken by this operation.
                    leader.behavior = same -> same;
                    assertTrue(NotExecuted.isMarked(create(REQUEST).error));
                    return result;
                };
        assertTrue(create(REQUEST).completed);
        assertEquals(1, leader.executed());
        assertTrue(create(REQUEST).completed, "the place is free again");
    }

    @Test
    void rejectsRequestsWhileStopping() throws InterruptedException {
        gate.close();
        assertTrue(NotExecuted.isMarked(create(REQUEST).error));
        assertEquals(0, leader.executed());
        assertTrue(gate.awaitEmpty(0));
    }

    @Test
    void rejectsInvalidRequests() {
        assertTrue(NotExecuted.isMarked(create(CreateRequest.getDefaultInstance()).error));
        Recorder<CancelReply> cancelled = new Recorder<>();
        service.cancel(CancelRequest.getDefaultInstance(), cancelled);
        assertTrue(NotExecuted.isMarked(cancelled.error));
        Recorder<RedeliverReply> redelivered = new Recorder<>();
        service.redeliver(RedeliverRequest.getDefaultInstance(), redelivered);
        assertTrue(NotExecuted.isMarked(redelivered.error));
        assertEquals(0, leader.executed());
    }

    @Test
    void aFailedOperationIsNotMarkedAndFreesItsPlace() {
        leader.behavior =
                result -> {
                    throw new AssertionError("bug");
                };
        Recorder<CreateReply> failed = create(REQUEST);
        assertFalse(NotExecuted.isMarked(failed.error));
        assertNull(failed.reply);
        leader.behavior = result -> null;
        assertFalse(NotExecuted.isMarked(create(REQUEST).error));
        leader.behavior = result -> result;
        assertTrue(create(REQUEST).completed);
    }
}
