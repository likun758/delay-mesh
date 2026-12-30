// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.internalgrpc;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.rpc.LeaderCallException;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.proto.CancelReply;
import com.delaymesh.rpc.proto.CancelRequest;
import com.delaymesh.rpc.proto.Cancelled;
import com.delaymesh.rpc.proto.CreateReply;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.Created;
import com.delaymesh.rpc.proto.HashRing;
import com.delaymesh.rpc.proto.LeaderServiceGrpc;
import com.delaymesh.rpc.proto.Leadership;
import com.delaymesh.rpc.proto.MessageState;
import com.delaymesh.rpc.proto.Rejection;
import com.delaymesh.spi.MessageRef;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Check 2: replies that this version does not understand, for example those of a newer one. */
class UnknownRepliesTest {
    private static volatile CreateReply createReply;
    private static volatile CancelReply cancelReply;
    private static volatile Status status = Status.UNKNOWN;
    private static Server server;
    private static LeaderClients clients;
    private static LeaderOperations remote;

    private static final class OtherLeader extends LeaderServiceGrpc.LeaderServiceImplBase {
        @Override
        public void create(CreateRequest request, StreamObserver<CreateReply> observer) {
            if (createReply == null) {
                // A status alone does not show whether the operation was executed.
                observer.onError(status.asRuntimeException());
                return;
            }
            observer.onNext(createReply);
            observer.onCompleted();
        }

        @Override
        public void cancel(CancelRequest request, StreamObserver<CancelReply> observer) {
            observer.onNext(cancelReply);
            observer.onCompleted();
        }
    }

    @BeforeAll
    static void start() throws IOException {
        server = ServerBuilder.forPort(Ports.free()).addService(new OtherLeader()).build().start();
        clients = LeaderClients.create();
        remote = clients.forNode(new NodeEndpoint("node-1", "127.0.0.1", server.getPort()));
    }

    @AfterAll
    static void stop() {
        server.shutdownNow();
        clients.close();
    }

    @ParameterizedTest
    @EnumSource(mode = EnumSource.Mode.EXCLUDE, names = "OK")
    void aStatusWithoutTheMarkMayHaveBeenExecuted(Status.Code code) {
        createReply = null;
        status = Status.fromCode(code);
        assertTrue(
                assertThrows(LeaderCallException.class, () -> remote.create(Leader.command(1)))
                        .maybeExecuted());
    }

    @TestFactory
    Stream<DynamicTest> unknownRepliesToCreateMayHaveBeenExecuted() {
        MessageState state =
                MessageState.newBuilder()
                        .setMessageId("7-1")
                        .setStatus("pending")
                        .setSinkType("http")
                        .setDestination("d")
                        .setCreatedAt(1)
                        .setDeliverAt(2)
                        .setNextAttemptAt(2)
                        .build();
        Leadership leadership =
                Leadership.newBuilder()
                        .setTwId("7")
                        .setNodeId("node-2")
                        .setHost("h")
                        .setGrpcPort(1)
                        .setEpoch(1)
                        .setLifecycle("unheard-of")
                        .build();
        Rejection rejection = Rejection.newBuilder().setReason(Rejection.Reason.NOT_LEADER).build();
        Map<String, CreateReply> replies = new LinkedHashMap<>();
        replies.put("nothing", CreateReply.getDefaultInstance());
        replies.put("no type", created(Created.getDefaultInstance()));
        replies.put("a new type", created(Created.newBuilder().setTypeValue(99).build()));
        replies.put("a new status", duplicate(state.toBuilder().setStatus("paused").build()));
        replies.put("no status", duplicate(state.toBuilder().clearStatus().build()));
        replies.put("no message_id", duplicate(state.toBuilder().clearMessageId().build()));
        replies.put("no reason", rejected(Rejection.getDefaultInstance()));
        replies.put("a new reason", rejected(Rejection.newBuilder().setReasonValue(99).build()));
        replies.put(
                "a new lifecycle",
                rejected(rejection.toBuilder().setLeadership(leadership).build()));
        replies.put(
                "an incomplete Leader",
                rejected(
                        rejection.toBuilder()
                                .setLeadership(
                                        leadership.toBuilder().setLifecycle("active").clearHost())
                                .setRing(HashRing.newBuilder().setVersion(1))
                                .build()));
        return replies.entrySet().stream()
                .map(e ->
                        DynamicTest.dynamicTest(
                                e.getKey(),
                                () -> {
                                    createReply = e.getValue();
                                    LeaderCallException failure =
                                            assertThrows(
                                                    LeaderCallException.class,
                                                    () -> remote.create(Leader.command(1)));
                                    assertTrue(failure.maybeExecuted());
                                }));
    }

    @TestFactory
    Stream<DynamicTest> unknownRepliesToCancelMayHaveBeenExecuted() {
        Map<String, CancelReply> replies = new LinkedHashMap<>();
        replies.put("nothing", CancelReply.getDefaultInstance());
        replies.put(
                "a new type",
                CancelReply.newBuilder()
                        .setCancelled(Cancelled.newBuilder().setTypeValue(99))
                        .build());
        replies.put(
                "a new reason",
                CancelReply.newBuilder()
                        .setRejection(Rejection.newBuilder().setReasonValue(99))
                        .build());
        return replies.entrySet().stream()
                .map(e ->
                        DynamicTest.dynamicTest(
                                e.getKey(),
                                () -> {
                                    cancelReply = e.getValue();
                                    LeaderCallException failure =
                                            assertThrows(
                                                    LeaderCallException.class,
                                                    () -> remote.cancel(MessageRef.of("7", 1)));
                                    assertTrue(failure.maybeExecuted());
                                }));
    }

    private static CreateReply created(Created created) {
        return CreateReply.newBuilder().setCreated(created).build();
    }

    private static CreateReply duplicate(MessageState state) {
        return created(
                Created.newBuilder().setType(Created.Type.DUPLICATE).setState(state).build());
    }

    private static CreateReply rejected(Rejection rejection) {
        return CreateReply.newBuilder().setRejection(rejection).build();
    }
}
