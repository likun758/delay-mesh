// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.rpc.proto.CancelReply;
import com.delaymesh.rpc.proto.CancelRequest;
import com.delaymesh.rpc.proto.Cancelled;
import com.delaymesh.rpc.proto.CreateReply;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.Created;
import com.delaymesh.rpc.proto.Rejection;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.google.protobuf.Descriptors.FieldDescriptor;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class ConverterTest {
    private static final MessageRef REF = MessageRef.of("7", 8);

    private static CreateCommand command(byte[] payload, String tag, String hash, String trace) {
        return new CreateCommand(REF, "http", "{}", "d", payload, tag, 1, 2, hash, trace);
    }

    private static void assertUnchanged(CreateCommand sent) {
        CreateCommand found = RequestConverter.toCommand(RequestConverter.toProto(sent));
        assertArrayEquals(sent.payload(), found.payload());
        assertEquals(
                List.of(sent.ref(), sent.sinkType(), sent.sinkConfig(), sent.destination()),
                List.of(found.ref(), found.sinkType(), found.sinkConfig(), found.destination()));
        assertEquals(sent.createdAt(), found.createdAt());
        assertEquals(sent.deliverAt(), found.deliverAt());
        assertEquals(sent.businessTag(), found.businessTag());
        assertEquals(sent.idempotencyHash(), found.idempotencyHash());
        assertEquals(sent.traceParent(), found.traceParent());
    }

    @Test
    void commandsStayUnchanged() {
        byte[] large = new byte[64 * 1024];
        new Random(1).nextBytes(large);
        assertUnchanged(command(large, "tag", "hash", "trace"));
        assertUnchanged(command(new byte[0], null, null, null));
        assertUnchanged(command(new byte[] {0}, "", "", ""));
        assertUnchanged(command(new byte[] {0}, "tag", null, null));
        assertUnchanged(command(new byte[] {0}, null, "hash", null));
        assertUnchanged(command(new byte[] {0}, null, null, "trace"));
        assertEquals(REF, RequestConverter.toRef(RequestConverter.toProto(REF)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "message_id",
                "sink_type",
                "sink_config",
                "destination",
                "created_at",
                "deliver_at"
            })
    void aRequestWithoutARequiredFieldIsInvalid(String field) {
        CreateRequest valid = RequestConverter.toProto(command(new byte[0], null, null, null));
        FieldDescriptor descriptor = CreateRequest.getDescriptor().findFieldByName(field);
        CreateRequest invalid = valid.toBuilder().clearField(descriptor).build();
        assertEquals(
                field + " is missing",
                assertThrows(
                                IllegalArgumentException.class,
                                () -> RequestConverter.toCommand(invalid))
                        .getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "7", "x-1"})
    void aMalformedIdIsInvalid(String id) {
        CancelRequest request = CancelRequest.newBuilder().setMessageId(id).build();
        assertThrows(IllegalArgumentException.class, () -> RequestConverter.toRef(request));
    }

    private static MessageState state(MessageStatus status, Long deliveredAt, String optional) {
        return new MessageState(
                REF,
                status,
                "http",
                "d",
                optional,
                1,
                2,
                3,
                deliveredAt,
                0,
                optional,
                0,
                null,
                null,
                null,
                optional,
                optional);
    }

    @ParameterizedTest
    @EnumSource
    void statesStayUnchanged(MessageStatus status) {
        for (MessageState state :
                List.of(
                        state(status, null, null),
                        state(status, 0L, ""),
                        state(status, 5L, "text"))) {
            CreateResult created = new CreateResult(CreateResult.Type.DUPLICATE, state);
            assertEquals(created, ReplyConverter.toResult(ReplyConverter.toCreateReply(created)));
            CancelResult cancelled = new CancelResult(CancelResult.Type.STATE_CONFLICT, state);
            assertEquals(
                    cancelled, ReplyConverter.toResult(ReplyConverter.toCancelReply(cancelled)));
        }
    }

    @Test
    void whatOnlyTheLeaderUsesIsNotTransferred() {
        MessageState state =
                new MessageState(
                        REF,
                        MessageStatus.DELIVERING,
                        "http",
                        "d",
                        null,
                        1,
                        2,
                        3,
                        null,
                        4,
                        null,
                        5,
                        "attempt",
                        6L,
                        7L,
                        null,
                        null);
        MessageState found = StateConverter.toState(StateConverter.toProto(state));
        assertEquals(4, found.retryCount());
        assertEquals(5, found.attempt());
        assertEquals(null, found.attemptId());
        assertEquals(null, found.attemptEpoch());
        assertEquals(null, found.leaseUntil());
    }

    @ParameterizedTest
    @EnumSource
    void typesOfCreateStayUnchanged(CreateResult.Type type) {
        CreateResult result = new CreateResult(type, null);
        assertEquals(result, ReplyConverter.toResult(ReplyConverter.toCreateReply(result)));
    }

    @ParameterizedTest
    @EnumSource
    void typesOfCancelStayUnchanged(CancelResult.Type type) {
        CancelResult result = new CancelResult(type, null);
        assertEquals(result, ReplyConverter.toResult(ReplyConverter.toCancelReply(result)));
    }

    private static Leadership leadership(TimeWheelLifecycle lifecycle) {
        return new Leadership("7", new NodeEndpoint("node-2", "10.0.0.2", 9090), 12, lifecycle);
    }

    private static void assertRejected(
            LeaderRejectedException sent, LeaderRejectedException found) {
        assertEquals(sent.reason(), found.reason());
        assertEquals(sent.leadership(), found.leadership());
        assertEquals(sent.ring(), found.ring());
        assertEquals(
                sent.reason() == LeaderRejectedException.Reason.STORAGE_TIMEOUT,
                found.maybeExecuted());
    }

    @ParameterizedTest
    @EnumSource
    void rejectionsStayUnchanged(LeaderRejectedException.Reason reason) {
        for (LeaderRejectedException sent :
                List.of(
                        new LeaderRejectedException(reason, null, null),
                        new LeaderRejectedException(
                                reason,
                                leadership(TimeWheelLifecycle.ACTIVE),
                                new HashRing(0, List.of("1", "7"))))) {
            assertRejected(
                    sent,
                    assertThrows(
                            LeaderRejectedException.class,
                            () -> ReplyConverter.toResult(ReplyConverter.toCreateReply(sent))));
            assertRejected(
                    sent,
                    assertThrows(
                            LeaderRejectedException.class,
                            () -> ReplyConverter.toResult(ReplyConverter.toCancelReply(sent))));
        }
    }

    @ParameterizedTest
    @EnumSource
    void lifecyclesStayUnchanged(TimeWheelLifecycle lifecycle) {
        Rejection proto =
                RejectionConverter.toProto(
                        new LeaderRejectedException(
                                LeaderRejectedException.Reason.NOT_LEADER,
                                leadership(lifecycle),
                                null));
        assertEquals(
                Optional.of(leadership(lifecycle)),
                RejectionConverter.toException(proto).leadership());
    }

    private static void assertUnknown(CreateReply reply) {
        assertThrows(IllegalArgumentException.class, () -> ReplyConverter.toResult(reply));
    }

    private static void assertUnknown(CancelReply reply) {
        assertThrows(IllegalArgumentException.class, () -> ReplyConverter.toResult(reply));
    }

    @Test
    void unknownRepliesAreNotAccepted() {
        assertUnknown(CreateReply.getDefaultInstance());
        assertUnknown(CancelReply.getDefaultInstance());
        for (int type : new int[] {0, 99}) {
            assertUnknown(
                    CreateReply.newBuilder()
                            .setCreated(Created.newBuilder().setTypeValue(type))
                            .build());
            assertUnknown(
                    CancelReply.newBuilder()
                            .setCancelled(Cancelled.newBuilder().setTypeValue(type))
                            .build());
            assertUnknown(
                    CreateReply.newBuilder()
                            .setRejection(Rejection.newBuilder().setReasonValue(type))
                            .build());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "message_id",
                "status",
                "sink_type",
                "destination",
                "created_at",
                "deliver_at",
                "next_attempt_at"
            })
    void aStateWithoutARequiredFieldIsNotAccepted(String field) {
        com.delaymesh.rpc.proto.MessageState valid =
                StateConverter.toProto(state(MessageStatus.PENDING, null, null));
        FieldDescriptor descriptor = valid.getDescriptorForType().findFieldByName(field);
        assertThrows(
                IllegalArgumentException.class,
                () -> StateConverter.toState(valid.toBuilder().clearField(descriptor).build()));
    }

    @Test
    void anUnknownStatusIsNotAccepted() {
        com.delaymesh.rpc.proto.MessageState valid =
                StateConverter.toProto(state(MessageStatus.PENDING, null, null));
        assertThrows(
                IllegalArgumentException.class,
                () -> StateConverter.toState(valid.toBuilder().setStatus("PENDING").build()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"tw_id", "node_id", "host", "grpc_port", "epoch", "lifecycle"})
    void aLeaderWithoutARequiredFieldIsNotAccepted(String field) {
        Rejection.Builder rejection =
                RejectionConverter.toProto(
                        new LeaderRejectedException(
                                LeaderRejectedException.Reason.NOT_LEADER,
                                leadership(TimeWheelLifecycle.ACTIVE),
                                null))
                        .toBuilder();
        rejection
                .getLeadershipBuilder()
                .clearField(
                        com.delaymesh.rpc.proto.Leadership.getDescriptor().findFieldByName(field));
        assertThrows(
                IllegalArgumentException.class,
                () -> RejectionConverter.toException(rejection.build()));
    }
}
