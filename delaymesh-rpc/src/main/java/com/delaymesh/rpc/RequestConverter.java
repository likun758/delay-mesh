// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static com.delaymesh.rpc.RequiredFields.required;

import com.delaymesh.rpc.proto.CancelRequest;
import com.delaymesh.rpc.proto.CreateRequest;
import com.delaymesh.rpc.proto.RedeliverRequest;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import com.google.protobuf.ByteString;

/**
 * Converts requests. Converting a received one throws {@link IllegalArgumentException} if it is
 * invalid.
 */
final class RequestConverter {
    private RequestConverter() {}

    static CreateRequest toProto(CreateCommand command) {
        CreateRequest.Builder request =
                CreateRequest.newBuilder()
                        .setMessageId(command.ref().messageId())
                        .setSinkType(command.sinkType())
                        .setSinkConfig(command.sinkConfig())
                        .setDestination(command.destination())
                        .setPayload(ByteString.copyFrom(command.payload()))
                        .setCreatedAt(command.createdAt())
                        .setDeliverAt(command.deliverAt());
        if (command.businessTag() != null) {
            request.setBusinessTag(command.businessTag());
        }
        if (command.idempotencyHash() != null) {
            request.setIdempotencyHash(command.idempotencyHash());
        }
        if (command.traceParent() != null) {
            request.setTraceParent(command.traceParent());
        }
        return request.build();
    }

    static CreateCommand toCommand(CreateRequest request) {
        return new CreateCommand(
                MessageRef.parse(required("message_id", request.getMessageId())),
                required("sink_type", request.getSinkType()),
                required("sink_config", request.getSinkConfig()),
                required("destination", request.getDestination()),
                request.getPayload().toByteArray(),
                request.hasBusinessTag() ? request.getBusinessTag() : null,
                required("created_at", request.getCreatedAt()),
                required("deliver_at", request.getDeliverAt()),
                request.hasIdempotencyHash() ? request.getIdempotencyHash() : null,
                request.hasTraceParent() ? request.getTraceParent() : null);
    }

    static RedeliverRequest toRedeliverRequest(MessageRef ref) {
        return RedeliverRequest.newBuilder().setMessageId(ref.messageId()).build();
    }

    static MessageRef toRef(RedeliverRequest request) {
        return MessageRef.parse(required("message_id", request.getMessageId()));
    }

    static CancelRequest toProto(MessageRef ref) {
        return CancelRequest.newBuilder().setMessageId(ref.messageId()).build();
    }

    static MessageRef toRef(CancelRequest request) {
        return MessageRef.parse(required("message_id", request.getMessageId()));
    }
}
