// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

import static com.delaymesh.rpc.RequiredFields.required;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageState;
import java.util.Arrays;

/** Converts the state of a message, without the fields that only the Leader uses. */
final class StateConverter {
    private StateConverter() {}

    static com.delaymesh.rpc.proto.MessageState toProto(MessageState state) {
        com.delaymesh.rpc.proto.MessageState.Builder proto =
                com.delaymesh.rpc.proto.MessageState.newBuilder()
                        .setMessageId(state.ref().messageId())
                        .setStatus(state.status().value())
                        .setSinkType(state.sinkType())
                        .setDestination(state.destination())
                        .setCreatedAt(state.createdAt())
                        .setDeliverAt(state.deliverAt())
                        .setNextAttemptAt(state.nextAttemptAt())
                        .setRetryCount(state.retryCount())
                        .setAttempt(state.attempt());
        if (state.businessTag() != null) {
            proto.setBusinessTag(state.businessTag());
        }
        if (state.deliveredAt() != null) {
            proto.setDeliveredAt(state.deliveredAt());
        }
        if (state.lastError() != null) {
            proto.setLastError(state.lastError());
        }
        if (state.idempotencyHash() != null) {
            proto.setIdempotencyHash(state.idempotencyHash());
        }
        if (state.traceParent() != null) {
            proto.setTraceParent(state.traceParent());
        }
        return proto.build();
    }

    static MessageState toState(com.delaymesh.rpc.proto.MessageState proto) {
        return new MessageState(
                MessageRef.parse(required("message_id", proto.getMessageId())),
                toStatus(required("status", proto.getStatus())),
                required("sink_type", proto.getSinkType()),
                required("destination", proto.getDestination()),
                proto.hasBusinessTag() ? proto.getBusinessTag() : null,
                required("created_at", proto.getCreatedAt()),
                required("deliver_at", proto.getDeliverAt()),
                required("next_attempt_at", proto.getNextAttemptAt()),
                proto.hasDeliveredAt() ? proto.getDeliveredAt() : null,
                proto.getRetryCount(),
                proto.hasLastError() ? proto.getLastError() : null,
                proto.getAttempt(),
                null,
                null,
                null,
                proto.hasIdempotencyHash() ? proto.getIdempotencyHash() : null,
                proto.hasTraceParent() ? proto.getTraceParent() : null);
    }

    private static MessageStatus toStatus(String value) {
        return Arrays.stream(MessageStatus.values())
                .filter(status -> status.value().equals(value))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("unknown status"));
    }
}
