// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.Message;
import com.delaymesh.api.generated.model.MessageStatus;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.MessageState;

/** Converts messages for both APIs, which show the same of them. */
final class MessageResponses {
    private MessageResponses() {}

    static Message toMessage(MessageState state) {
        return new Message(
                state.ref().messageId(),
                statusOf(state.status()),
                state.sinkType(),
                state.businessTag(),
                state.createdAt(),
                state.deliverAt(),
                state.nextAttemptAt(),
                state.deliveredAt(),
                state.retryCount(),
                state.lastError());
    }

    static MessageStatus statusOf(com.delaymesh.spi.MessageStatus status) {
        return MessageStatus.fromValue(status.value());
    }

    /**
     * Returns the cancelled message.
     *
     * @throws DelayMeshException if it was not cancelled
     */
    static Message toMessage(CancelResult result) {
        return switch (result.type()) {
            case CANCELLED -> toMessage(result.state());
            case STATE_CONFLICT ->
                    throw new DelayMeshException(
                            ErrorCode.MESSAGE_STATE_CONFLICT,
                            "the message cannot be cancelled, its status is "
                                    + result.state().status().value());
            case NOT_FOUND -> throw notFound();
        };
    }

    static DelayMeshException notFound() {
        return new DelayMeshException(
                ErrorCode.MESSAGE_NOT_FOUND, "the message does not exist or has expired");
    }
}
