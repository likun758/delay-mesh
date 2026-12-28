// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.MessagesApi;
import com.delaymesh.api.generated.model.Message;
import com.delaymesh.api.generated.model.MessageStatus;
import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.api.generated.model.SubmitMessageResponse;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.MessageState;
import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;

/** The business API. The request ID is handled by {@link RequestIdFilter}. */
@RestController
final class MessagesController implements MessagesApi {
    private final MessageService messages;

    MessagesController(MessageService messages) {
        this.messages = messages;
    }

    @Override
    public ResponseEntity<SubmitMessageResponse> submitMessage(
            SubmitMessageRequest request, String idempotencyKey, String requestId) {
        SubmitResult result = messages.submit(SubmitRequests.from(request, idempotencyKey));
        return ResponseEntity.status(result.created() ? HttpStatus.CREATED : HttpStatus.OK)
                .location(URI.create(PATH_SUBMIT_MESSAGE + "/" + result.messageId()))
                .body(
                        new SubmitMessageResponse(
                                result.messageId(), statusOf(result.status()), result.deliverAt()));
    }

    @Override
    public ResponseEntity<Message> getMessage(String messageId, String requestId) {
        return messages.find(messageId)
                .map(state -> ResponseEntity.ok(toMessage(state)))
                .orElseThrow(MessagesController::notFound);
    }

    @Override
    public ResponseEntity<Message> cancelMessage(String messageId, String requestId) {
        CancelResult result = messages.cancel(messageId);
        return switch (result.type()) {
            case CANCELLED -> ResponseEntity.ok(toMessage(result.state()));
            case STATE_CONFLICT ->
                    throw new DelayMeshException(
                            ErrorCode.MESSAGE_STATE_CONFLICT,
                            "the message cannot be cancelled, its status is "
                                    + result.state().status().value());
            case NOT_FOUND -> throw notFound();
        };
    }

    private static DelayMeshException notFound() {
        return new DelayMeshException(
                ErrorCode.MESSAGE_NOT_FOUND, "the message does not exist or has expired");
    }

    private static MessageStatus statusOf(com.delaymesh.spi.MessageStatus status) {
        return MessageStatus.fromValue(status.value());
    }

    private static Message toMessage(MessageState state) {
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
}
