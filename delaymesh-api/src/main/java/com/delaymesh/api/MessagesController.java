// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.MessagesApi;
import com.delaymesh.api.generated.model.Message;
import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.api.generated.model.SubmitMessageResponse;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.SubmitResult;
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
                                result.messageId(),
                                MessageResponses.statusOf(result.status()),
                                result.deliverAt()));
    }

    @Override
    public ResponseEntity<Message> getMessage(String messageId, String requestId) {
        return messages.find(messageId)
                .map(state -> ResponseEntity.ok(MessageResponses.toMessage(state)))
                .orElseThrow(MessageResponses::notFound);
    }

    @Override
    public ResponseEntity<Message> cancelMessage(String messageId, String requestId) {
        return ResponseEntity.ok(MessageResponses.toMessage(messages.cancel(messageId)));
    }
}
