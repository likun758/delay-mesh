// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.api.generated.model.Message;
import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.api.generated.model.SubmitMessageResponse;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.MessageState;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.http.ResponseEntity;

class MessagesControllerTest implements MessageService {
    private final MessagesController controller = new MessagesController(this);
    private boolean created;
    private MessageState found;
    private CancelResult cancelled;

    @Override
    public SubmitResult submit(SubmitRequest request) {
        return new SubmitResult(created, "1-42", MessageStatus.CANCELLED, 5);
    }

    @Override
    public Optional<MessageState> find(String messageId) {
        return Optional.ofNullable(found);
    }

    @Override
    public CancelResult cancel(String messageId) {
        return cancelled;
    }

    private static MessageState state(MessageStatus status) {
        return new MessageState(
                MessageRef.of("1", 42),
                status,
                "test",
                "internal",
                null,
                1,
                2,
                3,
                null,
                4,
                "TIMEOUT: too slow",
                5,
                null,
                null,
                null,
                null,
                null);
    }

    private ResponseEntity<SubmitMessageResponse> submit() {
        SubmitMessageRequest body =
                new SubmitMessageBody().sinkType("test").sinkConfig("{}").delaySeconds(1L);
        return controller.submitMessage(body, null, null);
    }

    private void assertCancelFails(ErrorCode code, String message) {
        DelayMeshException e =
                assertThrows(
                        DelayMeshException.class, () -> controller.cancelMessage("1-42", null));
        assertEquals(code, e.code());
        assertTrue(e.getMessage().contains(message), e.getMessage());
    }

    @Test
    void tellsNewMessagesFromRepeatedRequests() {
        ResponseEntity<SubmitMessageResponse> repeated = submit();
        assertEquals(200, repeated.getStatusCode().value());
        assertEquals("cancelled", repeated.getBody().getStatus().getValue());
        created = true;
        ResponseEntity<SubmitMessageResponse> first = submit();
        assertEquals(201, first.getStatusCode().value());
        assertEquals("/api/v1/messages/1-42", first.getHeaders().getLocation().toString());
    }

    @ParameterizedTest
    @EnumSource
    void returnsTheState(MessageStatus status) {
        found = state(status);
        Message message = controller.getMessage("1-42", null).getBody();
        assertEquals("1-42", message.getMessageId());
        assertEquals(status.value(), message.getStatus().getValue());
        assertEquals(1, message.getCreatedAt());
        assertEquals(2, message.getDeliverAt());
        assertEquals(3, message.getNextAttemptAt());
        assertEquals(4, message.getRetryCount());
        assertEquals("TIMEOUT: too slow", message.getLastError());
        assertNull(message.getDeliveredAt());
    }

    @Test
    void reportsMessagesThatDoNotExist() {
        assertEquals(
                ErrorCode.MESSAGE_NOT_FOUND,
                assertThrows(DelayMeshException.class, () -> controller.getMessage("1-42", null))
                        .code());
        cancelled = new CancelResult(CancelResult.Type.NOT_FOUND, null);
        assertCancelFails(ErrorCode.MESSAGE_NOT_FOUND, "");
    }

    @Test
    void cancels() {
        cancelled = new CancelResult(CancelResult.Type.CANCELLED, state(MessageStatus.CANCELLED));
        assertEquals(
                "cancelled",
                controller.cancelMessage("1-42", null).getBody().getStatus().getValue());
        cancelled =
                new CancelResult(CancelResult.Type.STATE_CONFLICT, state(MessageStatus.DELIVERED));
        assertCancelFails(ErrorCode.MESSAGE_STATE_CONFLICT, "delivered");
    }
}
