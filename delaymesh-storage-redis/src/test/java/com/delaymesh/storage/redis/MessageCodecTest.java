// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StorageTimeoutException;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MessageCodecTest {
    private static final MessageRef REF = MessageRef.of("1", 2);
    private static final CreateCommand COMMAND =
            new CreateCommand(
                    REF,
                    "http",
                    "{\"a\":\"ü\"}",
                    "d",
                    new byte[] {0, -1, 2},
                    null,
                    10,
                    20,
                    null,
                    null);

    @Test
    void aNewStateHasNoFieldsWithoutAValue() {
        Map<String, String> fields = MessageCodec.newState(COMMAND);
        assertFalse(fields.containsKey("business_tag"));
        assertFalse(fields.containsKey("idempotency_hash"));
        assertEquals(
                new MessageState(
                        REF,
                        MessageStatus.PENDING,
                        "http",
                        "d",
                        null,
                        10,
                        20,
                        20,
                        null,
                        0,
                        null,
                        0,
                        null,
                        null,
                        null,
                        null,
                        null),
                MessageCodec.state(REF, fields));
    }

    @Test
    void restoresTheContent() {
        MessageState state = MessageCodec.state(REF, MessageCodec.newState(COMMAND));
        ClaimedMessage claimed = MessageCodec.claimed(state, MessageCodec.content(COMMAND));
        assertEquals("{\"a\":\"ü\"}", claimed.sinkConfig());
        assertArrayEquals(new byte[] {0, -1, 2}, claimed.payload());
    }

    @Test
    void damagedContentIsNotShown() {
        MessageState state = MessageCodec.state(REF, MessageCodec.newState(COMMAND));
        StorageTimeoutException e =
                assertThrows(
                        StorageTimeoutException.class,
                        () -> MessageCodec.claimed(state, "{secret"));
        assertFalse(e.getMessage().contains("secret"));
        assertNull(e.getCause());
    }

    @Test
    void describesDeliveries() {
        DeliveryOutcome success = outcome(MessageStatus.DELIVERED, null, null, null);
        assertEquals(
                "{\"started_at\":1,\"finished_at\":2,\"result\":\"success\"}",
                MessageCodec.attempt(success));
        assertNull(MessageCodec.lastError(success));

        DeliveryOutcome retry = outcome(MessageStatus.PENDING, 3L, "HTTP_503", "busy");
        assertEquals(
                "{\"started_at\":1,\"finished_at\":2,\"result\":\"retry\","
                        + "\"error_code\":\"HTTP_503\",\"error_summary\":\"busy\"}",
                MessageCodec.attempt(retry));
        assertEquals("HTTP_503: busy", MessageCodec.lastError(retry));

        DeliveryOutcome failure = outcome(MessageStatus.FAILED, null, "HTTP_400", null);
        assertEquals("HTTP_400", MessageCodec.lastError(failure));
        assertEquals(
                "{\"finished_at\":5,\"result\":\"interrupted\"}",
                MessageCodec.interruptedAttempt(5));
    }

    private static DeliveryOutcome outcome(
            MessageStatus target, Long next, String code, String summary) {
        return new DeliveryOutcome(REF, "a", target, 1, 2, next, code, summary);
    }

    @Test
    void readsDeliveries() {
        assertEquals(
                new AttemptRecord(21, 1L, 2, "retry", "HTTP_503", "busy"),
                MessageCodec.attemptRecord(
                        "{\"attempt\":21,\"started_at\":1,\"finished_at\":2,\"result\":\"retry\","
                                + "\"error_code\":\"HTTP_503\",\"error_summary\":\"busy\"}"));
        assertEquals(
                new AttemptRecord(1, null, 2, "interrupted", null, null),
                MessageCodec.attemptRecord(
                        "{\"attempt\":1,\"finished_at\":2,\"result\":\"interrupted\"}"));
    }
}
