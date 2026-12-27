// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 2, 3, 4 and 6: the rules that the models enforce themselves. */
class ModelTest {

    private static final MessageRef REF = MessageRef.of("1", 1);
    private static final String SECRET = "secret-value";
    private static final byte[] SECRET_BYTES = SECRET.getBytes(StandardCharsets.UTF_8);

    @Test
    void allowsExactlySixTransitions() {
        Map<MessageStatus, Set<MessageStatus>> allowed =
                Map.of(
                        MessageStatus.PENDING,
                        Set.of(MessageStatus.DELIVERING, MessageStatus.CANCELLED),
                        MessageStatus.DELIVERING,
                        Set.of(
                                MessageStatus.DELIVERED,
                                MessageStatus.PENDING,
                                MessageStatus.FAILED),
                        MessageStatus.FAILED,
                        Set.of(MessageStatus.PENDING),
                        MessageStatus.DELIVERED,
                        Set.of(),
                        MessageStatus.CANCELLED,
                        Set.of());
        for (MessageStatus from : MessageStatus.values()) {
            for (MessageStatus to : MessageStatus.values()) {
                assertEquals(
                        allowed.get(from).contains(to),
                        from.canTransitionTo(to),
                        from + " to " + to);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "PENDING, pending, false",
        "DELIVERING, delivering, false",
        "DELIVERED, delivered, true",
        "FAILED, failed, true",
        "CANCELLED, cancelled, true"
    })
    void statusHasNameAndTerminalFlag(MessageStatus status, String value, boolean terminal) {
        assertEquals(value, status.value());
        assertEquals(terminal, status.isTerminal());
    }

    @ParameterizedTest
    @CsvSource({"1-1, 1", "12-7312094817263616, 12", "999999999-9223372036854775807, 999999999"})
    void parsesValidMessageIds(String messageId, String twId) {
        MessageRef ref = MessageRef.parse(messageId);
        assertEquals(twId, ref.twId());
        assertEquals(messageId, ref.messageId());
        long snowflake = Long.parseLong(messageId.substring(messageId.indexOf('-') + 1));
        assertEquals(ref, MessageRef.of(twId, snowflake));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "-",
                "1",
                "1-",
                "-1",
                "0-1",
                "01-1",
                "1-0",
                "1-01",
                "a-1",
                "1-a",
                "1-1-1",
                "1--1",
                " 1-1",
                "1-1 ",
                "1-1\n",
                "+1-1",
                "1-+1",
                "\u0661-1",
                "1-\u0661",
                "1234567890-1",
                "1-9223372036854775808",
                "1-10000000000000000000"
            })
    void rejectsInvalidMessageIds(String messageId) {
        assertThrows(IllegalArgumentException.class, () -> MessageRef.parse(messageId));
    }

    @Test
    void messageRefRejectsAnotherTimeWheel() {
        assertThrows(IllegalArgumentException.class, () -> new MessageRef("2", "1-1"));
        assertThrows(IllegalArgumentException.class, () -> MessageRef.of("1", 0));
        assertThrows(IllegalArgumentException.class, () -> MessageRef.of("1", -1));
        assertThrows(IllegalArgumentException.class, () -> MessageRef.of("01", 1));
    }

    @Test
    void deliveryResultRequiresAnErrorCodeForFailuresOnly() {
        DeliveryResult success = DeliveryResult.success();
        assertEquals(DeliveryResult.Type.SUCCESS, success.type());
        assertNull(success.errorCode());
        assertEquals(
                new DeliveryResult(DeliveryResult.Type.RETRYABLE_FAILURE, "A", "b"),
                DeliveryResult.retryable("A", "b"));
        assertEquals(
                new DeliveryResult(DeliveryResult.Type.PERMANENT_FAILURE, "A", null),
                DeliveryResult.permanent("A", null));
        assertThrows(
                IllegalArgumentException.class,
                () -> new DeliveryResult(DeliveryResult.Type.SUCCESS, "A", null));
        assertThrows(IllegalArgumentException.class, () -> DeliveryResult.retryable(null, "b"));
        assertThrows(IllegalArgumentException.class, () -> DeliveryResult.permanent(null, "b"));
    }

    @Test
    void deliveryResultTruncatesTheSummary() {
        assertEquals(256, DeliveryResult.MAX_SUMMARY_LENGTH);
        assertEquals(
                "x".repeat(256), DeliveryResult.retryable("A", "x".repeat(256)).errorSummary());
        assertEquals(
                "x".repeat(256), DeliveryResult.retryable("A", "x".repeat(257)).errorSummary());
    }

    @ParameterizedTest
    @EnumSource(MessageStatus.class)
    void deliveryOutcomeOnlyHasTargetsOfADelivery(MessageStatus target) {
        Long next = target == MessageStatus.PENDING ? 5L : null;
        String error = target == MessageStatus.DELIVERED ? null : "A";
        if (MessageStatus.DELIVERING.canTransitionTo(target)) {
            assertEquals(target, outcome(target, next, error).target());
        } else {
            assertThrows(IllegalArgumentException.class, () -> outcome(target, next, error));
        }
    }

    @Test
    void deliveryOutcomeRejectsContradictions() {
        assertAll(
                () -> rejects(MessageStatus.PENDING, null, "A"),
                () -> rejects(MessageStatus.PENDING, 5L, null),
                () -> rejects(MessageStatus.DELIVERED, 5L, null),
                () -> rejects(MessageStatus.DELIVERED, null, "A"),
                () -> rejects(MessageStatus.FAILED, 5L, "A"),
                () -> rejects(MessageStatus.FAILED, null, null));
    }

    private static void rejects(MessageStatus target, Long next, String error) {
        assertThrows(IllegalArgumentException.class, () -> outcome(target, next, error));
    }

    private static DeliveryOutcome outcome(MessageStatus target, Long next, String error) {
        return new DeliveryOutcome(REF, "a", target, 1, 2, next, error, null);
    }

    @Test
    void listsAreCopied() {
        List<String> ids = new ArrayList<>(List.of("1"));
        HashRing ring = new HashRing(1, ids);
        List<TimeWheelMeta> wheels = new ArrayList<>(List.of(new TimeWheelMeta("1", "tw1-0")));
        ClusterMeta meta = new ClusterMeta(wheels, 2);
        ids.clear();
        wheels.clear();
        assertEquals(List.of("1"), ring.twIds());
        assertEquals(List.of(new TimeWheelMeta("1", "tw1-0")), meta.timeWheels());
        assertThrows(UnsupportedOperationException.class, () -> ring.twIds().clear());
        assertThrows(UnsupportedOperationException.class, () -> meta.timeWheels().clear());
    }

    @Test
    void exceptionsCarryTheirReason() {
        assertEquals((1L << 53) - 1, StoragePlugin.CLOSED_EPOCH);
        assertFalse(new StaleEpochException("1", 1, 2).isClosed());
        assertTrue(new StaleEpochException("1", 1, StoragePlugin.CLOSED_EPOCH).isClosed());
        DelayMeshException e = new DelayMeshException(ErrorCode.INVALID_ARGUMENT, "text");
        assertEquals(ErrorCode.INVALID_ARGUMENT, e.code());
        assertEquals("text", e.getMessage());
    }

    @Test
    void textsDoNotContainSecrets() {
        MessageState state =
                new MessageState(
                        REF,
                        MessageStatus.DELIVERING,
                        "test",
                        "d",
                        null,
                        1,
                        2,
                        2,
                        null,
                        0,
                        null,
                        1,
                        "a",
                        1L,
                        3L,
                        null,
                        null);
        List<Object> models =
                List.of(
                        new CreateCommand(
                                REF, "test", SECRET, "d", SECRET_BYTES, null, 1, 2, null, null),
                        new ClaimedMessage(state, SECRET, SECRET_BYTES),
                        new DeliveryRequest(REF.messageId(), 1, 2, SECRET_BYTES, null),
                        new SubmitRequest(
                                null, 5L, "test", SECRET, SECRET_BYTES, null, null, null));
        for (Object model : models) {
            String text = model.toString();
            assertTrue(text.startsWith(model.getClass().getSimpleName()), text);
            for (String forbidden :
                    List.of(
                            SECRET,
                            Arrays.toString(SECRET_BYTES),
                            "payload",
                            "sinkConfig",
                            "[B@")) {
                assertFalse(text.contains(forbidden), () -> text + " contains " + forbidden);
            }
        }
    }
}
