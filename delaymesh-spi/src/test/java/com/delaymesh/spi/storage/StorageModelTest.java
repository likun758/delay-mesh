// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class StorageModelTest {

    private static final MessageRef REF = MessageRef.of("1", 1);

    private static DeliveryOutcome outcome(MessageStatus target, Long next, String errorCode) {
        return new DeliveryOutcome(REF, "a", target, 1, 2, next, errorCode, null);
    }

    @ParameterizedTest
    @CsvSource({"DELIVERED, , ", "PENDING, 5, A", "FAILED, , A"})
    void acceptsConsistentOutcomes(MessageStatus target, Long next, String errorCode) {
        assertEquals(target, outcome(target, next, errorCode).target());
    }

    @ParameterizedTest
    @CsvSource({
        "DELIVERING, , A",
        "CANCELLED, , A",
        "PENDING, , A",
        "PENDING, 5, ",
        "DELIVERED, 5, ",
        "DELIVERED, , A",
        "FAILED, 5, A",
        "FAILED, , ",
    })
    void rejectsContradictoryOutcomes(MessageStatus target, Long next, String errorCode) {
        assertThrows(IllegalArgumentException.class, () -> outcome(target, next, errorCode));
    }

    @Test
    void textsHaveNeitherPayloadNorSinkConfig() {
        byte[] payload = {42};
        CreateCommand command =
                new CreateCommand(REF, "test", "secret", "d", payload, null, 1, 2, null, null);
        assertEquals("CreateCommand[1-1]", command.toString());

        MessageState state =
                new MessageState(
                        REF,
                        MessageStatus.PENDING,
                        "test",
                        "d",
                        null,
                        1,
                        2,
                        2,
                        null,
                        0,
                        null,
                        0,
                        null,
                        null,
                        null,
                        null,
                        null);
        assertEquals(
                "ClaimedMessage[1-1]", new ClaimedMessage(state, "secret", payload).toString());
    }

    @Test
    void clusterMetaCopiesItsList() {
        List<TimeWheelMeta> timeWheels = new ArrayList<>(List.of(new TimeWheelMeta("1", "tw1-0")));
        ClusterMeta meta = new ClusterMeta(timeWheels, 2);
        timeWheels.clear();
        assertEquals(1, meta.timeWheels().size());
    }

    @Test
    void aStaleEpochTellsWhetherTheTimeWheelIsClosed() {
        StaleEpochException stale = new StaleEpochException("1", 2, 3);
        assertFalse(stale.isClosed());
        assertEquals("time wheel 1: epoch 2 < 3", stale.getMessage());
        assertTrue(new StaleEpochException("1", 2, StoragePlugin.CLOSED_EPOCH).isClosed());
    }
}
