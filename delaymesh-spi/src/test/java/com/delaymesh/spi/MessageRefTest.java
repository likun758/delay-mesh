// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class MessageRefTest {

    @ParameterizedTest
    @CsvSource({
        "1-1, 1",
        "12-7312094817263616, 12",
        "999999999-9223372036854775807, 999999999",
    })
    void parsesValidIds(String messageId, String twId) {
        assertEquals(new MessageRef(twId, messageId), MessageRef.parse(messageId));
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
                "+1-1",
                " 1-1",
                "1-1\n",
                "١-1",
                "1000000000-1",
                "1-9223372036854775808",
                "1-10000000000000000000",
            })
    void rejectsInvalidIds(String messageId) {
        assertThrows(IllegalArgumentException.class, () -> MessageRef.parse(messageId));
    }

    @Test
    void buildsTheIdFromItsParts() {
        assertEquals(MessageRef.parse("12-34"), MessageRef.of("12", 34));
        assertThrows(IllegalArgumentException.class, () -> MessageRef.of("12", 0));
        assertThrows(IllegalArgumentException.class, () -> MessageRef.of("12", -1));
        assertThrows(IllegalArgumentException.class, () -> MessageRef.of("x", 1));
    }

    @Test
    void rejectsAnIdOfAnotherTimeWheel() {
        assertThrows(IllegalArgumentException.class, () -> new MessageRef("1", "2-1"));
    }
}
