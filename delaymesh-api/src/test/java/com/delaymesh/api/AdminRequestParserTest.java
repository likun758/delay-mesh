// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AdminRequestParserTest {
    private static String idsUpTo(int count) {
        return IntStream.rangeClosed(1, count)
                .mapToObj(sequence -> "\"1-" + sequence + "\"")
                .collect(Collectors.joining(",", "{\"message_ids\":[", "]}"));
    }

    private static void assertInvalid(Function<String, ?> parser, String text) {
        DelayMeshException e =
                assertThrows(DelayMeshException.class, () -> parser.apply(text), text);
        assertEquals(ErrorCode.INVALID_ARGUMENT, e.code());
        assertFalse(e.getMessage().contains("secret"), e.getMessage());
    }

    @Test
    void keepsTheOrderOfTheMessages() {
        assertEquals(
                List.of("2-1", "not an ID", "1-1"),
                AdminRequestParser.parseRedelivery(
                                "{\"message_ids\":[\"2-1\",\"not an ID\",\"1-1\"]}")
                        .getMessageIds());
        assertEquals(100, AdminRequestParser.parseRedelivery(idsUpTo(100)).getMessageIds().size());
        assertInvalid(AdminRequestParser::parseRedelivery, idsUpTo(101));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "{",
                "[]",
                "null",
                "{}",
                "{\"message_ids\":null}",
                "{\"message_ids\":\"1-1\"}",
                "{\"message_ids\":[]}",
                "{\"message_ids\":[1]}",
                "{\"message_ids\":[null]}",
                "{\"message_ids\":[\"1-1\",\"1-1\"]}",
                "{\"message_ids\":[\"1-1\"],\"message_ids\":[\"1-2\"]}",
                "{\"message_ids\":[\"1-1\"],\"secret\":1}",
                "{\"message_ids\":[\"1-1\"]} secret"
            })
    void rejectsInvalidRedeliveries(String text) {
        assertInvalid(AdminRequestParser::parseRedelivery, text);
    }

    @Test
    void readsTheNumberOfNodes() {
        assertEquals(1, AdminRequestParser.parseShrinking("{\"node_count\":1}").getNodeCount());
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "1.0", "1.5", "\"1\"", "null", "true", "2147483648"})
    void rejectsInvalidNumbersOfNodes(String count) {
        assertInvalid(AdminRequestParser::parseShrinking, "{\"node_count\":" + count + "}");
    }
}
