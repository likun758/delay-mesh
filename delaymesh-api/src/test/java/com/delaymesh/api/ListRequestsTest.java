// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageQueries.Position;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;

class ListRequestsTest {
    private static final long DAY = 86_400_000;
    private static final long NOW = 100 * DAY;
    private static final Position POSITION = new Position(NOW, "1-42");

    private static MessageQuery request(Long from, Long to, int limit, String cursor, long now) {
        return ListRequests.from(from, to, null, null, null, limit, cursor, now);
    }

    private static String cursorAfter(MessageQuery query) {
        return ListRequests.nextCursor(query, new MessagePage(List.of(), POSITION));
    }

    private static void assertInvalid(Long from, Long to, int limit) {
        assertEquals(
                ErrorCode.INVALID_ARGUMENT,
                assertThrows(DelayMeshException.class, () -> request(from, to, limit, null, NOW))
                        .code());
    }

    private static void assertInvalidCursor(
            Long from, Long to, MessageStatus status, String type, String tag, String cursor) {
        assertEquals(
                ErrorCode.INVALID_CURSOR,
                assertThrows(
                                DelayMeshException.class,
                                () ->
                                        ListRequests.from(
                                                from, to, status, type, tag, 20, cursor, NOW))
                        .code());
    }

    @Test
    void coversOneDayInEachDirectionByDefault() {
        MessageQuery query = request(null, null, 20, null, NOW);
        assertEquals(NOW - DAY, query.from());
        assertEquals(NOW + DAY, query.to());
        assertNull(query.before());
        assertEquals(5_000, query.maxScanned());
    }

    @Test
    void checksTheRangeAndTheLimit() {
        assertEquals(7 * DAY, request(0L, 7 * DAY, 1, null, NOW).to());
        assertInvalid(0L, 7 * DAY + 1, 20);
        assertInvalid(2L, 2L, 20);
        assertInvalid(-1L, 1L, 20);
        assertInvalid(Long.MIN_VALUE, Long.MAX_VALUE, 20);
        assertInvalid(0L, 1L, 0);
        assertInvalid(0L, 1L, 101);
    }

    @Test
    void aCursorKeepsTheRangeOfTheFirstPage() {
        String cursor = cursorAfter(request(null, null, 20, null, NOW));
        MessageQuery next = request(null, null, 50, cursor, NOW + 1_000);
        assertEquals(NOW - DAY, next.from());
        assertEquals(NOW + DAY, next.to());
        assertEquals(POSITION, next.before());
        assertEquals(50, next.limit());
        assertEquals(next, request(NOW - DAY, NOW + DAY, 50, cursor, NOW + 1_000));
        assertInvalidCursor(NOW - DAY + 1, null, null, null, null, cursor);
        assertInvalidCursor(null, NOW, null, null, null, cursor);
    }

    @Test
    void aCursorBelongsToItsFilters() {
        MessageQuery query =
                ListRequests.from(null, null, MessageStatus.FAILED, "http", "a", 20, null, NOW);
        String cursor = cursorAfter(query);
        assertEquals(
                POSITION,
                ListRequests.from(null, null, MessageStatus.FAILED, "http", "a", 20, cursor, NOW)
                        .before());
        assertInvalidCursor(null, null, null, "http", "a", cursor);
        assertInvalidCursor(null, null, MessageStatus.FAILED, "kafka", "a", cursor);
        assertInvalidCursor(null, null, MessageStatus.FAILED, "http", null, cursor);
        assertInvalidCursor(null, null, MessageStatus.FAILED, "a", "http", cursor);
    }

    @Test
    void rejectsEveryOtherCursor() {
        String cursor = cursorAfter(request(null, null, 20, null, NOW));
        assertFalse(cursor.contains("="));
        String json = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
        for (String changed :
                List.of(
                        "",
                        "{}",
                        "null",
                        json + " ",
                        json.replace("\"v\":1", "\"v\":2"),
                        json.replace("1-42", "nothing"),
                        json.replace("\"1-42\"", "null"))) {
            assertInvalidCursor(null, null, null, null, null, encode(changed));
        }
        for (String text : List.of("x", "*", cursor + "=", cursor.substring(1))) {
            assertInvalidCursor(null, null, null, null, null, text);
        }
    }

    @Test
    void rejectsAPositionOutsideOfTheRange() {
        String filter = ListCursor.filterOf(null, null, null);
        for (long time : List.of(Long.MIN_VALUE, 9L, 20L, Long.MAX_VALUE)) {
            Position position = new Position(time, "1-42");
            String cursor = new ListCursor(10, 20, position, filter).encode();
            assertInvalidCursor(null, null, null, null, null, cursor);
        }
        for (long time : List.of(10L, 19L)) {
            Position position = new Position(time, "1-42");
            String cursor = new ListCursor(10, 20, position, filter).encode();
            assertEquals(position, request(null, null, 20, cursor, NOW).before());
        }
    }

    private static String encode(String json) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(json.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void theLastPageHasNoCursor() {
        assertNull(
                ListRequests.nextCursor(
                        request(null, null, 20, null, NOW), new MessagePage(List.of(), null)));
    }
}
