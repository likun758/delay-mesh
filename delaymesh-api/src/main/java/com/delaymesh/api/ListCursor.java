// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.MessageQueries.Position;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Where a list continues, in the form in which callers get it. It gives no permission, so it is not
 * signed.
 *
 * @param from the first {@code deliver_at} of the list, which may have been a default
 * @param to the last {@code deliver_at} of the list
 * @param position the last message that was examined
 * @param filter identifies the other parameters of the list
 */
record ListCursor(long from, long to, Position position, String filter) {
    private static final int VERSION = 1;
    private static final JsonMapper JSON =
            JsonMapper.builder()
                    .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
                    .build();

    /** The names are short, because the cursor is a part of the URL. */
    private record Content(int v, long from, long to, long at, String id, String filter) {
        ListCursor toCursor() {
            return new ListCursor(
                    from, to, new Position(at, MessageRef.parse(id).messageId()), filter);
        }
    }

    /** Returns text that is different for different filters, but does not contain them. */
    static String filterOf(String status, String sinkType, String businessTag) {
        // JSON tells null from an empty text, and where each value ends.
        byte[] values =
                JSON.createArrayNode()
                        .add(status)
                        .add(sinkType)
                        .add(businessTag)
                        .toString()
                        .getBytes(StandardCharsets.UTF_8);
        try {
            return encode(MessageDigest.getInstance("SHA-256").digest(values));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // Every JDK has it.
        }
    }

    private static String encode(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    String encode() {
        Content content =
                new Content(VERSION, from, to, position.deliverAt(), position.messageId(), filter);
        return encode(JSON.writeValueAsBytes(content));
    }

    /**
     * Reads what {@link #encode} has written, and nothing else.
     *
     * @throws DelayMeshException with the code {@code INVALID_CURSOR}
     */
    static ListCursor decode(String text) {
        ListCursor cursor;
        try {
            Content content = JSON.readValue(Base64.getUrlDecoder().decode(text), Content.class);
            if (content == null) { // The text is the JSON value null.
                throw invalid();
            }
            cursor = content.toCursor();
        } catch (JacksonException | IllegalArgumentException e) {
            throw invalid();
        }
        // Also rejects another version, and everything that was changed or added.
        if (!cursor.encode().equals(text)) {
            throw invalid();
        }
        return cursor;
    }

    static DelayMeshException invalid() {
        return new DelayMeshException(
                ErrorCode.INVALID_CURSOR,
                "the cursor is not valid, or does not belong to these parameters");
    }
}
