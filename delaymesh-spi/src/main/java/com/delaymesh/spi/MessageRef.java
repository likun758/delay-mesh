// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The location of a message. It is derived from the {@code message_id} only, so the two can never
 * disagree.
 *
 * <p>The constructor and the factory methods throw {@link IllegalArgumentException} if the {@code
 * message_id} is malformed or belongs to another time wheel.
 *
 * @param twId the number of the time wheel: decimal, from 1, without leading zeros, at most 9
 *     digits
 * @param messageId {@code <twId>-<snowflake>}, where the snowflake is a positive {@code long}
 */
public record MessageRef(String twId, String messageId) {
    private static final Pattern FORMAT = Pattern.compile("([1-9][0-9]{0,8})-([1-9][0-9]{0,18})");

    public MessageRef {
        Matcher m = FORMAT.matcher(messageId);
        if (!m.matches() || !m.group(1).equals(twId)) {
            throw new IllegalArgumentException("invalid message_id");
        }
        // Throws NumberFormatException, an IllegalArgumentException, if it exceeds a long.
        Long.parseLong(m.group(2));
    }

    /** Returns the reference of the message with this snowflake in the given time wheel. */
    public static MessageRef of(String twId, long snowflake) {
        return new MessageRef(twId, twId + "-" + snowflake);
    }

    /** Reads the time wheel from a {@code message_id}, which may come from an untrusted caller. */
    public static MessageRef parse(String messageId) {
        int i = messageId.indexOf('-');
        return new MessageRef(i < 0 ? "" : messageId.substring(0, i), messageId);
    }
}
