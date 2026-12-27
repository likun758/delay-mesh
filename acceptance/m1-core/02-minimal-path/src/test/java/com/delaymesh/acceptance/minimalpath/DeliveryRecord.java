// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Reads one line of the delivery records: a flat JSON object. Anything else is an error. */
final class DeliveryRecord {
    private static final String STRING =
            "\"(?:[^\"\\\\\\x00-\\x1f]++|\\\\[\"\\\\/bfnrt]|\\\\u[0-9a-fA-F]{4})*+\"";
    private static final Pattern FIELD =
            Pattern.compile(
                    "\\s*(" + STRING + ")\\s*:\\s*(" + STRING + "|0|-?[1-9][0-9]*|null)\\s*(,|$)");
    private static final Pattern ESCAPE = Pattern.compile("\\\\(?:u(....)|(.))");

    private DeliveryRecord() {}

    /** Returns the fields. A value is a string, a number or null. */
    static Map<String, Object> parse(String line) {
        if (!line.startsWith("{") || !line.endsWith("}")) {
            throw new IllegalArgumentException("not an object: " + line);
        }
        String fields = line.substring(1, line.length() - 1);
        Map<String, Object> values = new LinkedHashMap<>();
        Matcher field = FIELD.matcher(fields);
        int position = 0;
        String separator = ",";
        while (separator.equals(",")) {
            if (!field.find(position) || field.start() != position) {
                throw new IllegalArgumentException("invalid at " + position + ": " + line);
            }
            String name = unquote(field.group(1));
            if (values.containsKey(name)) {
                throw new IllegalArgumentException(name + " appears twice: " + line);
            }
            values.put(name, value(field.group(2)));
            position = field.end();
            separator = field.group(3);
        }
        return values;
    }

    private static Object value(String text) {
        if (text.equals("null")) {
            return null;
        }
        return text.startsWith("\"") ? unquote(text) : new BigInteger(text).longValueExact();
    }

    private static String unquote(String text) {
        return ESCAPE.matcher(text.substring(1, text.length() - 1))
                .replaceAll(m ->
                        Matcher.quoteReplacement(
                                m.group(1) != null
                                        ? String.valueOf((char) Integer.parseInt(m.group(1), 16))
                                        : unescape(m.group(2))));
    }

    private static String unescape(String character) {
        return switch (character) {
            case "b" -> "\b";
            case "f" -> "\f";
            case "n" -> "\n";
            case "r" -> "\r";
            case "t" -> "\t";
            default -> character;
        };
    }
}
