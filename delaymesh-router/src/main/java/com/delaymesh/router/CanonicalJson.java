// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.spi.InvalidConfigException;
import java.util.Iterator;
import java.util.TreeSet;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.cfg.JsonNodeFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Writes a {@code sink_config} in a form that depends neither on the order of the fields nor on
 * white space. Fingerprints depend on it, so the result must never change.
 */
final class CanonicalJson {
    private static final JsonMapper JSON =
            JsonMapper.builder(
                            JsonFactory.builder()
                                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    // Numbers keep their digits: 1.50 is neither 1.5 nor a double.
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES)
                    .build();

    private final StringBuilder out = new StringBuilder();

    private CanonicalJson() {}

    /**
     * Returns the canonical form.
     *
     * @throws InvalidConfigException if the text is not a JSON object without duplicate fields
     */
    static String of(String text) throws InvalidConfigException {
        JsonNode json;
        try {
            json = JSON.readTree(text);
        } catch (JacksonException e) {
            // Without the cause, which contains a part of the text.
            throw new InvalidConfigException("sink_config is not valid JSON");
        }
        if (!json.isObject()) {
            throw new InvalidConfigException("sink_config must be a JSON object");
        }
        CanonicalJson canonical = new CanonicalJson();
        canonical.write(json);
        return canonical.out.toString();
    }

    private void write(JsonNode value) {
        switch (value.getNodeType()) {
            case OBJECT -> writeObject(value);
            case ARRAY -> writeArray(value);
            case STRING -> writeString(value.stringValue());
            case NUMBER -> out.append(value.decimalValue());
            case BOOLEAN -> out.append(value.booleanValue());
            case NULL -> out.append("null");
            default -> throw new IllegalStateException("not in JSON: " + value.getNodeType());
        }
    }

    private void writeObject(JsonNode object) {
        out.append('{');
        String separator = "";
        // In the order of String.compareTo.
        for (String name : new TreeSet<>(object.propertyNames())) {
            out.append(separator);
            writeString(name);
            out.append(':');
            write(object.get(name));
            separator = ",";
        }
        out.append('}');
    }

    private void writeArray(JsonNode array) {
        out.append('[');
        Iterator<JsonNode> elements = array.iterator();
        while (elements.hasNext()) {
            write(elements.next());
            if (elements.hasNext()) {
                out.append(',');
            }
        }
        out.append(']');
    }

    private void writeString(String text) {
        out.append('"');
        for (int i = 0; i < text.length(); i++) {
            writeCharacter(text.charAt(i));
        }
        out.append('"');
    }

    private void writeCharacter(char c) {
        switch (c) {
            case '"' -> out.append("\\\"");
            case '\\' -> out.append("\\\\");
            case '\b' -> out.append("\\b");
            case '\f' -> out.append("\\f");
            case '\n' -> out.append("\\n");
            case '\r' -> out.append("\\r");
            case '\t' -> out.append("\\t");
            default -> {
                if (c < ' ') {
                    out.append(String.format("\\u%04X", (int) c));
                } else {
                    out.append(c);
                }
            }
        }
    }
}
