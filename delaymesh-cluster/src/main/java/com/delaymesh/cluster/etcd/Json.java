// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.Locale;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** The JSON format of the values in ETCD. */
final class Json {
    private static final JsonMapper MAPPER =
            JsonMapper.builder()
                    // Unknown numbers have to be written back without a change.
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .build();

    private Json() {}

    /** Writes a map, a string or a number. */
    static String write(Object value) {
        return MAPPER.writeValueAsString(value);
    }

    /**
     * Returns the value as a map, a list, a string, a number, a boolean or null.
     *
     * @throws IllegalArgumentException if it is not JSON
     */
    static Object read(String json) {
        try {
            return MAPPER.readValue(json, Object.class);
        } catch (JacksonException e) {
            // Without the cause, whose message contains a part of the content.
            throw new IllegalArgumentException("not valid JSON");
        }
    }

    /** Returns how a constant is written. */
    static String name(Enum<?> constant) {
        return constant.name().toLowerCase(Locale.ROOT);
    }
}
