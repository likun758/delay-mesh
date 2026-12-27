// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The fields of a JSON object. A field that is null is treated like one that is missing.
 *
 * <p>All methods throw {@link IllegalArgumentException} if the content is not valid. The message
 * names the field, but not its value.
 */
final class JsonFields {
    private final Map<String, Object> values;

    private JsonFields(Map<String, Object> values) {
        this.values = values;
    }

    static JsonFields parse(String json) {
        if (!(Json.read(json) instanceof Map<?, ?> object)) {
            throw new IllegalArgumentException("not a JSON object");
        }
        Map<String, Object> values = new LinkedHashMap<>();
        object.forEach((name, value) -> values.put((String) name, value));
        return new JsonFields(values);
    }

    String optionalString(String name) {
        return values.get(name) == null ? null : string(name);
    }

    String string(String name) {
        if (values.get(name) instanceof String text) {
            return text;
        }
        throw invalid(name, "a string");
    }

    int intNumber(String name) {
        if (values.get(name) instanceof Integer number) {
            return number;
        }
        throw invalid(name, "a 32-bit integer");
    }

    long longNumber(String name) {
        Object value = values.get(name);
        if (value instanceof Integer || value instanceof Long) {
            return ((Number) value).longValue();
        }
        throw invalid(name, "a 64-bit integer");
    }

    <E extends Enum<E>> E optionalConstant(String name, Class<E> type) {
        return values.get(name) == null ? null : constant(name, type);
    }

    <E extends Enum<E>> E constant(String name, Class<E> type) {
        Object value = values.get(name);
        for (E constant : type.getEnumConstants()) {
            if (Json.name(constant).equals(value)) {
                return constant;
            }
        }
        throw invalid(name, "a known " + type.getSimpleName());
    }

    List<String> strings(String name) {
        if (values.get(name) instanceof List<?> list
                && list.stream().allMatch(String.class::isInstance)) {
            return list.stream().map(String.class::cast).toList();
        }
        throw invalid(name, "a list of strings");
    }

    /** Returns all other fields, including those that are null. */
    Map<String, Object> without(Set<String> names) {
        Map<String, Object> others = new LinkedHashMap<>(values);
        others.keySet().removeAll(names);
        return others;
    }

    private static IllegalArgumentException invalid(String name, String expected) {
        return new IllegalArgumentException(name + " is not " + expected);
    }
}
