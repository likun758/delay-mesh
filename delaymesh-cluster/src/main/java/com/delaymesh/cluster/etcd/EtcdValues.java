// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

/** The values in ETCD that are not records, but a JSON string or a JSON integer. */
public final class EtcdValues {
    private EtcdValues() {}

    /** Returns the JSON of a string. */
    public static String ofString(String value) {
        return Json.write(value);
    }

    /** Returns the JSON of an integer. */
    public static String ofLong(long value) {
        return Json.write(value);
    }

    /**
     * @throws IllegalArgumentException if it is not a JSON string. The message does not contain it
     */
    public static String parseString(String json) {
        if (Json.read(json) instanceof String value) {
            return value;
        }
        throw new IllegalArgumentException("not a JSON string");
    }

    /**
     * @throws IllegalArgumentException if it is not a JSON integer with up to 64 bits. The message
     *     does not contain it
     */
    public static long parseLong(String json) {
        Object value = Json.read(json);
        if (value instanceof Integer || value instanceof Long) {
            return ((Number) value).longValue();
        }
        throw new IllegalArgumentException("not a 64-bit JSON integer");
    }
}
