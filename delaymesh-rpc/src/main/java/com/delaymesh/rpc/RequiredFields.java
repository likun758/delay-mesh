// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.rpc;

/**
 * Checks required fields of received messages. proto3 does not tell a missing value from an empty
 * string or 0, so neither is accepted.
 */
final class RequiredFields {
    private RequiredFields() {}

    static String required(String field, String value) {
        if (value.isEmpty()) {
            throw missing(field);
        }
        return value;
    }

    static long required(String field, long value) {
        if (value == 0) {
            throw missing(field);
        }
        return value;
    }

    static int required(String field, int value) {
        if (value == 0) {
            throw missing(field);
        }
        return value;
    }

    private static IllegalArgumentException missing(String field) {
        return new IllegalArgumentException(field + " is missing");
    }
}
