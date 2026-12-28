// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.spi.InvalidConfigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CanonicalJsonTest {
    private static void assertCanonical(String expected, String json) throws Exception {
        assertEquals(expected, CanonicalJson.of(json));
    }

    @Test
    void sortsFieldsButNotArrays() throws Exception {
        assertCanonical(
                "{\"B\":[2,1,{\"x\":null,\"y\":true}],\"a\":{}}",
                " { \"a\" : { }, \"B\" : [ 2, 1, { \"y\": true, \"x\": null } ] } ");
        // U+1F600 begins with a smaller UTF-16 unit than U+FF5E, although its code point is larger.
        assertCanonical("{\"\uD83D\uDE00\":1,\"\uFF5E\":2}", "{\"\uFF5E\":2,\"\uD83D\uDE00\":1}");
    }

    @Test
    void escapesOnlyWhatIsNecessary() throws Exception {
        assertCanonical(
                "{\"a\":\"\\\"\\\\/\\b\\f\\n\\r\\t\\u001F\u007F\u00e9\"}",
                "{\"a\":\"\\\"\\\\\\/\\b\\f\\n\\r\\t\\u001f\\u007f\\u00e9\"}");
    }

    @Test
    void keepsTheDigitsOfNumbers() throws Exception {
        assertCanonical(
                "{\"a\":[1.50,1E+2,0,12345678901234567890,0.1234567890123456789,-3,1E-7]}",
                "{\"a\":[1.50,1e2,0,12345678901234567890,0.1234567890123456789,-3,0.0000001]}");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "[]",
                "null",
                "\"s3cret\"",
                "{\"s3cret\":1,\"s3cret\":2}",
                "{\"a\":{\"s3cret\":1,\"s3cret\":2}}",
                "{} {}",
                "{\"a\":s3cret}",
                "{\"a\":1e99999999999}"
            })
    void rejectsEverythingElseWithoutShowingIt(String json) {
        InvalidConfigException e =
                assertThrows(InvalidConfigException.class, () -> CanonicalJson.of(json));
        assertFalse(e.getMessage().contains("s3cret"));
        assertEquals(null, e.getCause());
    }
}
