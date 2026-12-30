// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class HostTest {
    @ParameterizedTest
    @CsvSource({
        "Example.COM, example.com",
        "localhost, localhost",
        "my_service-1, my_service-1",
        "xn--bcher-kva.example, xn--bcher-kva.example",
        "1.example, 1.example",
        "10.0.0.1.example, 10.0.0.1.example",
        "0x.example, 0x.example",
        "example.x0, example.x0"
    })
    void readsNames(String text, String name) {
        assertEquals(new Host(name, null), Host.parse(text));
    }

    @ParameterizedTest
    @CsvSource({"10.0.0.1, 10.0.0.1", "[2001:DB8::1], 2001:db8::1"})
    void readsAddresses(String text, String name) {
        assertEquals(new Host(name, Addresses.parse(name)), Host.parse(text));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                ".",
                "a..b",
                ".a",
                "example.com.",
                "127.0.0.1.",
                "2130706433",
                "127.1",
                "0177.0.0.1",
                "0x7f.0.0.1",
                "0x7f000001",
                "example.1",
                "example.0Xff",
                "256.1.1.1",
                "a b",
                "a%2eb",
                "a\\b",
                "a@b",
                "a:1",
                "::1",
                "[10.0.0.1]",
                "[example.com]",
                "[::1",
                "[]",
                "b\u00fccher.example",
                // Lowercase letters of these would be ASCII.
                "\u212aernel.org",
                "\uff11.example"
            })
    void readsNothingElse(String text) {
        assertNull(Host.parse(text));
    }

    @Test
    void namesHaveALimitedLength() {
        String label = "a".repeat(63);
        assertNull(Host.parse(label + "a"));
        String longest = String.join(".", label, label, label, "a".repeat(61));
        assertEquals(longest, Host.parse(longest).name());
        assertNull(Host.parse(longest + "a"));
    }
}
