// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.TargetNotAllowedException;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Also covers {@link AllowedHosts}. */
class TargetPolicyTest {
    private static TargetPolicy policy(String allowed, boolean allowLoopback) {
        return new TargetPolicy(allowed == null ? null : new AllowedHosts(allowed), allowLoopback);
    }

    private static boolean isAllowed(TargetPolicy policy, String host) {
        try {
            policy.check(Host.parse(host));
            return true;
        } catch (TargetNotAllowedException e) {
            return false;
        }
    }

    private static boolean isAllowed(TargetPolicy policy, String host, String... addresses) {
        try {
            policy.check(Host.parse(host), Arrays.stream(addresses).map(Addresses::parse).toList());
            return true;
        } catch (TargetNotAllowedException e) {
            return false;
        }
    }

    @ParameterizedTest
    @CsvSource({
        "example.com, Example.com, true",
        "EXAMPLE.com, example.com, true",
        "example.com, a.example.com, false",
        "*.Example.com, a.example.com, true",
        "*.example.com, a.b.example.com, true",
        "*.example.com, example.com, false",
        "*.example.com, badexample.com, false",
        "' a.com , b.com ', b.com, true",
        "10.0.0.1, 10.0.0.1, true",
        "10.0.0.1, 10.0.0.2, false",
        "10.9.9.9/8, 10.0.0.1, true",
        "10.0.0.0/8, 11.0.0.1, false",
        "10.0.0.0/9, 10.127.0.1, true",
        "10.0.0.0/9, 10.128.0.1, false",
        "0.0.0.0/0, 8.8.8.8, true",
        "0.0.0.0/0, [2001:db8::1], false",
        "::/0, 8.8.8.8, false",
        "::/0, [2001:DB8::1], true",
        "2001:db8::1, [2001:db8:0::1], true",
        "2001:db8::/33, [2001:db8:8000::1], false",
        "10.0.0.0/8, [2002:a00:1::1], true",
        "2002::/16, [2002:a00:1::1], false",
        "example.com, 10.0.0.1, false",
        // Its addresses decide later.
        "10.0.0.0/8, example.com, true"
    })
    void theListDecides(String allowed, String host, boolean expected) {
        assertEquals(expected, isAllowed(policy(allowed, false), host));
    }

    @ParameterizedTest
    @CsvSource({
        "'example.com,10.0.0.0/8', example.com, 8.8.8.8, true",
        "'example.com,10.0.0.0/8', other.com, 10.0.0.1, true",
        "'example.com,10.0.0.0/8', other.com, 8.8.8.8, false",
        "'example.com,10.0.0.0/8', example.com, 169.254.169.254, false",
        "'example.com,127.0.0.0/8', example.com, 127.0.0.1, false"
    })
    void addressesAreComparedUnlessTheNameIsInTheList(
            String allowed, String host, String address, boolean expected) {
        assertEquals(expected, isAllowed(policy(allowed, false), host, address));
    }

    @Test
    void oneWrongAddressIsEnough() {
        assertEquals(false, isAllowed(policy(null, false), "a.com", "8.8.8.8", "169.254.0.1"));
        assertEquals(false, isAllowed(policy("10.0.0.0/8", false), "a.com", "10.0.0.1", "8.8.8.8"));
        assertEquals(true, isAllowed(policy("10.0.0.0/8", false), "a.com", "10.0.0.1", "10.0.0.2"));
    }

    @Test
    void loopbackNeedsItsOwnSetting() {
        assertEquals(false, isAllowed(policy(null, false), "127.0.0.1"));
        assertEquals(false, isAllowed(policy("127.0.0.1,::1", false), "[::1]"));
        assertEquals(true, isAllowed(policy(null, true), "127.0.0.1"));
        assertEquals(true, isAllowed(policy("127.0.0.1,::1", true), "[::1]"));
        assertEquals(false, isAllowed(policy("10.0.0.1", true), "127.0.0.1"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                " ",
                "a.com,,b.com",
                "a.com,",
                "*",
                "*.",
                "*.10.0.0.1",
                "a.*.com",
                "http://a.com",
                "a.com:80",
                "a.com/24",
                "10.0.0/8",
                "10.0.0.0/",
                "10.0.0.0/33",
                "10.0.0.0/-1",
                "10.0.0.0/8/8",
                "::/129",
                "[::1]",
                "127.1"
            })
    void aWrongEntryIsReportedByItsNumber(String entries) {
        IllegalArgumentException e =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> new AllowedHosts("ok.com," + entries));
        assertTrue(e.getMessage().startsWith("entry "), e.getMessage());
    }
}
