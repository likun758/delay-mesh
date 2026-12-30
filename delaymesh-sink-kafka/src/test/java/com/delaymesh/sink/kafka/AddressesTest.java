// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class AddressesTest {
    @ParameterizedTest
    @ValueSource(
            strings = {
                "169.254.0.0",
                "169.254.169.254",
                "169.254.255.255",
                "0.0.0.0",
                "224.0.0.1",
                "239.255.255.255",
                "fe80::1",
                "febf::1",
                "fd00:ec2::254",
                "::",
                "ff02::1",
                "::ffff:169.254.169.254",
                "::a9fe:a9fe",
                "64:ff9b::a9fe:a9fe",
                "64:ff9b::0.0.0.0",
                "2002:a9fe:a9fe::1",
                "2002:e000:1::1",
                "64:ff9b:1::1",
                "64:ff9b:1:ffff:ffff:ffff:808:808"
            })
    void someAreNeverAllowed(String address) {
        assertTrue(Addresses.isNeverAllowed(Addresses.parse(address)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "169.253.255.255",
                "169.255.0.0",
                "223.255.255.255",
                "127.0.0.1",
                "10.0.0.1",
                "::1",
                "fec0::1",
                "fd00:ec2::253",
                "64:ff9b::8.8.8.8",
                "64:ff9b:2::1",
                "2002:808:808::1",
                "2001:db8::a9fe:a9fe"
            })
    void othersMayBeAllowed(String address) {
        assertFalse(Addresses.isNeverAllowed(Addresses.parse(address)));
    }

    @ParameterizedTest
    @CsvSource({
        "127.0.0.1, true",
        "127.255.0.1, true",
        "::1, true",
        "::ffff:127.0.0.1, true",
        "::127.0.0.1, true",
        "64:ff9b::127.0.0.1, true",
        "2002:7f00:1::, true",
        "128.0.0.1, false",
        "::2, false",
        "2001:db8::7f00:1, false"
    })
    void findsLoopbackAddresses(String address, boolean expected) {
        assertEquals(expected, Addresses.isLoopback(Addresses.parse(address)));
    }

    @ParameterizedTest
    @CsvSource({
        "10.0.0.1, 10.0.0.1",
        "::ffff:10.0.0.1, 10.0.0.1",
        "::10.0.0.1, 10.0.0.1",
        "64:ff9b::10.0.0.1, 10.0.0.1",
        "2002:a00:1:2:3:4:5:6, 10.0.0.1",
        "::1, ::1",
        "2001:db8::1, 2001:db8::1"
    })
    void takesTheIpv4AddressOut(String address, String expected) {
        assertEquals(Addresses.parse(expected), Addresses.withoutIpv6(Addresses.parse(address)));
    }

    /** Java itself turns such an address into IPv4, unless it is created in this way. */
    @Test
    void recognizesAMappedAddressThatIsStillIpv6() throws UnknownHostException {
        byte[] bytes = new byte[16];
        bytes[10] = (byte) 0xff;
        bytes[11] = (byte) 0xff;
        bytes[12] = (byte) 169;
        bytes[13] = (byte) 254;
        InetAddress address = Inet6Address.getByAddress(null, bytes, -1);
        assertEquals(16, address.getAddress().length);
        assertTrue(Addresses.isNeverAllowed(address));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "1.2.3",
                "1.2.3.4.5",
                "1.2.3.256",
                "01.2.3.4",
                "1.2.3.4.",
                "0x1.2.3.4",
                "2130706433",
                "localhost",
                "[::1]",
                ":",
                ":::",
                "1::2::3",
                "::1%lo0",
                "::1.2.3",
                "12345::"
            })
    void readsNothingElse(String text) {
        assertNull(Addresses.parse(text));
    }
}
