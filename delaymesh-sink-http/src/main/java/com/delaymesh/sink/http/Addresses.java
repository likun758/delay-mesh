// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Tells which IP addresses must not be used, see section 4.2 of the spec. The Kafka sink has the
 * same class, because the sinks share no module: change both.
 */
final class Addresses {
    private static final String BYTE = "(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])";
    private static final Pattern IPV4 =
            Pattern.compile(BYTE + "\\." + BYTE + "\\." + BYTE + "\\." + BYTE);
    private static final Pattern IPV6 = Pattern.compile("(?=.*:)[0-9A-Fa-f:.]{2,45}");

    private static final byte[] EC2_METADATA =
            prefix(0xfd, 0, 0x0e, 0xc2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0x54);

    /** Translated to IPv4 by a gateway. The first one is public, the second one is for own use. */
    private static final byte[] NAT64 = prefix(0, 0x64, 0xff, 0x9b, 0, 0, 0, 0, 0, 0, 0, 0);

    private static final byte[] LOCAL_NAT64 = prefix(0, 0x64, 0xff, 0x9b, 0, 1);
    private static final byte[] SIX_TO_FOUR = prefix(0x20, 0x02);
    private static final byte[] MAPPED = prefix(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff);
    private static final byte[] COMPATIBLE = new byte[12];

    private Addresses() {}

    private static byte[] prefix(int... values) {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return bytes;
    }

    /**
     * Reads an address without looking up anything: IPv4 with four decimal numbers, or IPv6 without
     * brackets. Returns null for everything else.
     */
    static InetAddress parse(String text) {
        try {
            Matcher ipv4 = IPV4.matcher(text);
            if (ipv4.matches()) {
                byte[] bytes = new byte[4];
                for (int i = 0; i < bytes.length; i++) {
                    bytes[i] = (byte) Integer.parseInt(ipv4.group(i + 1));
                }
                return InetAddress.getByAddress(bytes);
            }
            // With the brackets, it is never taken for a name.
            return IPV6.matcher(text).matches() ? InetAddress.getByName("[" + text + "]") : null;
        } catch (UnknownHostException e) {
            return null;
        }
    }

    /** Returns whether no setting can allow the address. */
    static boolean isNeverAllowed(InetAddress address) {
        return isReserved(address)
                || startsWith(address.getAddress(), LOCAL_NAT64)
                || isReserved(withoutIpv6(address));
    }

    private static boolean isReserved(InetAddress address) {
        return address.isLinkLocalAddress()
                || address.isAnyLocalAddress()
                || address.isMulticastAddress()
                || Arrays.equals(address.getAddress(), EC2_METADATA);
    }

    static boolean isLoopback(InetAddress address) {
        return address.isLoopbackAddress() || withoutIpv6(address).isLoopbackAddress();
    }

    /** Returns the IPv4 address that an IPv6 address contains, or else the address itself. */
    static InetAddress withoutIpv6(InetAddress address) {
        byte[] bytes = address.getAddress();
        if (bytes.length == 4) {
            return address;
        }
        if (startsWith(bytes, SIX_TO_FOUR)) {
            return ipv4(bytes, SIX_TO_FOUR.length);
        }
        boolean isCompatible =
                startsWith(bytes, COMPATIBLE)
                        && !address.isAnyLocalAddress()
                        && !address.isLoopbackAddress();
        if (isCompatible || startsWith(bytes, MAPPED) || startsWith(bytes, NAT64)) {
            return ipv4(bytes, 12);
        }
        return address;
    }

    private static InetAddress ipv4(byte[] bytes, int from) {
        try {
            return InetAddress.getByAddress(Arrays.copyOfRange(bytes, from, from + 4));
        } catch (UnknownHostException e) {
            throw new IllegalStateException("four bytes are always an address", e);
        }
    }

    private static boolean startsWith(byte[] bytes, byte[] prefix) {
        return bytes.length > prefix.length
                && Arrays.equals(bytes, 0, prefix.length, prefix, 0, prefix.length);
    }
}
