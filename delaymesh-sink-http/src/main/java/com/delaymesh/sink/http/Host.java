// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import java.net.InetAddress;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * A host that is written in only one way: as a name, or as an address with nothing left to
 * interpret. Clients take {@code 127.1} or {@code 0x7f000001} for an address, so that the check of
 * the name would not notice where they connect to.
 *
 * <p>The Kafka sink has the same class, because the sinks share no module: change both.
 *
 * @param name in lowercase, an IPv6 address without brackets
 * @param address null if it is a name
 */
record Host(String name, InetAddress address) {
    private static final int MAX_LENGTH = 253;
    private static final String LABEL = "[A-Za-z0-9_-]{1,63}";
    private static final Pattern NAME = Pattern.compile("(" + LABEL + "\\.)*" + LABEL);

    /** Clients take everything with such an end for an IPv4 address. */
    private static final Pattern NUMERIC = Pattern.compile("(.*\\.)?([0-9]+|0[xX][^.]*)");

    /** Reads a host, with brackets around an IPv6 address. Returns null if it is not valid. */
    static Host parse(String text) {
        if (text.startsWith("[") && text.endsWith("]")) {
            String inner = text.substring(1, text.length() - 1);
            return inner.contains(":") ? ofAddress(inner) : null;
        }
        if (text.length() > MAX_LENGTH || !NAME.matcher(text).matches()) {
            return null;
        }
        return NUMERIC.matcher(text).matches()
                ? ofAddress(text)
                : new Host(text.toLowerCase(Locale.ROOT), null);
    }

    private static Host ofAddress(String text) {
        InetAddress address = Addresses.parse(text);
        return address == null ? null : new Host(text.toLowerCase(Locale.ROOT), address);
    }
}
