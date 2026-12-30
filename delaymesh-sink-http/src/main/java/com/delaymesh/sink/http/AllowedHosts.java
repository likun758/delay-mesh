// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/** The list of names and networks that messages may be sent to. Immutable. */
final class AllowedHosts {
    private static final Pattern BITS = Pattern.compile("[0-9]{1,3}");

    /** Compares the first bits only, so that those of the host may have any value. */
    private record Network(byte[] address, int bits) {
        boolean contains(byte[] other) {
            if (other.length != address.length) {
                return false;
            }
            for (int i = 0; i < bits; i++) {
                int mask = 0x80 >> i % 8;
                if (((address[i / 8] ^ other[i / 8]) & mask) != 0) {
                    return false;
                }
            }
            return true;
        }
    }

    private final Set<String> names = new HashSet<>();

    /** Each begins with a dot. */
    private final List<String> suffixes = new ArrayList<>();

    private final List<Network> networks = new ArrayList<>();

    /**
     * Reads a list that is separated by commas.
     *
     * @throws IllegalArgumentException if an entry is not valid. It contains the number of the
     *     entry
     */
    AllowedHosts(String list) {
        String[] entries = list.split(",", -1);
        for (int i = 0; i < entries.length; i++) {
            if (!add(entries[i].strip())) {
                throw new IllegalArgumentException(
                        "entry "
                                + (i + 1)
                                + " is not a name, *. with a name, an IP address or a network");
            }
        }
    }

    private boolean add(String entry) {
        int slash = entry.indexOf('/');
        if (slash >= 0) {
            return addNetwork(
                    Addresses.parse(entry.substring(0, slash)), entry.substring(slash + 1));
        }
        InetAddress address = Addresses.parse(entry);
        if (address != null) {
            return networks.add(new Network(address.getAddress(), address.getAddress().length * 8));
        }
        boolean isSuffix = entry.startsWith("*.");
        Host host = Host.parse(isSuffix ? entry.substring(2) : entry);
        if (host == null || host.address() != null) {
            return false;
        }
        if (isSuffix) {
            suffixes.add("." + host.name());
        } else {
            names.add(host.name());
        }
        return true;
    }

    private boolean addNetwork(InetAddress address, String length) {
        if (address == null || !BITS.matcher(length).matches()) {
            return false;
        }
        int bits = Integer.parseInt(length);
        return bits <= address.getAddress().length * 8
                && networks.add(new Network(address.getAddress(), bits));
    }

    /**
     * @param name in lowercase
     */
    boolean containsName(String name) {
        return names.contains(name) || suffixes.stream().anyMatch(name::endsWith);
    }

    boolean containsAddress(InetAddress address) {
        byte[] bytes = Addresses.withoutIpv6(address).getAddress();
        return networks.stream().anyMatch(network -> network.contains(bytes));
    }

    boolean hasNetworks() {
        return !networks.isEmpty();
    }
}
