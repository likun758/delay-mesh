// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A list of servers that is independent of how it was written: in lowercase, sorted and without
 * duplicates, which the client of Kafka would refuse.
 */
record BootstrapServers(List<Server> servers) {
    /**
     * @param text {@code host:port} in lowercase, with brackets around an IPv6 address
     */
    record Server(String text, Host host) {}

    private static final Pattern SERVER = Pattern.compile("(\\[[^\\]]*]|[^:\\[]+):([0-9]{1,5})");
    private static final int MAX_PORT = 65_535;

    /**
     * Reads servers that are separated by commas.
     *
     * @throws IllegalArgumentException if an entry is not valid. It contains the number of the
     *     entry
     */
    static BootstrapServers parse(String list) {
        String[] entries = list.split(",", -1);
        Server[] servers = new Server[entries.length];
        for (int i = 0; i < entries.length; i++) {
            servers[i] = parseServer(entries[i].strip());
            if (servers[i] == null) {
                throw new IllegalArgumentException(
                        "entry "
                                + (i + 1)
                                + " is not <host>:<port>. The host must be an ASCII name, four"
                                + " decimal numbers or an IPv6 address in brackets");
            }
        }
        return new BootstrapServers(
                Arrays.stream(servers)
                        .distinct()
                        .sorted((a, b) -> a.text().compareTo(b.text()))
                        .toList());
    }

    private static Server parseServer(String entry) {
        Matcher matcher = SERVER.matcher(entry);
        if (!matcher.matches()) {
            return null;
        }
        Host host = Host.parse(matcher.group(1));
        int port = Integer.parseInt(matcher.group(2));
        if (host == null || port < 1 || port > MAX_PORT) {
            return null;
        }
        String name = host.name().contains(":") ? "[" + host.name() + "]" : host.name();
        return new Server(name + ":" + port, host);
    }

    List<String> texts() {
        return servers.stream().map(Server::text).toList();
    }

    /** Identifies the producer and the downstream. */
    String id() {
        return String.join(",", texts());
    }
}
