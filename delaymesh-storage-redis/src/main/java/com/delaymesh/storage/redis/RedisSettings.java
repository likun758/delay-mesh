// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The settings of the plugin. A blank value counts as missing.
 *
 * @param mode how Redis is deployed
 * @param nodes the servers, or the Sentinels in this mode; not empty
 * @param username the user of Redis, empty for the default one
 * @param password the password of Redis, empty if there is none
 * @param sentinelMaster the name by which the Sentinels know the master
 * @param statusRetention how long finished messages are kept, in milliseconds
 */
record RedisSettings(
        RedisMode mode,
        List<Node> nodes,
        String username,
        String password,
        String sentinelMaster,
        long statusRetention) {

    private static final Pattern NODE = Pattern.compile("([^\\s:]+):([0-9]{1,5})");
    private static final int MAX_PORT = 65_535;
    private static final long MAX_RETENTION = Duration.ofDays(365).toMillis();

    record Node(String host, int port) {}

    /**
     * Reads the settings.
     *
     * @throws IllegalArgumentException if one is missing or invalid. It names the setting, but does
     *     not contain its value, which could be a password in the wrong place
     */
    static RedisSettings parse(Map<String, String> config) {
        RedisMode mode =
                RedisMode.of(value(config, "mode", "standalone"))
                        .orElseThrow(() -> invalid("mode must be standalone, sentinel or cluster"));
        return new RedisSettings(
                mode,
                parseNodes(value(config, "nodes", ""), mode),
                value(config, "username", ""),
                value(config, "password", ""),
                value(config, "sentinel-master", "mymaster"),
                parseRetention(value(config, "status-retention", "604800000")));
    }

    private static String value(Map<String, String> config, String name, String defaultValue) {
        String value = config.get(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }

    private static List<Node> parseNodes(String value, RedisMode mode) {
        List<Node> nodes = new ArrayList<>();
        for (String node : value.split(",", -1)) {
            Matcher matcher = NODE.matcher(node.strip());
            int port = matcher.matches() ? Integer.parseInt(matcher.group(2)) : 0;
            if (port < 1 || port > MAX_PORT) {
                throw invalid("nodes must be one or more host:port, separated by commas");
            }
            nodes.add(new Node(matcher.group(1), port));
        }
        if (mode == RedisMode.STANDALONE && nodes.size() > 1) {
            throw invalid("nodes must be a single host:port in the mode standalone");
        }
        return List.copyOf(nodes);
    }

    private static long parseRetention(String value) {
        long retention;
        try {
            retention = Long.parseLong(value);
        } catch (NumberFormatException e) {
            retention = 0; // Rejected below, without the cause, because it contains the value.
        }
        if (retention <= 0 || retention > MAX_RETENTION) {
            throw invalid(
                    "status-retention must be a positive number of milliseconds, at most 365 days");
        }
        return retention;
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }

    /** Leaves out the password. */
    @Override
    public String toString() {
        return "RedisSettings[mode=" + mode + ", nodes=" + nodes + "]";
    }
}
