// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import static com.delaymesh.acceptance.storageredis.Messages.HASH_TAG;
import static com.delaymesh.acceptance.storageredis.Messages.HOUR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.lettuce.core.ScoredValue;
import io.lettuce.core.api.sync.RedisCommands;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Compares all keys of time wheel 1 with each other. */
final class Consistency {
    private static final DateTimeFormatter HOUR_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMddHH").withZone(ZoneOffset.UTC);

    private Consistency() {}

    static String prefix(String clusterName) {
        return "delaymesh:" + clusterName + ":{" + HASH_TAG + "}:";
    }

    static String hour(long time) {
        return HOUR_FORMAT.format(Instant.ofEpochMilli(Math.floorDiv(time, HOUR) * HOUR));
    }

    /** Returns how many messages have each status. */
    static Map<String, Integer> check(RedisCommands<String, String> redis, String clusterName) {
        String prefix = prefix(clusterName);
        Map<String, String> buckets = new HashMap<>();
        Map<String, String> failed = new HashMap<>();
        Set<String> contents = new HashSet<>();
        Map<String, Map<String, String>> states = new HashMap<>();
        for (String key : redis.keys(prefix + "*")) {
            String name = key.substring(prefix.length());
            if (name.startsWith("bkt:")) {
                addAll(redis, key, name.substring(4, 14), buckets);
            } else if (name.startsWith("failed:")) {
                addAll(redis, key, name.substring(7), failed);
            } else if (name.startsWith("msg:")) {
                contents.add(name.substring(4));
            } else if (name.startsWith("st:")) {
                states.put(name.substring(3), redis.hgetall(key));
            }
        }
        Map<String, String> inflight = new HashMap<>();
        addAll(redis, prefix + "inflight", "", inflight);

        Map<String, Integer> counts = new HashMap<>();
        Set<String> withContent = new HashSet<>();
        for (Map.Entry<String, Map<String, String>> entry : states.entrySet()) {
            String id = entry.getKey();
            Map<String, String> state = entry.getValue();
            String status = state.get("status");
            counts.merge(status, 1, Integer::sum);
            long next = Long.parseLong(state.get("next_attempt_at"));
            long due = Long.parseLong(state.get("deliver_at"));
            assertEquals(
                    status.equals("pending") ? hour(next) + "@" + next : null,
                    buckets.remove(id),
                    () -> "time bucket of " + id + " " + status);
            assertEquals(
                    status.equals("delivering") ? "@" + state.get("lease_until") : null,
                    inflight.remove(id),
                    () -> "inflight of " + id + " " + status);
            assertEquals(
                    status.equals("failed") ? hour(due) + "@" + due : null,
                    failed.remove(id),
                    () -> "failed index of " + id + " " + status);
            if (!Set.of("delivered", "cancelled").contains(status)) {
                withContent.add(id);
            }
        }
        assertEquals(Map.of(), buckets, "pending without a state");
        assertEquals(Map.of(), inflight, "in delivery without a state");
        assertEquals(Map.of(), failed, "failed without a state");
        assertEquals(withContent, contents, "messages with content");
        assertEquals(
                Integer.toString(counts.getOrDefault("pending", 0)),
                redis.hget(prefix + "stat", "pending"),
                "the number of pending messages");
        return counts;
    }

    private static void addAll(
            RedisCommands<String, String> redis,
            String key,
            String hour,
            Map<String, String> target) {
        for (ScoredValue<String> member : redis.zrangeWithScores(key, 0, -1)) {
            String former = target.put(member.getValue(), hour + "@" + (long) member.getScore());
            assertTrue(former == null, () -> member.getValue() + " is indexed twice");
        }
    }
}
