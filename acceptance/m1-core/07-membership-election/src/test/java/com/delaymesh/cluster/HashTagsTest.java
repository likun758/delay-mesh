// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Check 12. */
class HashTagsTest {
    private static final int SLOTS = 16_384;

    /** The CRC16 of Redis Cluster, bit by bit. */
    private static int slot(String tag) {
        int crc = 0;
        for (byte b : tag.getBytes(StandardCharsets.UTF_8)) {
            crc ^= (b & 0xff) << 8;
            for (int i = 0; i < 8; i++) {
                crc = (crc & 0x8000) == 0 ? crc << 1 : crc << 1 ^ 0x1021;
            }
            crc &= 0xffff;
        }
        return crc % SLOTS;
    }

    private static List<String> tags(int count) {
        List<String> tags = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            tags.add(HashTags.choose(i, tags));
        }
        return tags;
    }

    @Test
    void choosesTheTagsOfTheSpec() {
        int[] suffixes = {0, 3, 10, 3, 1, 23, 2, 52, 43, 25, 40, 53};
        int[] slots = {13220, 6807, 2618, 10295, 16197, 4943, 8518, 14499, 11527, 954, 3853, 6019};
        List<String> tags = tags(12);
        for (int i = 0; i < 12; i++) {
            assertEquals("tw" + (i + 1) + "-" + suffixes[i], tags.get(i));
            assertEquals(slots[i], slot(tags.get(i)));
        }
    }

    /** The order of the existing time wheels has no influence. */
    @Test
    void theOrderDoesNotMatter() {
        List<String> tags = tags(40);
        assertEquals(HashTags.choose(41, tags), HashTags.choose(41, tags.reversed()));
    }

    /** Two time wheels exactly opposite to each other: the gap that starts first counts. */
    @Test
    void choosesTheFirstOfTwoEqualGaps() {
        String first = "a";
        String second =
                IntStream.iterate(0, i -> i + 1)
                        .mapToObj(i -> "b" + i)
                        .filter(tag -> slot(tag) == (slot(first) + SLOTS / 2) % SLOTS)
                        .findFirst()
                        .orElseThrow();
        int start = Math.min(slot(first), slot(second));
        int chosen = slot(HashTags.choose(3, List.of(first, second)));
        assertTrue(chosen > start && chosen < start + SLOTS / 2, "slot " + chosen);
    }

    @Test
    void distributesTheTimeWheelsEvenly() {
        int[] shards = new int[3];
        for (String tag : tags(256)) {
            shards[Math.min(slot(tag) / 5461, 2)]++;
        }
        double average = 256 / 3.0;
        for (int count : shards) {
            assertTrue(Math.abs(count - average) <= average * 0.05, "time wheels: " + count);
        }
    }
}
