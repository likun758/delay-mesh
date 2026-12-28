// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class HashTagsTest {
    private static List<String> create(int count) {
        List<String> tags = new ArrayList<>();
        for (int number = 1; number <= count; number++) {
            tags.add(HashTags.choose(number, tags));
        }
        return tags;
    }

    /** The example in the specification of Redis Cluster. */
    @Test
    void calculatesTheSlotLikeRedis() {
        assertEquals(0x31C3 % 16_384, HashTags.slot("123456789"));
    }

    @Test
    void choosesTheTagsOfTheSpec() {
        int[] suffixes = {0, 3, 10, 3, 1, 23, 2, 52, 43, 25, 40, 53};
        List<Integer> slots =
                List.of(
                        13_220, 6_807, 2_618, 10_295, 16_197, 4_943, 8_518, 14_499, 11_527, 954,
                        3_853, 6_019);
        List<String> expected =
                IntStream.range(0, suffixes.length)
                        .mapToObj(i -> "tw" + (i + 1) + "-" + suffixes[i])
                        .toList();
        List<String> tags = create(suffixes.length);
        assertEquals(expected, tags);
        assertEquals(slots, tags.stream().map(HashTags::slot).toList());
    }

    @Test
    void theOrderOfTheOthersDoesNotMatter() {
        List<String> tags = create(20);
        assertEquals(HashTags.choose(21, tags), HashTags.choose(21, tags.reversed()));
    }

    @Test
    void distributesTheTimeWheelsAmongThreeShards() {
        int[] shards = new int[3];
        create(256).forEach(tag -> shards[Math.min(HashTags.slot(tag) / 5_461, 2)]++);
        for (int count : shards) {
            assertTrue(Math.abs(count - 256 / 3.0) <= 256 / 3.0 * 0.05, "time wheels: " + count);
        }
    }
}
