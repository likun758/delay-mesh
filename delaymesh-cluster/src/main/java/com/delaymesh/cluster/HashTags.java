// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;

/** Chooses hash tags that distribute the time wheels evenly among the slots of a Redis Cluster. */
final class HashTags {
    private static final int SLOTS = 16_384;
    private static final int POLYNOMIAL = 0x1021;

    private HashTags() {}

    /**
     * Returns the tag of a new time wheel, close to the middle of the largest gap between the slots
     * of the others. The same arguments always lead to the same tag.
     */
    static String choose(long number, Collection<String> existing) {
        List<Integer> slots = existing.stream().map(HashTags::slot).distinct().sorted().toList();
        if (slots.isEmpty()) {
            return tag(number, 0);
        }
        int start = 0;
        int size = 0;
        for (int i = 0; i < slots.size(); i++) {
            int next = slots.get((i + 1) % slots.size());
            int distance = Math.floorMod(next - slots.get(i), SLOTS);
            // With a single slot, the gap is the whole circle.
            int gap = distance == 0 ? SLOTS : distance;
            if (gap > size) {
                start = slots.get(i);
                size = gap;
            }
        }
        int suffix = 0;
        while (!isInTheMiddle(slot(tag(number, suffix)), start, size)) {
            suffix++;
        }
        return tag(number, suffix);
    }

    private static String tag(long number, int suffix) {
        return "tw" + number + "-" + suffix;
    }

    /** Whether a slot is between 3/8 and 5/8 of a gap. */
    private static boolean isInTheMiddle(int slot, int start, int size) {
        int distance = Math.floorMod(slot - start, SLOTS);
        return 8 * distance >= 3 * size && 8 * distance <= 5 * size;
    }

    /** Returns what Redis Cluster calculates for the part of a key in braces. */
    static int slot(String tag) {
        int crc = 0;
        for (byte b : tag.getBytes(StandardCharsets.UTF_8)) {
            crc ^= (b & 0xff) << 8;
            for (int bit = 0; bit < 8; bit++) {
                crc <<= 1;
                if ((crc & 0x10000) != 0) {
                    crc ^= 0x10000 | POLYNOMIAL;
                }
            }
        }
        return crc % SLOTS;
    }
}
