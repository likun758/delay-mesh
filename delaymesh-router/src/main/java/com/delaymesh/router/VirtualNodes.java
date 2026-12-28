// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.HashRing;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Optional;
import java.util.Set;

/**
 * The positions of the time wheels of one hash ring. All nodes, also those of adjacent versions,
 * have to calculate the same ones.
 */
final class VirtualNodes {
    private static final int NODES_PER_TIME_WHEEL = 512;

    /** A position is an unsigned number. */
    private record VirtualNode(long position, String twId) {}

    private final HashRing ring;
    private final VirtualNode[] nodes;

    VirtualNodes(HashRing ring) {
        this.ring = ring;
        MessageDigest digest = Sha256.digest();
        nodes = new VirtualNode[ring.twIds().size() * NODES_PER_TIME_WHEEL];
        int next = 0;
        for (String twId : ring.twIds()) {
            for (int i = 0; i < NODES_PER_TIME_WHEEL; i++) {
                nodes[next++] = new VirtualNode(position(digest, twId + "#" + i), twId);
            }
        }
        Arrays.sort(
                nodes,
                Comparator.comparingLong((VirtualNode node) -> node.position() ^ Long.MIN_VALUE)
                        .thenComparing(VirtualNode::twId));
    }

    HashRing ring() {
        return ring;
    }

    /** Returns the first 8 bytes of the SHA-256 as a big-endian number. */
    static long position(String text) {
        return position(Sha256.digest(), text);
    }

    private static long position(MessageDigest digest, String text) {
        return ByteBuffer.wrap(digest.digest(text.getBytes(StandardCharsets.UTF_8))).getLong();
    }

    /**
     * Returns the time wheel at the position of a snowflake, or the next one along the ring that is
     * not excluded.
     */
    Optional<String> select(long snowflake, Set<String> excluded) {
        if (excluded.containsAll(ring.twIds())) {
            return Optional.empty();
        }
        int first = firstFrom(position(Long.toString(snowflake)));
        for (int i = 0; i < nodes.length; i++) {
            String twId = nodes[(first + i) % nodes.length].twId();
            if (!excluded.contains(twId)) {
                return Optional.of(twId);
            }
        }
        return Optional.empty();
    }

    /** Returns the index of the first node whose position is not smaller. */
    private int firstFrom(long position) {
        int low = 0;
        int high = nodes.length;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (Long.compareUnsigned(nodes[middle].position(), position) < 0) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }
}
