// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import java.nio.charset.StandardCharsets;

/** MurmurHash3 with 32 bits and seed 0. */
final class MurmurHash {
    private static final int C1 = 0xcc9e2d51;
    private static final int C2 = 0x1b873593;

    private MurmurHash() {}

    /** Hashes the UTF-8 bytes of a text. The result is meant to be read as an unsigned number. */
    static int hash32(String text) {
        byte[] data = text.getBytes(StandardCharsets.UTF_8);
        int hash = 0;
        int blocksEnd = data.length & ~3;
        for (int i = 0; i < blocksEnd; i += 4) {
            hash ^= mix(littleEndian(data, i, 4));
            hash = Integer.rotateLeft(hash, 13) * 5 + 0xe6546b64;
        }
        hash ^= mix(littleEndian(data, blocksEnd, data.length - blocksEnd));

        hash ^= data.length;
        hash ^= hash >>> 16;
        hash *= 0x85ebca6b;
        hash ^= hash >>> 13;
        hash *= 0xc2b2ae35;
        return hash ^ hash >>> 16;
    }

    private static int littleEndian(byte[] data, int offset, int length) {
        int value = 0;
        for (int i = 0; i < length; i++) {
            value |= (data[offset + i] & 0xff) << 8 * i;
        }
        return value;
    }

    private static int mix(int block) {
        return Integer.rotateLeft(block * C1, 15) * C2;
    }
}
