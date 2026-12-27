// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.etcd.jetcd.ByteSequence;

/** Converts between strings and the byte sequences of jetcd. */
final class Bytes {
    private Bytes() {}

    static ByteSequence of(String text) {
        return ByteSequence.from(text, UTF_8);
    }

    static String toString(ByteSequence bytes) {
        return bytes.toString(UTF_8);
    }
}
