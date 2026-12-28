// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.function.Consumer;

/** Checks whether the values of the known keys can be read. */
final class EntryFormat {
    private EntryFormat() {}

    /**
     * Checks a value. Other keys may come from a newer version and are always accepted.
     *
     * @throws IllegalArgumentException if this version cannot read it. The message does not contain
     *     the value
     */
    static void check(EtcdEntry entry) {
        formatOf(entry.key()).accept(entry.value());
    }

    private static Consumer<String> formatOf(String key) {
        return switch (key) {
            case EtcdKeys.CONTROLLER -> EtcdValues::parseString;
            case EtcdKeys.RING -> RingRecord::parse;
            case EtcdKeys.NEXT_TW_ID -> EtcdValues::parseLong;
            default -> {
                if (isChild(key, EtcdKeys.NODES)) {
                    yield NodeRecord::parse;
                } else if (isChild(key, EtcdKeys.WORKERS)) {
                    yield EtcdValues::parseString;
                } else if (isChild(key, EtcdKeys.TIME_WHEELS)) {
                    yield TimeWheelRecord::parse;
                } else {
                    yield value -> {};
                }
            }
        };
    }

    private static boolean isChild(String key, String parent) {
        return key.startsWith(parent) && key.indexOf('/', parent.length()) < 0;
    }
}
