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
            case EtcdKeys.CONTROLLER -> EntryFormat::checkString;
            case EtcdKeys.RING -> RingRecord::parse;
            case EtcdKeys.NEXT_TW_ID -> EntryFormat::checkInteger;
            default -> {
                if (isChild(key, EtcdKeys.NODES)) {
                    yield NodeRecord::parse;
                } else if (isChild(key, EtcdKeys.WORKERS)) {
                    yield EntryFormat::checkString;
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

    private static void checkString(String value) {
        if (!(Json.read(value) instanceof String)) {
            throw new IllegalArgumentException("not a JSON string");
        }
    }

    private static void checkInteger(String value) {
        Object number = Json.read(value);
        if (!(number instanceof Integer || number instanceof Long)) {
            throw new IllegalArgumentException("not a 64-bit JSON integer");
        }
    }
}
