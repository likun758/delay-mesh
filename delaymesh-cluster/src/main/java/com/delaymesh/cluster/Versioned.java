// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdEntry;
import java.util.function.Function;

/** A value in ETCD with the revisions that a write has to check. */
record Versioned<T>(T value, long createRevision, long modRevision) {
    static <T> Versioned<T> parse(EtcdEntry entry, Function<String, T> parser) {
        return new Versioned<>(
                parser.apply(entry.value()), entry.createRevision(), entry.modRevision());
    }

    /**
     * Returns the condition that a key has not changed.
     *
     * @param known its last known value, or null if it did not exist
     */
    static Condition unchanged(String key, Versioned<?> known) {
        return known == null
                ? new Condition.Absent(key)
                : new Condition.Unchanged(key, known.modRevision());
    }
}
