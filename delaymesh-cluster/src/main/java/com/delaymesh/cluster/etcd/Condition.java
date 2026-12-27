// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.Objects;

/** What has to be true for a write to be executed. */
public sealed interface Condition {
    /** The key does not exist. */
    record Absent(String key) implements Condition {
        public Absent {
            Objects.requireNonNull(key, "key");
        }
    }

    /** The key has not been changed since the revision. */
    record Unchanged(String key, long modRevision) implements Condition {
        public Unchanged {
            Objects.requireNonNull(key, "key");
            requireRevision(modRevision);
        }
    }

    /** The key has not been deleted since the revision. Its value may have changed. */
    record SameCreation(String key, long createRevision) implements Condition {
        public SameCreation {
            Objects.requireNonNull(key, "key");
            requireRevision(createRevision);
        }
    }

    /** To ETCD, revision 0 means that the key does not exist, which {@link Absent} expresses. */
    private static void requireRevision(long revision) {
        if (revision <= 0) {
            throw new IllegalArgumentException("not the revision of an existing key: " + revision);
        }
    }
}
