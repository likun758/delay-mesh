// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.util.Objects;

/** One change of a transaction. */
public sealed interface Write {
    String key();

    /**
     * Creates or replaces a key.
     *
     * @param leaseId the lease that the key ends with, or 0
     */
    record Put(String key, String value, long leaseId) implements Write {
        public Put {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
        }

        /** Without the value, which must not be logged. */
        @Override
        public String toString() {
            return "Put[key=" + key + ", leaseId=" + leaseId + "]";
        }
    }

    /** Deletes a key, if it exists. */
    record Delete(String key) implements Write {
        public Delete {
            Objects.requireNonNull(key, "key");
        }
    }
}
