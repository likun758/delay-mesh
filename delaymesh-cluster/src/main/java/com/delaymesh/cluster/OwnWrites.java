// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Write;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

/**
 * The keys that the Controller has written, until the mirror shows the result. Whoever calculated
 * with the state from before would do the same again, for example move one time wheel too many.
 *
 * <p>It does not matter what the mirror shows instead: another node may have changed the key right
 * after the Controller, so that the value of the Controller is never seen.
 *
 * <p>The times are those of {@link ConnectedTime}. Not thread-safe.
 */
final class OwnWrites {
    /** A write whose result is not known may never have been executed. */
    static final long LIMIT = Duration.ofSeconds(10).toNanos();

    private final Map<String, Replaced> all = new HashMap<>();

    /**
     * What a write was based on.
     *
     * @param revision 0 if the key did not exist
     */
    private record Replaced(long revision, long writtenAt) {}

    void clear() {
        all.clear();
    }

    /**
     * A change has been written, or possibly.
     *
     * @param state what it is based on
     */
    void add(Change change, ClusterState state, long now) {
        for (Write write : change.writes()) {
            all.put(write.key(), new Replaced(state.revisionOf(write.key()), now));
        }
    }

    /** Forgets what the state shows, and what has taken too long. */
    void observe(ClusterState state, long now) {
        all.entrySet()
                .removeIf(entry -> {
                    Replaced replaced = entry.getValue();
                    return state.revisionOf(entry.getKey()) != replaced.revision()
                            || now - replaced.writtenAt() >= LIMIT;
                });
    }

    /** Returns the keys whose current value is not known. */
    Set<String> unseen() {
        return Set.copyOf(all.keySet());
    }

    /** Returns when the next key is given up. */
    OptionalLong nextDeadline() {
        return all.values().stream().mapToLong(replaced -> replaced.writtenAt() + LIMIT).min();
    }
}
