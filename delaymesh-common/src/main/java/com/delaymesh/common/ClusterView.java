// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.common;

import java.util.Optional;

/** What this node knows about the cluster. It may be out of date. Thread-safe. */
public interface ClusterView {
    /** Returns this node, or empty if it has not been registered yet. */
    Optional<LocalNode> localNode();

    /** Returns the Leader of a time wheel, or empty if none is available. */
    Optional<Leadership> leaderOf(String twId);

    /** Returns the hash ring, which only contains active time wheels. */
    HashRing ring();

    /**
     * Records a Leader that another node has reported. It is ignored unless its epoch is greater
     * than the known one. This only affects queries and does not notify a {@link
     * LeadershipListener}.
     */
    void learn(Leadership leadership);

    /**
     * Records a hash ring that another node has reported. It is ignored unless its version is
     * greater than the known one.
     */
    void learn(HashRing ring);
}
