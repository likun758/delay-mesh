// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.common.ClusterView;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LocalNode;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A cluster that is what the test says. The setters replace a value in any case, while {@code
 * learn} only accepts newer ones. Thread-safe.
 */
public final class FixedClusterView implements ClusterView {
    private final Map<String, Leadership> leaders = new ConcurrentHashMap<>();
    private final AtomicReference<HashRing> ring =
            new AtomicReference<>(new HashRing(0, List.of()));
    private volatile LocalNode localNode;

    /** Creates a cluster without Leaders. A null node has not been registered yet. */
    public FixedClusterView(LocalNode localNode) {
        this.localNode = localNode;
    }

    /** Sets this node. Null means that it has not been registered yet. */
    public void setLocalNode(LocalNode localNode) {
        this.localNode = localNode;
    }

    public void setLeader(Leadership leadership) {
        leaders.put(leadership.twId(), leadership);
    }

    public void removeLeader(String twId) {
        leaders.remove(twId);
    }

    public void setRing(HashRing ring) {
        this.ring.set(ring);
    }

    @Override
    public Optional<LocalNode> localNode() {
        return Optional.ofNullable(localNode);
    }

    @Override
    public Optional<Leadership> leaderOf(String twId) {
        return Optional.ofNullable(leaders.get(twId));
    }

    @Override
    public HashRing ring() {
        return ring.get();
    }

    @Override
    public void learn(Leadership leadership) {
        leaders.merge(
                leadership.twId(),
                leadership,
                (known, learned) -> learned.epoch() > known.epoch() ? learned : known);
    }

    @Override
    public void learn(HashRing ring) {
        this.ring.accumulateAndGet(
                ring, (known, learned) -> learned.version() > known.version() ? learned : known);
    }
}
