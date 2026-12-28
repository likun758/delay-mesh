// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.ClusterView;
import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.NodeEndpoint;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Answers from the mirror, unless another node has reported something newer. What was reported is
 * kept apart, so that it influences nothing but the answers.
 */
final class MirroredClusterView implements ClusterView {
    private static final HashRing EMPTY = new HashRing(0, List.of());

    private final StateReader reader;
    private final Supplier<Optional<LocalNode>> localNode;
    private final ConcurrentMap<String, Leadership> learnedLeaders = new ConcurrentHashMap<>();
    private final AtomicReference<HashRing> learnedRing = new AtomicReference<>(EMPTY);

    MirroredClusterView(StateReader reader, Supplier<Optional<LocalNode>> localNode) {
        this.reader = reader;
        this.localNode = localNode;
    }

    @Override
    public Optional<LocalNode> localNode() {
        return localNode.get();
    }

    @Override
    public Optional<Leadership> leaderOf(String twId) {
        ClusterState state = reader.current();
        Leadership learned = learnedLeaders.get(twId);
        if (learned != null) {
            if (learned.epoch() > epoch(state, twId)) {
                return Optional.of(learned);
            }
            learnedLeaders.remove(twId, learned);
        }
        return Optional.ofNullable(state.timeWheels().get(twId))
                .map(Versioned::value)
                .filter(state::hasValidLeader)
                .map(timeWheel -> toLeadership(state, twId, timeWheel));
    }

    /** Returns -1 for a time wheel that is not in ETCD, so that every report is newer. */
    private static long epoch(ClusterState state, String twId) {
        Versioned<TimeWheelRecord> timeWheel = state.timeWheels().get(twId);
        return timeWheel == null ? -1 : timeWheel.value().epoch();
    }

    private static Leadership toLeadership(
            ClusterState state, String twId, TimeWheelRecord timeWheel) {
        NodeRecord leader = state.nodes().get(timeWheel.leader()).value();
        return new Leadership(
                twId,
                new NodeEndpoint(timeWheel.leader(), leader.host(), leader.grpcPort()),
                timeWheel.epoch(),
                timeWheel.lifecycle());
    }

    @Override
    public HashRing ring() {
        HashRing published = published(reader.current());
        HashRing learned = learnedRing.get();
        if (learned.version() > published.version()) {
            return learned;
        }
        learnedRing.compareAndSet(learned, EMPTY);
        return published;
    }

    private static HashRing published(ClusterState state) {
        return state.ring() == null
                ? EMPTY
                : new HashRing(state.ring().value().version(), state.ring().value().twIds());
    }

    @Override
    public void learn(Leadership leadership) {
        if (leadership.epoch() > epoch(reader.current(), leadership.twId())) {
            learnedLeaders.merge(
                    leadership.twId(),
                    leadership,
                    (known, reported) -> reported.epoch() > known.epoch() ? reported : known);
        }
    }

    @Override
    public void learn(HashRing ring) {
        if (ring.version() > published(reader.current()).version()) {
            learnedRing.accumulateAndGet(
                    ring,
                    (known, reported) -> reported.version() > known.version() ? reported : known);
        }
    }
}
