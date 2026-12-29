// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdValues;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * The data of the cluster at one revision. What cannot be read is left out, as if it did not exist.
 * The mirror has left it out already, so that only a state that comes directly from ETCD tells what
 * it is, see {@link #unreadable}.
 */
final class ClusterState {
    /** The order in which time wheels are created: 2 comes before 10. */
    static final Comparator<String> BY_NUMBER =
            Comparator.comparingInt(String::length).thenComparing(Comparator.naturalOrder());

    private final EtcdSnapshot snapshot;
    private final SortedMap<String, Versioned<NodeRecord>> nodes = new TreeMap<>();
    private final SortedMap<String, Versioned<TimeWheelRecord>> timeWheels =
            new TreeMap<>(BY_NUMBER);
    private final Versioned<RingRecord> ring;
    private final Versioned<String> controller;
    private final Versioned<Long> nextNumber;
    private final Set<String> unreadable = new HashSet<>();

    ClusterState(EtcdSnapshot snapshot) {
        this.snapshot = snapshot;
        for (String key : snapshot.entries().keySet()) {
            EtcdKeys.nodeOf(key).ifPresent(id -> putReadable(nodes, id, key, NodeRecord::parse));
            EtcdKeys.timeWheelOf(key)
                    .ifPresent(id -> putReadable(timeWheels, id, key, TimeWheelRecord::parse));
        }
        ring = read(EtcdKeys.RING, RingRecord::parse);
        controller = read(EtcdKeys.CONTROLLER, EtcdValues::parseString);
        nextNumber = read(EtcdKeys.NEXT_TW_ID, EtcdValues::parseLong);
    }

    private <T> void putReadable(
            SortedMap<String, Versioned<T>> target,
            String id,
            String key,
            Function<String, T> parser) {
        Versioned<T> value = read(key, parser);
        if (value != null) {
            target.put(id, value);
        }
    }

    /** Returns null if the key does not exist or cannot be read. */
    private <T> Versioned<T> read(String key, Function<String, T> parser) {
        EtcdEntry entry = snapshot.entries().get(key);
        if (entry == null) {
            return null;
        }
        try {
            return Versioned.parse(entry, parser);
        } catch (IllegalArgumentException e) {
            // The caller finds out through the set of these keys.
            unreadable.add(key);
            return null;
        }
    }

    /**
     * Returns the keys of the nodes, the time wheels, the hash ring, the Controller and the next
     * number whose values cannot be read.
     */
    Set<String> unreadable() {
        return Collections.unmodifiableSet(unreadable);
    }

    /** Returns the revision of the last change of a key, or 0 if it does not exist. */
    long revisionOf(String key) {
        EtcdEntry entry = snapshot.entries().get(key);
        return entry == null ? 0 : entry.modRevision();
    }

    /** Returns the data that this was parsed from. */
    EtcdSnapshot snapshot() {
        return snapshot;
    }

    /** Returns the registered nodes by their ID, sorted. */
    SortedMap<String, Versioned<NodeRecord>> nodes() {
        return Collections.unmodifiableSortedMap(nodes);
    }

    /** Returns all time wheels by their ID, sorted by their number. */
    SortedMap<String, Versioned<TimeWheelRecord>> timeWheels() {
        return Collections.unmodifiableSortedMap(timeWheels);
    }

    /** Returns the hash ring, or null if it has never been published. */
    Versioned<RingRecord> ring() {
        return ring;
    }

    /** Returns the node that uses a worker ID, or null. */
    Versioned<String> worker(int workerId) {
        EtcdEntry entry = snapshot.entries().get(EtcdKeys.worker(workerId));
        return entry == null ? null : Versioned.parse(entry, EtcdValues::parseString);
    }

    /** Returns the node ID of the Controller, or null. Its creation revision is the term. */
    Versioned<String> controller() {
        return controller;
    }

    /** Returns the term of the current Controller, or 0 if there is none. */
    long term() {
        return controller == null ? 0 : controller.createRevision();
    }

    /** Returns the number of the next time wheel, or null if there has never been one. */
    Versioned<Long> nextNumber() {
        return nextNumber;
    }

    /** Returns the number of the next time wheel. The first one is 1. */
    long nextNumberOrFirst() {
        return nextNumber == null ? 1 : nextNumber.value();
    }

    /** Returns whether a certain process is registered under the name of its node. */
    boolean isRegistered(String nodeId, String instanceId) {
        Versioned<NodeRecord> node = nodes.get(nodeId);
        return node != null && node.value().instanceId().equals(instanceId);
    }

    /** Returns the nodes that can become a Leader, sorted. */
    List<String> readyNodes() {
        return nodes.entrySet().stream()
                .filter(node -> node.getValue().value().status() == NodeStatus.READY)
                .map(Map.Entry::getKey)
                .toList();
    }

    /** Returns whether the Leader of a time wheel exists and is still the same process. */
    boolean hasValidLeader(TimeWheelRecord timeWheel) {
        return timeWheel.leader() != null
                && isRegistered(timeWheel.leader(), timeWheel.leaderInstance());
    }
}
