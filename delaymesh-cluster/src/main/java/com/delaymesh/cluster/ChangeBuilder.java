// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdValues;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

/** Collects the writes of one transaction, each together with the condition it needs. */
final class ChangeBuilder {
    /** Leaves room for the other keys within the 128 conditions and writes that ETCD accepts. */
    static final int MAX_TIME_WHEELS = 64;

    private final ClusterState state;
    private final TermMetadata metadata;
    private final List<String> descriptions = new ArrayList<>();
    private final List<Condition> conditions = new ArrayList<>();
    private final List<Write> writes = new ArrayList<>();
    private final Map<String, Switchover> switchovers = new HashMap<>();
    private final Set<String> handovers = new HashSet<>();

    /** The time wheels that join the hash ring, and those that leave it. */
    private final Set<String> joining = new HashSet<>();

    private final Set<String> leaving = new HashSet<>();
    private int timeWheels;

    /**
     * @param state what the transaction is based on
     * @param metadata what the state does not show
     */
    ChangeBuilder(ClusterState state, TermMetadata metadata) {
        this.state = state;
        this.metadata = metadata;
    }

    boolean isEmpty() {
        return writes.isEmpty();
    }

    boolean isFull() {
        return remaining() == 0;
    }

    /** Returns how many more time wheels fit into this transaction. */
    int remaining() {
        return MAX_TIME_WHEELS - timeWheels;
    }

    /** Creates or updates a time wheel. The hash ring contains it exactly while it is active. */
    ChangeBuilder put(String twId, TimeWheelRecord timeWheel, String reason) {
        Versioned<TimeWheelRecord> former = state.timeWheels().get(twId);
        put(EtcdKeys.timeWheel(twId), former, timeWheel.toJson());
        timeWheels++;
        descriptions.add(
                "time wheel "
                        + twId
                        + ": epoch "
                        + timeWheel.epoch()
                        + ", Leader "
                        + timeWheel.leader()
                        + ", reason: "
                        + reason);
        boolean active = timeWheel.lifecycle() == TimeWheelLifecycle.ACTIVE;
        boolean wasActive =
                former != null && former.value().lifecycle() == TimeWheelLifecycle.ACTIVE;
        if (active && !wasActive) {
            joining.add(twId);
        } else if (wasActive && !active) {
            leaving.add(twId);
        }
        return this;
    }

    /** Deletes an existing time wheel, which also leaves the hash ring. */
    ChangeBuilder remove(String twId, String reason) {
        Versioned<TimeWheelRecord> former = state.timeWheels().get(twId);
        String key = EtcdKeys.timeWheel(twId);
        conditions.add(Versioned.unchanged(key, former));
        writes.add(new Write.Delete(key));
        timeWheels++;
        descriptions.add("time wheel " + twId + ": deleted, reason: " + reason);
        if (state.ring() != null && state.ring().value().twIds().contains(twId)) {
            leaving.add(twId);
        }
        return this;
    }

    /** Gives a time wheel a new Leader. */
    ChangeBuilder switchLeader(
            String twId, TimeWheelRecord timeWheel, Switchover switchover, String reason) {
        switchovers.put(twId, switchover);
        if (timeWheel.switchReason() == SwitchReason.PLANNED) {
            handovers.add(twId);
        }
        return put(twId, timeWheel, reason);
    }

    ChangeBuilder putNextNumber(long number) {
        put(EtcdKeys.NEXT_TW_ID, state.nextNumber(), EtcdValues.ofLong(number));
        descriptions.add("next time wheel: " + number);
        return this;
    }

    private void put(String key, Versioned<?> former, String value) {
        conditions.add(Versioned.unchanged(key, former));
        writes.add(new Write.Put(key, value, 0));
    }

    Change build() {
        if (!joining.isEmpty() || !leaving.isEmpty()) {
            putRing();
        }
        return new Change(descriptions, conditions, writes, switchovers, handovers);
    }

    private void putRing() {
        SortedSet<String> active = new TreeSet<>(ClusterState.BY_NUMBER);
        active.addAll(joining);
        state.timeWheels()
                .forEach((twId, known) -> {
                    if (!metadata.skipsTimeWheel(twId)
                            && known.value().lifecycle() == TimeWheelLifecycle.ACTIVE) {
                        active.add(twId);
                    }
                });
        if (state.ring() != null) {
            Set<String> lost = metadata.lost(state);
            state.ring().value().twIds().stream()
                    .filter(twId -> staysInRing(twId, lost))
                    .forEach(active::add);
        }
        active.removeAll(leaving);
        long version = state.ring() == null ? 1 : state.ring().value().version() + 1;
        put(EtcdKeys.RING, state.ring(), new RingRecord(version, List.copyOf(active)).toJson());
        descriptions.add("hash ring " + version + " with " + active.size() + " time wheels");
    }

    /**
     * Returns whether a published time wheel stays, although the state does not tell whether it is
     * active: it cannot be read, was lost, or is restored by one of the next transactions.
     */
    private boolean staysInRing(String twId, Set<String> lost) {
        if (metadata.skipsTimeWheel(twId)) {
            return true;
        }
        StoredTimeWheels stored = metadata.stored();
        return !state.timeWheels().containsKey(twId)
                && (lost.contains(twId) || (stored.contains(twId) && !stored.isClosed(twId)));
    }
}
