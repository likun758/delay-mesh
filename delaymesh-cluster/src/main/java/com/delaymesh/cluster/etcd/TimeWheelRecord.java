// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Who is responsible for a time wheel.
 *
 * @param leader the node ID of the Leader, null if there is none
 * @param leaderInstance the instance ID of the Leader, null if there is none
 * @param follower the node ID of the Follower, nullable
 * @param hashTag the hash tag of its keys in Redis, which never changes
 * @param epoch increases with every new Leader
 * @param status whether it is scheduled at the moment
 * @param switchReason why the Leader changed most recently, null before the first assignment
 * @param lifecycle the stage in its life
 * @param unknown the fields that this version does not know. A newer one has written them, so they
 *     have to be kept when the record is updated
 */
public record TimeWheelRecord(
        String leader,
        String leaderInstance,
        String follower,
        String hashTag,
        long epoch,
        TimeWheelStatus status,
        SwitchReason switchReason,
        TimeWheelLifecycle lifecycle,
        Map<String, Object> unknown) {
    private static final String LEADER = "leader";
    private static final String LEADER_INSTANCE = "leader_instance";
    private static final String FOLLOWER = "follower";
    private static final String HASH_TAG = "hash_tag";
    private static final String EPOCH = "epoch";
    private static final String STATUS = "status";
    private static final String SWITCH_REASON = "switch_reason";
    private static final String LIFECYCLE = "lifecycle";
    private static final Set<String> KNOWN =
            Set.of(
                    LEADER,
                    LEADER_INSTANCE,
                    FOLLOWER,
                    HASH_TAG,
                    EPOCH,
                    STATUS,
                    SWITCH_REASON,
                    LIFECYCLE);

    public TimeWheelRecord {
        Objects.requireNonNull(hashTag, "hashTag");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(lifecycle, "lifecycle");
        if (!Collections.disjoint(unknown.keySet(), KNOWN)) {
            throw new IllegalArgumentException("a known field is among the unknown ones");
        }
        // Not Map.copyOf, which does not accept null as a value.
        unknown = Collections.unmodifiableMap(new LinkedHashMap<>(unknown));
    }

    /**
     * Returns the record after the Controller has chosen a Leader, which does not work yet. A
     * Follower that becomes the Leader is not the Follower any more.
     */
    public TimeWheelRecord withLeader(
            String node, String instance, long newEpoch, SwitchReason reason) {
        return new TimeWheelRecord(
                node,
                instance,
                node.equals(follower) ? null : follower,
                hashTag,
                newEpoch,
                TimeWheelStatus.SWITCHING,
                reason,
                lifecycle,
                unknown);
    }

    /** Returns the record without a Leader. */
    public TimeWheelRecord withoutLeader(long newEpoch) {
        return new TimeWheelRecord(
                null,
                null,
                follower,
                hashTag,
                newEpoch,
                TimeWheelStatus.UNASSIGNED,
                switchReason,
                lifecycle,
                unknown);
    }

    /** Returns the record after its Leader has started to work. */
    public TimeWheelRecord running() {
        return new TimeWheelRecord(
                leader,
                leaderInstance,
                follower,
                hashTag,
                epoch,
                TimeWheelStatus.RUNNING,
                switchReason,
                lifecycle,
                unknown);
    }

    /**
     * Returns the record with another Follower.
     *
     * @param node null for none
     */
    public TimeWheelRecord withFollower(String node) {
        return new TimeWheelRecord(
                leader,
                leaderInstance,
                node,
                hashTag,
                epoch,
                status,
                switchReason,
                lifecycle,
                unknown);
    }

    /** Returns the record in another stage of its life. */
    public TimeWheelRecord withLifecycle(TimeWheelLifecycle stage) {
        return new TimeWheelRecord(
                leader,
                leaderInstance,
                follower,
                hashTag,
                epoch,
                status,
                switchReason,
                stage,
                unknown);
    }

    public String toJson() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put(LEADER, leader);
        fields.put(LEADER_INSTANCE, leaderInstance);
        fields.put(FOLLOWER, follower);
        fields.put(HASH_TAG, hashTag);
        fields.put(EPOCH, epoch);
        fields.put(STATUS, Json.name(status));
        fields.put(SWITCH_REASON, switchReason == null ? null : Json.name(switchReason));
        fields.put(LIFECYCLE, Json.name(lifecycle));
        fields.values().removeIf(Objects::isNull);
        fields.putAll(unknown);
        return Json.write(fields);
    }

    /**
     * @throws IllegalArgumentException if the content is not valid
     */
    public static TimeWheelRecord parse(String json) {
        JsonFields fields = JsonFields.parse(json);
        return new TimeWheelRecord(
                fields.optionalString(LEADER),
                fields.optionalString(LEADER_INSTANCE),
                fields.optionalString(FOLLOWER),
                fields.string(HASH_TAG),
                fields.longNumber(EPOCH),
                fields.constant(STATUS, TimeWheelStatus.class),
                fields.optionalConstant(SWITCH_REASON, SwitchReason.class),
                fields.constant(LIFECYCLE, TimeWheelLifecycle.class),
                fields.without(KNOWN));
    }

    /** Without the values of the unknown fields, because nobody knows what they contain. */
    @Override
    public String toString() {
        return "TimeWheelRecord[leader="
                + leader
                + ", leaderInstance="
                + leaderInstance
                + ", follower="
                + follower
                + ", hashTag="
                + hashTag
                + ", epoch="
                + epoch
                + ", status="
                + status
                + ", switchReason="
                + switchReason
                + ", lifecycle="
                + lifecycle
                + ", unknown="
                + unknown.keySet()
                + "]";
    }
}
