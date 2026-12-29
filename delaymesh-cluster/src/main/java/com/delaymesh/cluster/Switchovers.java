// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Follows the changes of the Leaders of all time wheels until they are complete. The mirror may
 * still show an earlier state for a moment after a write, which must not be taken for a new one.
 *
 * <p>The times are those of {@link ConnectedTime}, except for {@link Switchover#startedAt}. Not
 * thread-safe.
 */
final class Switchovers {
    /** How long a new Leader may need. */
    static final long LIMIT = Duration.ofSeconds(10).toNanos();

    private final Map<String, Tracked> all = new HashMap<>();

    /** Not all fields are used at the same time. */
    private static final class Tracked {
        /** Null if there is only an attempt whose result is unknown. */
        private Switchover current;

        /** When the mirror showed the current attempt for the first time. */
        private OptionalLong seenAt = OptionalLong.empty();

        /** An attempt that has possibly been written, or null. */
        private Switchover unconfirmed;

        /** What the unconfirmed attempt was based on. Without this revision, it had no effect. */
        private long baseRevision;

        void setCurrent(Switchover switchover) {
            current = switchover;
            seenAt = OptionalLong.empty();
            unconfirmed = null;
        }
    }

    /**
     * A time wheel that is running again.
     *
     * @param took how long it was without a working Leader, in nanoseconds, if this is known
     */
    record Completed(String twId, TimeWheelRecord timeWheel, Leader former, OptionalLong took) {}

    /** Forgets everything, because another term begins. */
    void clear() {
        all.clear();
    }

    /** A new attempt has been written. */
    void started(String twId, Switchover switchover) {
        all.computeIfAbsent(twId, id -> new Tracked()).setCurrent(switchover);
    }

    /**
     * It is not known whether a new attempt has been written. If there was one before with the same
     * result, it remains: both are based on the same state, and it is the one that began earlier.
     *
     * @param revision the revision of the time wheel that the attempt is based on
     */
    void possiblyStarted(String twId, Switchover switchover, long revision) {
        Tracked tracked = all.computeIfAbsent(twId, id -> new Tracked());
        if (tracked.unconfirmed == null || tracked.baseRevision != revision) {
            tracked.unconfirmed = switchover;
            tracked.baseRevision = revision;
        }
    }

    /**
     * Compares with the latest state.
     *
     * @param now the connected time
     * @param nanoTime the time that {@link Switchover#startedAt} refers to
     * @return the time wheels that have been found running for the first time since their Leader
     *     changed. Without those that have only got their first Leader
     */
    List<Completed> observe(ClusterState state, long now, long nanoTime) {
        List<Completed> completed = new ArrayList<>();
        all.keySet().retainAll(state.timeWheels().keySet());
        state.timeWheels()
                .forEach((twId, known) -> {
                    Tracked tracked = all.get(twId);
                    if (tracked != null) {
                        resolveUnconfirmed(tracked, known);
                    }
                    TimeWheelRecord timeWheel = known.value();
                    if (isComplete(tracked, timeWheel)) {
                        addCompleted(twId, timeWheel, tracked.current, nanoTime, completed);
                    }
                    if (timeWheel.status() == TimeWheelStatus.SWITCHING) {
                        observeSwitching(twId, timeWheel, now);
                    } else if (tracked != null) {
                        observeOther(twId, tracked, timeWheel);
                    }
                });
        return completed;
    }

    private static void resolveUnconfirmed(Tracked tracked, Versioned<TimeWheelRecord> known) {
        if (tracked.unconfirmed == null) {
            return;
        }
        if (known.value().epoch() >= tracked.unconfirmed.epoch()) {
            tracked.setCurrent(tracked.unconfirmed);
        } else if (known.modRevision() != tracked.baseRevision) {
            tracked.unconfirmed = null;
        }
    }

    private static boolean isComplete(Tracked tracked, TimeWheelRecord timeWheel) {
        return tracked != null
                && tracked.current != null
                && tracked.current.epoch() == timeWheel.epoch()
                && timeWheel.status() == TimeWheelStatus.RUNNING;
    }

    private static void addCompleted(
            String twId,
            TimeWheelRecord timeWheel,
            Switchover switchover,
            long nanoTime,
            List<Completed> completed) {
        if (timeWheel.epoch() == 1) {
            return;
        }
        OptionalLong took =
                switchover.startedAt().isEmpty()
                        ? OptionalLong.empty()
                        : OptionalLong.of(nanoTime - switchover.startedAt().getAsLong());
        completed.add(new Completed(twId, timeWheel, switchover.former(), took));
    }

    private void observeSwitching(String twId, TimeWheelRecord timeWheel, long now) {
        Tracked tracked = all.computeIfAbsent(twId, id -> new Tracked());
        if (tracked.current == null || tracked.current.epoch() < timeWheel.epoch()) {
            // Written by somebody else.
            Switchover found = Switchover.found(timeWheel.epoch(), timeWheel.leader());
            tracked.current = found;
            tracked.seenAt = OptionalLong.empty();
        }
        if (tracked.current.epoch() == timeWheel.epoch() && tracked.seenAt.isEmpty()) {
            tracked.seenAt = OptionalLong.of(now);
        }
    }

    /** The time wheel is running, or has no Leader. */
    private void observeOther(String twId, Tracked tracked, TimeWheelRecord timeWheel) {
        if (tracked.current != null) {
            if (tracked.current.epoch() > timeWheel.epoch()) {
                // The mirror does not show the write yet.
                return;
            }
            if (tracked.current.epoch() == timeWheel.epoch()
                    && timeWheel.status() == TimeWheelStatus.UNASSIGNED) {
                // It goes on as soon as there is a node.
                tracked.seenAt = OptionalLong.empty();
                return;
            }
            tracked.current = null;
            tracked.seenAt = OptionalLong.empty();
        }
        if (tracked.unconfirmed == null) {
            all.remove(twId);
        }
    }

    /**
     * Returns the nodes that were the Leaders before. Also those of attempts with an unknown
     * result: once the state shows such an attempt, nothing else may mention its former Leader.
     */
    Set<String> formerLeaders() {
        Set<String> nodes = new HashSet<>();
        for (Tracked tracked : all.values()) {
            addFormer(tracked.current, nodes);
            addFormer(tracked.unconfirmed, nodes);
        }
        return nodes;
    }

    private static void addFormer(Switchover switchover, Set<String> nodes) {
        if (switchover != null && switchover.former() != null) {
            nodes.add(switchover.former().nodeId());
        }
    }

    /** Returns the latest attempts by time wheel. Those with an unknown result are left out. */
    Map<String, Switchover> current() {
        Map<String, Switchover> current = new HashMap<>();
        all.forEach((twId, tracked) -> {
            if (tracked.current != null) {
                current.put(twId, tracked.current);
            }
        });
        return current;
    }

    /** Returns the time wheels whose new Leader has not taken over in time. */
    Set<String> overdue(long now) {
        Set<String> overdue = new HashSet<>();
        all.forEach((twId, tracked) -> {
            if (tracked.seenAt.isPresent() && now - tracked.seenAt.getAsLong() >= LIMIT) {
                overdue.add(twId);
            }
        });
        return overdue;
    }

    /** Returns the time wheels with a successful write that the state does not contain yet. */
    Set<String> unseen(ClusterState state) {
        Set<String> unseen = new HashSet<>();
        current()
                .forEach((twId, switchover) -> {
                    Versioned<TimeWheelRecord> known = state.timeWheels().get(twId);
                    if (known != null && known.value().epoch() < switchover.epoch()) {
                        unseen.add(twId);
                    }
                });
        return unseen;
    }

    /** Returns when the next time wheel becomes overdue. */
    OptionalLong nextDeadline(long now) {
        return all.values().stream()
                .flatMapToLong(tracked -> tracked.seenAt.stream())
                .map(seenAt -> seenAt + LIMIT)
                .filter(deadline -> deadline > now)
                .min();
    }
}
