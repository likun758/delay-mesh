// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;

/**
 * Chooses another Leader for the time wheels whose Leader has failed, is leaving or does not take
 * over. Used for a single calculation, because it counts what it has already chosen. Changes
 * nothing else.
 */
final class LeaderPlanner {
    private final ClusterState state;
    private final TermMetadata metadata;
    private final Progress progress;

    /** How many Leaders each ready node has, sorted by the node ID. */
    private final Map<String, Integer> leaders = new TreeMap<>();

    /** How many of them receive new messages, or will do so soon. */
    private final Map<String, Integer> activeLeaders = new HashMap<>();

    LeaderPlanner(ClusterState state, TermMetadata metadata, Progress progress) {
        this.state = state;
        this.metadata = metadata;
        this.progress = progress;
        state.readyNodes().forEach(nodeId -> leaders.put(nodeId, 0));
        state.timeWheels().forEach((twId, known) -> countLeader(twId, known.value()));
    }

    private void countLeader(String twId, TimeWheelRecord timeWheel) {
        if (progress.unseen().contains(twId)) {
            addLeader(progress.switchovers().get(twId).leader(), timeWheel, 1);
        } else if (!metadata.skipsTimeWheel(twId) && state.hasValidLeader(timeWheel)) {
            addLeader(timeWheel.leader(), timeWheel, 1);
        }
    }

    private void addLeader(String nodeId, TimeWheelRecord timeWheel, int count) {
        leaders.computeIfPresent(nodeId, (id, former) -> former + count);
        if (timeWheel.lifecycle() == TimeWheelLifecycle.ACTIVE
                || timeWheel.lifecycle() == TimeWheelLifecycle.CREATING) {
            activeLeaders.merge(nodeId, count, Integer::sum);
        }
    }

    /**
     * Each time wheel has a transaction of its own, so that a conflict does not hold up the others.
     */
    List<Change> plan() {
        List<Change> changes = new ArrayList<>();
        state.timeWheels()
                .forEach((twId, known) -> {
                    if (mayBeChanged(twId, known.value())) {
                        plan(twId, known.value()).ifPresent(changes::add);
                    }
                });
        return changes;
    }

    private boolean mayBeChanged(String twId, TimeWheelRecord timeWheel) {
        return !progress.unseen().contains(twId) && metadata.allowsLeader(twId, timeWheel);
    }

    /**
     * A time wheel with what is known about it.
     *
     * @param leader null if there is none
     * @param former the Leader before the change that is not complete, null if it is not known
     * @param failed the instance IDs of those that have not taken over in time
     * @param overdue whether the Leader is one of them
     */
    private record Subject(
            String twId,
            TimeWheelRecord timeWheel,
            Leader leader,
            Leader former,
            Set<String> failed,
            boolean overdue) {
        boolean isSwitching() {
            return timeWheel.status() == TimeWheelStatus.SWITCHING;
        }

        /** Whether the former Leader is expected to finish its deliveries. */
        boolean isBeingHandedOver() {
            return isSwitching() && timeWheel.switchReason() == SwitchReason.PLANNED;
        }
    }

    private Subject subject(String twId, TimeWheelRecord timeWheel) {
        Leader leader = Leader.of(timeWheel);
        Switchover current = progress.switchovers().get(twId);
        if (current == null) {
            return new Subject(twId, timeWheel, leader, null, Set.of(), false);
        }
        boolean overdue = progress.overdue().contains(twId);
        Set<String> failed = overdue ? current.failedWith(leader.instanceId()) : current.failed();
        return new Subject(twId, timeWheel, leader, current.former(), failed, overdue);
    }

    private Optional<Change> plan(String twId, TimeWheelRecord timeWheel) {
        Subject subject = subject(twId, timeWheel);
        Leader leader = subject.leader();
        if (leader == null) {
            return replaceMissing(subject, "there is no Leader");
        }
        if (isGone(leader)) {
            return replaceMissing(subject, "node " + leader.nodeId() + " is gone");
        }
        if (!leader.isRegisteredIn(state)) {
            return Optional.empty();
        }
        return replacePresent(subject).or(() -> recoverFormer(subject));
    }

    /**
     * Returns whether a process does not exist any more. Another process with the same name proves
     * it, otherwise it may only have lost its registration.
     */
    private boolean isGone(Leader process) {
        if (state.nodes().containsKey(process.nodeId())) {
            return !process.isRegisteredIn(state);
        }
        return !progress.awaited().contains(process.nodeId());
    }

    private Optional<Change> replaceMissing(Subject subject, String why) {
        TimeWheelRecord timeWheel = subject.timeWheel();
        Optional<String> node = choose(leaders.keySet(), timeWheel.follower(), subject.failed());
        if (node.isPresent()) {
            return Optional.of(switchTo(node.get(), subject, SwitchReason.FAILOVER, why));
        }
        TimeWheelRecord next = timeWheel.withoutLeader(timeWheel.epoch());
        if (next.equals(timeWheel)) {
            return Optional.empty();
        }
        ChangeBuilder change = new ChangeBuilder(state, metadata);
        return Optional.of(
                change.put(subject.twId(), next, why + ", and no node is ready").build());
    }

    /** Replaces a registered Leader that is leaving, or that has not taken over in time. */
    private Optional<Change> replacePresent(Subject subject) {
        Leader leader = subject.leader();
        NodeStatus status = state.nodes().get(leader.nodeId()).value().status();
        String why;
        String preferred;
        if (subject.overdue()) {
            why = "node " + leader.nodeId() + " has not taken over in time";
            // It has worked until now. After a failure, there is no reason to prefer it.
            preferred = subject.isBeingHandedOver() ? registeredNodeOf(subject.former()) : null;
        } else if (status == NodeStatus.DRAINING) {
            why = "node " + leader.nodeId() + " is leaving";
            preferred = subject.timeWheel().follower();
        } else {
            return Optional.empty();
        }
        List<String> others =
                leaders.keySet().stream()
                        .filter(nodeId -> !nodeId.equals(leader.nodeId()))
                        .toList();
        return choose(others, preferred, subject.failed())
                .map(node -> switchTo(node, subject, reasonToReplace(subject), why));
    }

    /** Returns null if the process is not known or not registered. */
    private String registeredNodeOf(Leader process) {
        return process != null && process.isRegisteredIn(state) ? process.nodeId() : null;
    }

    /** Decides whether the next Leader recovers the deliveries that have been interrupted. */
    private SwitchReason reasonToReplace(Subject subject) {
        if (!subject.isSwitching()) {
            return SwitchReason.PLANNED;
        }
        // If the former Leader is not known, nobody would notice that it is gone.
        boolean mustRecover =
                !subject.isBeingHandedOver()
                        || isFormerGone(subject)
                        || (subject.overdue() && subject.former() == null);
        return mustRecover ? SwitchReason.FAILOVER : SwitchReason.PLANNED;
    }

    private boolean isFormerGone(Subject subject) {
        return subject.former() != null && isGone(subject.former());
    }

    /**
     * If the former Leader disappears during a handover, the chosen one has to take over once more,
     * this time with the interrupted deliveries.
     */
    private Optional<Change> recoverFormer(Subject subject) {
        if (!subject.isBeingHandedOver() || !isFormerGone(subject)) {
            return Optional.empty();
        }
        return Optional.of(
                switchTo(
                        subject.leader().nodeId(),
                        subject,
                        SwitchReason.FAILOVER,
                        "the former Leader " + subject.former().nodeId() + " is gone"));
    }

    /**
     * Chooses the preferred node, otherwise the one with the fewest Leaders, and among those the
     * one with the fewest active ones. Those that have failed come last: two of them with the
     * fewest Leaders would otherwise be chosen in turns for ever.
     *
     * @param ready the nodes to choose from, sorted
     * @param preferred nullable, only chosen if it is ready and has not failed
     */
    private Optional<String> choose(
            Collection<String> ready, String preferred, Set<String> failed) {
        List<String> untried =
                ready.stream().filter(nodeId -> !failed.contains(instanceOf(nodeId))).toList();
        if (preferred != null && untried.contains(preferred)) {
            return Optional.of(preferred);
        }
        // Of those with the same number, this is the first one.
        return (untried.isEmpty() ? ready : untried)
                .stream()
                        .min(
                                Comparator.<String>comparingInt(leaders::get)
                                        .thenComparingInt(
                                                nodeId -> activeLeaders.getOrDefault(nodeId, 0)));
    }

    private String instanceOf(String nodeId) {
        return state.nodes().get(nodeId).value().instanceId();
    }

    private Change switchTo(String node, Subject subject, SwitchReason reason, String why) {
        TimeWheelRecord timeWheel = subject.timeWheel();
        if (state.hasValidLeader(timeWheel)) {
            addLeader(timeWheel.leader(), timeWheel, -1);
        }
        addLeader(node, timeWheel, 1);
        String instance = instanceOf(node);
        return new ChangeBuilder(state, metadata)
                .switchLeader(
                        subject.twId(),
                        timeWheel.withLeader(node, instance, timeWheel.epoch() + 1, reason),
                        nextAttempt(subject, node, instance),
                        reason.name().toLowerCase(Locale.ROOT) + ", " + why)
                .build();
    }

    private Switchover nextAttempt(Subject subject, String node, String instance) {
        Switchover current = progress.switchovers().get(subject.twId());
        if (current != null) {
            Set<String> failed = subject.failed();
            // If it has failed before, so have all others: each one gets another chance.
            return current.next(node, failed.contains(instance) ? Set.of() : failed);
        }
        long epoch = subject.timeWheel().epoch();
        // The first Leader of a new time wheel does not replace anybody.
        OptionalLong startedAt =
                epoch == 0 ? OptionalLong.empty() : OptionalLong.of(progress.nanoTime());
        return new Switchover(epoch + 1, node, subject.leader(), Set.of(), startedAt);
    }
}
