// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

/**
 * What the Controller knows about the past. It is not stored anywhere: another Controller begins to
 * measure again, which only delays its decisions.
 *
 * <p>What concerns the connection and the missing nodes is also observed while this node is not the
 * Controller, because it may be elected right after an interruption. Not thread-safe.
 */
final class ControllerMemory {
    private final LongSupplier nanoTime;
    private final ConnectedTime time;
    private final Absences absences = new Absences();
    private final Switchovers switchovers = new Switchovers();
    private final OwnWrites ownWrites = new OwnWrites();
    private final BalancingHistory balancing = new BalancingHistory();

    /**
     * @param nanoTime like {@link System#nanoTime}
     */
    ControllerMemory(LocalIdentity identity, LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        time = new ConnectedTime(identity);
    }

    /**
     * Has to be called first in every step, also without a connection. See {@link
     * ConnectedTime#observe} for the parameters.
     */
    void observe(ClusterState state, boolean connected, long connections) {
        boolean interrupted = time.observe(state, connected, connections, nanoTime.getAsLong());
        if (interrupted) {
            absences.interrupted(time.nanos());
        }
        absences.observe(state, switchovers.formerLeaders(), time.nanos());
        ownWrites.observe(state, time.nanos());
        balancing.observe(state, time.nanos());
    }

    /** Forgets what this node has changed, which belongs to a single term. */
    void beginTerm() {
        switchovers.clear();
        ownWrites.clear();
        balancing.beginTerm(time.nanos());
    }

    /** Returns the time wheels that are running since the last call. */
    List<Switchovers.Completed> completed(ClusterState state) {
        return switchovers.observe(state, time.nanos(), nanoTime.getAsLong());
    }

    /** Returns what matters for the next decisions about a state that has been observed. */
    Progress progress(ClusterState state) {
        long now = time.nanos();
        return new Progress(
                switchovers.current(),
                switchovers.overdue(now),
                switchovers.unseen(state),
                absences.awaited(now),
                nanoTime.getAsLong());
    }

    /** Returns what limits the distribution for a state that has been observed. */
    Pace pace(ClusterState state) {
        long now = time.nanos();
        Map<String, Long> moves = new HashMap<>();
        balancing.lastMoves(state).forEach((twId, at) -> moves.put(twId, toMillis(at)));
        return new Pace(
                !absences.awaited(now).isEmpty(),
                ownWrites.unseen(),
                toMillis(now),
                toMillis(balancing.stableSince(now)),
                moves);
    }

    private static long toMillis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    /** Returns the keys that have been written, but whose result the state did not show. */
    Set<String> unseen() {
        return ownWrites.unseen();
    }

    /**
     * The change has been written.
     *
     * @param state what it is based on
     */
    void written(Change change, ClusterState state) {
        remember(change, state);
        change.switchovers().forEach(switchovers::started);
    }

    /**
     * It is not known whether the change has been written.
     *
     * @param state what it is based on
     */
    void possiblyWritten(Change change, ClusterState state) {
        remember(change, state);
        change.switchovers()
                .forEach((twId, switchover) ->
                        switchovers.possiblyStarted(
                                twId, switchover, state.timeWheels().get(twId).modRevision()));
    }

    private void remember(Change change, ClusterState state) {
        ownWrites.add(change, state, time.nanos());
        balancing.add(change, state, switchovers.current(), time.nanos());
    }

    /**
     * Returns how many nanoseconds are left until something has to be decided without a change in
     * ETCD. Empty if nothing is expected.
     */
    OptionalLong untilNextDeadline() {
        long now = time.nanos();
        return Stream.of(
                        switchovers.nextDeadline(now),
                        absences.nextDeadline(now),
                        ownWrites.nextDeadline())
                .flatMapToLong(OptionalLong::stream)
                .map(deadline -> deadline - now)
                .min();
    }
}
