// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Waits until other nodes run the time wheels of this node, which reports in between that it is
 * leaving. The Controller does the work, this only watches the mirror. Thread-safe.
 */
final class Handover {
    /** A connection that is restored earlier is no reason to give up. */
    private static final long MAX_INTERRUPTION = Duration.ofSeconds(3).toNanos();

    private final LocalIdentity identity;
    private final EtcdMirror mirror;
    private final StateReader reader;
    private final LongSupplier nanoTime;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition updated = lock.newCondition();

    // Guarded by the lock.
    private boolean started;
    private boolean leaving;
    private boolean closed;
    private boolean connected;
    private long connections;
    private long disconnectedAt;

    /** The time wheels that this node led when it began to leave, or at any time after. */
    private final Set<String> timeWheels = new HashSet<>();

    /**
     * @param nanoTime like {@link System#nanoTime}
     */
    Handover(LocalIdentity identity, EtcdMirror mirror, StateReader reader, LongSupplier nanoTime) {
        this.identity = identity;
        this.mirror = mirror;
        this.reader = reader;
        this.nanoTime = nanoTime;
    }

    /** Follows the connection from now on, so that it is known how long it has been lost. */
    void start() {
        lock.lock();
        try {
            started = true;
            disconnectedAt = nanoTime.getAsLong();
        } finally {
            lock.unlock();
        }
        mirror.addListener((snapshot, changedKeys, connectedNow) -> onUpdate(connectedNow));
    }

    private void onUpdate(boolean connectedNow) {
        lock.lock();
        try {
            long connectionsNow = mirror.connections();
            // The number also tells about a connection that did not last until this call.
            if (!connectedNow && (connected || connectionsNow != connections)) {
                disconnectedAt = nanoTime.getAsLong();
            }
            connected = connectedNow;
            connections = connectionsNow;
            if (leaving) {
                addTimeWheels(reader.current());
            }
            updated.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * To be called before this node reports that it is leaving. The others may take over so fast
     * that {@link #await} would not see any more what this node has led.
     */
    void begin() {
        lock.lock();
        try {
            leaving = true;
            addTimeWheels(reader.current());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Waits for the other nodes, after {@link #begin}.
     *
     * @return whether they run all time wheels. False if there is no other node that is ready,
     *     without a connection for 3 seconds, at the end of the time, and before the start
     */
    boolean await(Duration timeout) throws InterruptedException {
        long start = nanoTime.getAsLong();
        lock.lockInterruptibly();
        try {
            while (true) {
                ClusterState state = reader.current();
                addTimeWheels(state);
                if (isComplete(state)) {
                    return true;
                }
                long now = nanoTime.getAsLong();
                long left = timeout.toNanos() - (now - start);
                if (!connected) {
                    left = Math.min(left, MAX_INTERRUPTION - (now - disconnectedAt));
                }
                if (!started || closed || left <= 0 || !hasOtherReadyNode(state)) {
                    return false;
                }
                updated.await(left, TimeUnit.NANOSECONDS);
            }
        } finally {
            lock.unlock();
        }
    }

    private void addTimeWheels(ClusterState state) {
        state.timeWheels()
                .forEach((twId, known) -> {
                    if (LocalRole.isLedBy(identity, known.value())) {
                        timeWheels.add(twId);
                    }
                });
    }

    /**
     * It is not enough that this node leads nothing any more: if its registration ended before the
     * new Leaders are running, the Controller would take it for a failure.
     */
    private boolean isComplete(ClusterState state) {
        return isLeaving(state) && timeWheels.stream().allMatch(twId -> isTakenOver(state, twId));
    }

    /** Before the others can see it, this node may still get time wheels. */
    private boolean isLeaving(ClusterState state) {
        return identity.isRegisteredIn(state)
                && state.nodes().get(identity.nodeId()).value().status() == NodeStatus.DRAINING;
    }

    private boolean isTakenOver(ClusterState state, String twId) {
        Versioned<TimeWheelRecord> known = state.timeWheels().get(twId);
        // One that does not exist any more needs no Leader.
        return known == null
                || (known.value().status() == TimeWheelStatus.RUNNING
                        && !LocalRole.isLedBy(identity, known.value()));
    }

    private boolean hasOtherReadyNode(ClusterState state) {
        return state.readyNodes().stream().anyMatch(id -> !id.equals(identity.nodeId()));
    }

    /** Ends the waiting. */
    void close() {
        lock.lock();
        try {
            closed = true;
            updated.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
