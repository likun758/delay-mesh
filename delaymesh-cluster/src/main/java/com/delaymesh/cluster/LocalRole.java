// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/**
 * What this node does for one time wheel. Compares the latest state with what has been taken over,
 * one step after the other: an older state can never be applied after a newer one.
 */
final class LocalRole {
    private static final Logger LOG = LoggerFactory.getLogger(LocalRole.class);

    /** No Leader has this epoch: the first one has epoch 1. */
    private static final long NONE = 0;

    /**
     * How long a time wheel that is being deleted stays open at least. A request that began before
     * may still create a message, which nobody would deliver after the time wheel was closed.
     */
    private static final Duration CLOSING_DELAY = Duration.ofSeconds(10);

    /** When to look again whether it is still used. */
    private static final Duration CLOSING_INTERVAL = Duration.ofMinutes(1);

    private final String twId;
    private final LocalIdentity identity;
    private final NodeEndpoint endpoint;
    private final StateReader reader;
    private final EtcdStore store;
    private final RoleListeners listeners;
    private final TimeWheelCloser closer;
    private final LongSupplier nanoTime;
    private final ScheduledThreadPoolExecutor pool;
    private final SerialTask check;
    private final CountDownLatch ended = new CountDownLatch(1);

    private volatile boolean closing;

    /** The epoch that could not be taken over, until it is time to try it again. */
    private final AtomicLong failedEpoch = new AtomicLong(NONE);

    // Only used by the task.
    private long heldEpoch = NONE;

    /** The last epoch that this node has tried to take over. */
    private long attemptedEpoch = NONE;

    private long confirmedRevision;

    /** When to try to close the time wheel, empty while it is not being deleted. */
    private OptionalLong closeAt = OptionalLong.empty();

    /** Requests a check at that time, or null. */
    private Future<?> closeTimer;

    /** Nobody can take it over any more. The Controller will delete it. */
    private boolean closedForever;

    LocalRole(
            String twId,
            LocalIdentity identity,
            NodeEndpoint endpoint,
            StateReader reader,
            EtcdStore store,
            RoleListeners listeners,
            TimeWheelCloser closer,
            ScheduledThreadPoolExecutor pool,
            LongSupplier nanoTime) {
        this.twId = twId;
        this.identity = identity;
        this.endpoint = endpoint;
        this.reader = reader;
        this.store = store;
        this.listeners = listeners;
        this.closer = closer;
        this.nanoTime = nanoTime;
        this.pool = pool;
        this.check = new SerialTask(pool, this::check);
    }

    /** Compares again, because something may have changed. */
    void request() {
        check.request();
    }

    /** Returns whether this process is the Leader according to a record. */
    static boolean isLedBy(LocalIdentity identity, TimeWheelRecord timeWheel) {
        return identity.nodeId().equals(timeWheel.leader())
                && identity.instanceId().equals(timeWheel.leaderInstance());
    }

    private boolean check() {
        if (closing) {
            release("closing", NONE);
            ended.countDown();
            return true;
        }
        if (closedForever) {
            return true;
        }
        ClusterState state = reader.current();
        Versioned<TimeWheelRecord> assigned = assignedIn(state);
        if (assigned == null) {
            closeAt = OptionalLong.empty();
            release("another Leader", state.term());
            return true;
        }
        long epoch = assigned.value().epoch();
        if (epoch == failedEpoch.get()) {
            return true;
        }
        if (epoch > heldEpoch && !takeOver(assigned.value(), state.term())) {
            return true;
        }
        boolean confirmed = confirm();
        closeIfDeleted(assigned.value(), state.term());
        return confirmed;
    }

    /** Closes the time wheel forever once it is being deleted and has not been used for a while. */
    private void closeIfDeleted(TimeWheelRecord timeWheel, long term) {
        if (timeWheel.lifecycle() != TimeWheelLifecycle.DELETING) {
            closeAt = OptionalLong.empty();
            return;
        }
        long now = nanoTime.getAsLong();
        if (closeAt.isEmpty()) {
            closeAt = OptionalLong.of(now + CLOSING_DELAY.toNanos());
        } else if (now - closeAt.getAsLong() >= 0) {
            if (tryToClose()) {
                closedForever = true;
                release("closed forever", term);
                return;
            }
            closeAt = OptionalLong.of(nanoTime.getAsLong() + CLOSING_INTERVAL.toNanos());
        }
        if (closeTimer != null) {
            closeTimer.cancel(false);
        }
        long left = Math.max(0, closeAt.getAsLong() - nanoTime.getAsLong());
        closeTimer = pool.schedule(check::request, left, TimeUnit.NANOSECONDS);
    }

    private boolean tryToClose() {
        try {
            return closer.closeIfUnused(twId, heldEpoch);
        } catch (RuntimeException e) {
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log("Time wheel {}: not known to be closed, tried again later", twId, e);
            return false;
        }
    }

    /** Returns the record if this process is the Leader, otherwise null. */
    private Versioned<TimeWheelRecord> assignedIn(ClusterState state) {
        Versioned<TimeWheelRecord> timeWheel = state.timeWheels().get(twId);
        return timeWheel != null && isLedBy(identity, timeWheel.value()) ? timeWheel : null;
    }

    private void release(String reason, long term) {
        if (heldEpoch == NONE) {
            return;
        }
        LOG.info(
                "Time wheel {}: no longer the Leader in epoch {}, reason: {}, term {}",
                twId,
                heldEpoch,
                reason,
                term);
        listeners.lost(twId, heldEpoch);
        heldEpoch = NONE;
    }

    private boolean takeOver(TimeWheelRecord timeWheel, long term) {
        long epoch = timeWheel.epoch();
        // The attempts are repeated every second, as long as the storage does not work.
        LOG.atLevel(epoch == attemptedEpoch ? Level.DEBUG : Level.INFO)
                .log(
                        "Time wheel {}: becoming the Leader in epoch {}, reason: {}, term {}",
                        twId,
                        epoch,
                        timeWheel.switchReason(),
                        term);
        attemptedEpoch = epoch;
        Leadership leadership = new Leadership(twId, endpoint, epoch, timeWheel.lifecycle());
        if (listeners.acquired(leadership, timeWheel.switchReason())) {
            heldEpoch = epoch;
            return true;
        }
        // The listeners have also given up an earlier epoch.
        heldEpoch = NONE;
        if (isClosed()) {
            LOG.info("Time wheel {}: closed forever, so nobody takes it over", twId);
            closedForever = true;
            return false;
        }
        failedEpoch.set(epoch);
        pool.schedule(
                () -> tryAgain(epoch), SerialTask.RETRY_DELAY.toMillis(), TimeUnit.MILLISECONDS);
        return false;
    }

    /** Returns false if it is not known, because then the takeover has to be tried again anyway. */
    private boolean isClosed() {
        try {
            return closer.isClosed(twId);
        } catch (RuntimeException e) {
            LOG.debug("Time wheel {}: not known whether it is closed", twId, e);
            return false;
        }
    }

    private void tryAgain(long epoch) {
        // Meanwhile a later epoch may have failed, which has a pause of its own.
        failedEpoch.compareAndSet(epoch, NONE);
        check.request();
    }

    /** Reports that the time wheel is running. Returns false if it has to be tried again. */
    private boolean confirm() {
        // Taking over may have lasted a while.
        ClusterState state = reader.current();
        Versioned<TimeWheelRecord> current = assignedIn(state);
        if (closing
                || current == null
                || current.value().epoch() != heldEpoch
                || current.value().status() == TimeWheelStatus.RUNNING
                || current.modRevision() == confirmedRevision) {
            return true;
        }
        String key = EtcdKeys.timeWheel(twId);
        try {
            boolean written =
                    store.commit(
                            List.of(Versioned.unchanged(key, current)),
                            List.of(new Write.Put(key, current.value().running().toJson(), 0)));
            if (written) {
                confirmedRevision = current.modRevision();
                LOG.info(
                        "Time wheel {}: running in epoch {}, reason: {}, term {}",
                        twId,
                        heldEpoch,
                        current.value().switchReason(),
                        state.term());
            }
            return written;
        } catch (EtcdException e) {
            LOG.debug("Time wheel {}: not reported as running: {}", twId, e.getMessage());
            return false;
        }
    }

    /** Gives up the time wheel after the running step. */
    void close() {
        closing = true;
        check.request();
    }

    /** Returns whether everything has ended in time. */
    boolean awaitEnd(Duration limit) throws InterruptedException {
        return ended.await(limit.toNanos(), TimeUnit.NANOSECONDS);
    }
}
