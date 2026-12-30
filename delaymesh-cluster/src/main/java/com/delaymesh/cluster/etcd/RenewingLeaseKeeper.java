// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster.etcd;

import java.time.Duration;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Renews a lease at a fixed rate, no matter how long a renewal takes. */
final class RenewingLeaseKeeper implements LeaseKeeper {
    private static final Logger LOG = LoggerFactory.getLogger(RenewingLeaseKeeper.class);

    private enum State {
        IDLE,
        ACQUIRING,
        HOLDING,
        CLOSED
    }

    private final EtcdStore store;
    private final Duration ttl;
    private final Runnable onLost;

    /** Has a single thread, which also calls {@code onLost}. */
    private final ScheduledThreadPoolExecutor renewals;

    /** The only thread of the executor. Its tasks do not throw, so it is never replaced. */
    private volatile Thread thread;

    // Guarded by this. No I/O happens inside of the lock.
    private State state = State.IDLE;
    private long leaseId;
    private Future<?> renewal;

    RenewingLeaseKeeper(EtcdStore store, Duration ttl, Runnable onLost) {
        if (ttl.compareTo(EtcdLimits.RENEWAL_INTERVAL) <= 0) {
            throw new IllegalArgumentException(
                    "a lease must last longer than " + EtcdLimits.RENEWAL_INTERVAL);
        }
        this.store = store;
        this.ttl = ttl;
        this.onLost = onLost;
        this.renewals =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            thread = EtcdThreads.factory("lease").newThread(task);
                            return thread;
                        });
        renewals.setRemoveOnCancelPolicy(true);
    }

    @Override
    public long acquire() {
        synchronized (this) {
            requireOpen();
            if (state != State.IDLE) {
                throw new IllegalStateException("there is a lease already");
            }
            state = State.ACQUIRING;
        }
        long granted;
        try {
            granted = store.grantLease(ttl);
        } catch (RuntimeException | Error e) {
            synchronized (this) {
                if (state == State.ACQUIRING) {
                    state = State.IDLE;
                }
            }
            throw e;
        }
        if (!hold(granted)) {
            revoke(granted);
            throw new IllegalStateException("the keeper is closed");
        }
        return granted;
    }

    private void requireOpen() {
        if (state == State.CLOSED) {
            throw new IllegalStateException("the keeper is closed");
        }
    }

    /** Returns false if the keeper has been closed meanwhile. */
    private synchronized boolean hold(long granted) {
        if (state == State.CLOSED) {
            return false;
        }
        state = State.HOLDING;
        leaseId = granted;
        long interval = EtcdLimits.RENEWAL_INTERVAL.toMillis();
        renewal =
                renewals.scheduleAtFixedRate(
                        () -> renew(granted), interval, interval, TimeUnit.MILLISECONDS);
        return true;
    }

    private void renew(long id) {
        try {
            if (store.keepAlive(id)) {
                return;
            }
        } catch (EtcdException e) {
            // The lease may still exist, so the next renewal may succeed.
            LOG.debug("The lease was not renewed: {}", e.getMessage());
            return;
        } catch (Throwable e) {
            // The executor would silently drop all further renewals.
            LOG.error("Renewing the lease has failed", e);
            return;
        }
        if (release()) {
            LOG.warn("The lease does not exist any more");
            try {
                onLost.run();
            } catch (Throwable e) {
                LOG.error("The owner of the lease has failed to handle its loss", e);
            }
        }
    }

    /** Forgets a lease that does not exist. Returns false if the keeper has been closed. */
    private synchronized boolean release() {
        if (state != State.HOLDING) {
            return false;
        }
        state = State.IDLE;
        renewal.cancel(false);
        return true;
    }

    @Override
    public void close() {
        Closing closing = new Closing();
        boolean holding;
        long id;
        synchronized (this) {
            holding = state == State.HOLDING;
            id = leaseId;
            state = State.CLOSED;
        }
        // Drops the next renewals, but does not interrupt what is running.
        renewals.shutdown();
        if (holding) {
            revoke(id);
        }
        Thread running = thread;
        if (running != null) {
            closing.awaitEnd(running);
        }
    }

    private void revoke(long id) {
        try {
            store.revoke(id);
        } catch (EtcdException | IllegalStateException e) {
            LOG.debug("The lease was not revoked and will expire: {}", e.getMessage());
        }
    }
}
