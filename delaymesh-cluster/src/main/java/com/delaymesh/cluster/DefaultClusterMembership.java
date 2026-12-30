// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.NodeStatus;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Starts and closes what belongs to the membership, in the right order. */
final class DefaultClusterMembership implements ClusterMembership {
    private final EtcdMirror mirror;
    private final Registration registration;
    private final LocalRoles roles;
    private final Handover handover;
    private final AtomicBoolean started = new AtomicBoolean();

    /** Guarded by this. */
    private boolean closed;

    /**
     * @param mirror is started and closed together with the membership
     */
    DefaultClusterMembership(
            EtcdMirror mirror, Registration registration, LocalRoles roles, Handover handover) {
        this.mirror = mirror;
        this.registration = registration;
        this.roles = roles;
        this.handover = handover;
    }

    @Override
    public void start() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("the membership has been started already");
        }
        mirror.start();
        try {
            registration.start().get();
        } catch (ExecutionException e) {
            throw new IllegalStateException(e.getCause().getMessage(), e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while this node was registering", e);
        }
        // No time wheel can belong to this process before.
        roles.start(mirror);
        handover.start();
    }

    @Override
    public void updateStatus(NodeStatus status) {
        registration.updateStatus(Objects.requireNonNull(status, "status"));
    }

    @Override
    public boolean drain(Duration timeout) throws InterruptedException {
        handover.begin();
        registration.updateStatus(NodeStatus.DRAINING);
        return handover.await(timeout);
    }

    @Override
    public boolean connected() {
        return mirror.connected();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        handover.close();
        registration.stop();
        // Before the registration ends: until then, no other node takes over.
        roles.close();
        registration.revoke();
        mirror.close();
    }
}
