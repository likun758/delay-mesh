// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.NodeEndpoint;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The time wheels that this node leads or has led. They are independent of each other.
 *
 * <p>Only the records of the time wheels count. Neither a lost connection nor an expired
 * registration changes a role.
 */
final class LocalRoles {
    private static final Logger LOG = LoggerFactory.getLogger(LocalRoles.class);

    /** How many time wheels can be taken over at the same time. */
    private static final int THREADS = 16;

    /** For all time wheels together. */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    private final LocalIdentity identity;
    private final NodeEndpoint endpoint;
    private final StateReader reader;
    private final EtcdStore store;
    private final RoleListeners listeners;
    private final TimeWheelCloser closer;
    private final LongSupplier nanoTime;
    private final ScheduledThreadPoolExecutor pool = ClusterThreads.pool("role", THREADS);

    // Guarded by this.
    private final Map<String, LocalRole> roles = new HashMap<>();
    private boolean closed;

    /**
     * @param nanoTime like {@link System#nanoTime}
     */
    LocalRoles(
            LocalIdentity identity,
            NodeEndpoint endpoint,
            StateReader reader,
            EtcdStore store,
            List<LeadershipListener> listeners,
            TimeWheelCloser closer,
            LongSupplier nanoTime) {
        this.identity = identity;
        this.endpoint = endpoint;
        this.reader = reader;
        this.store = store;
        this.listeners = new RoleListeners(listeners);
        this.closer = closer;
        this.nanoTime = nanoTime;
    }

    /** Follows all changes from now on. */
    void start(EtcdMirror mirror) {
        mirror.addListener((snapshot, changedKeys, connected) -> onChanges(changedKeys));
    }

    private synchronized void onChanges(Set<String> changedKeys) {
        if (closed) {
            return;
        }
        ClusterState state = reader.current();
        for (String key : changedKeys) {
            EtcdKeys.timeWheelOf(key).ifPresent(twId -> onChange(state, twId));
        }
    }

    private void onChange(ClusterState state, String twId) {
        Versioned<TimeWheelRecord> timeWheel = state.timeWheels().get(twId);
        if (timeWheel != null && LocalRole.isLedBy(identity, timeWheel.value())) {
            roles.computeIfAbsent(twId, this::createRole);
        }
        LocalRole role = roles.get(twId);
        if (role != null) {
            role.request();
        }
    }

    private LocalRole createRole(String twId) {
        return new LocalRole(
                twId, identity, endpoint, reader, store, listeners, closer, pool, nanoTime);
    }

    /** Gives up all time wheels, and waits until the listeners have been told. */
    void close() {
        Map<String, LocalRole> remaining;
        synchronized (this) {
            closed = true;
            remaining = Map.copyOf(roles);
        }
        long end = System.nanoTime() + CLOSE_TIMEOUT.toNanos();
        remaining.values().forEach(LocalRole::close);
        List<String> unfinished = new ArrayList<>();
        try {
            for (Map.Entry<String, LocalRole> role : remaining.entrySet()) {
                Duration left = Duration.ofNanos(end - System.nanoTime());
                if (!role.getValue().awaitEnd(left)) {
                    unfinished.add(role.getKey());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("Interrupted while the time wheels were stopping");
        }
        listeners.stop();
        pool.shutdownNow();
        if (!unfinished.isEmpty()) {
            LOG.error("Closing, although these time wheels have not stopped: {}", unfinished);
        }
    }
}
