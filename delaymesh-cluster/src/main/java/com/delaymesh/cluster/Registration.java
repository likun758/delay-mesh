// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdValues;
import com.delaymesh.cluster.etcd.LeaseKeeper;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.NodeEndpoint;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps this node registered. Every step compares the registration in the mirror with what it
 * should be, no matter what has happened before: an expired lease, a new status or a write whose
 * result is not known.
 */
final class Registration {
    private static final Logger LOG = LoggerFactory.getLogger(Registration.class);

    private static final Duration LEASE_TTL = Duration.ofSeconds(6);
    private static final long NO_LEASE = 0;
    private static final int NO_WORKER = -1;

    private final LocalIdentity identity;
    private final NodeEndpoint endpoint;
    private final EtcdMirror mirror;
    private final StateReader reader;
    private final EtcdStore store;
    private final LeaseKeeper keeper;
    private final NameConflict conflict;
    private final long startedAt;
    private final ScheduledThreadPoolExecutor thread = ClusterThreads.pool("registration", 1);
    private final SerialTask check = new SerialTask(thread, this::check);
    private final CompletableFuture<Void> registered = new CompletableFuture<>();

    private final AtomicReference<NodeStatus> status = new AtomicReference<>(NodeStatus.STARTING);
    private volatile long leaseId = NO_LEASE;

    /** Set by the keeper, possibly before the task has stored the lease. Reset by the task. */
    private volatile boolean leaseLost;

    private volatile LocalNode localNode;

    // Only used by the task.
    private boolean waitingForName;
    private int workerId = NO_WORKER;

    /** The lease of the last registration that was certainly written. */
    private long confirmedLease = NO_LEASE;

    /**
     * @param renewals is only used for the lease
     */
    Registration(
            LocalIdentity identity,
            NodeEndpoint endpoint,
            EtcdMirror mirror,
            StateReader reader,
            EtcdStore store,
            EtcdStore renewals,
            Clock clock) {
        this.identity = identity;
        this.endpoint = endpoint;
        this.mirror = mirror;
        this.reader = reader;
        this.store = store;
        this.keeper = LeaseKeeper.create(renewals, LEASE_TTL, this::onLeaseLost);
        this.conflict = new NameConflict(clock);
        this.startedAt = clock.millis();
    }

    /** Begins to register the node. The result completes with the first registration. */
    CompletableFuture<Void> start() {
        mirror.addListener((snapshot, changedKeys, connected) -> check.request());
        return registered;
    }

    /**
     * Reports another status in the background. {@link NodeStatus#DRAINING} is final: otherwise a
     * check of the storage could make a node that is leaving a Leader again.
     */
    void updateStatus(NodeStatus value) {
        status.accumulateAndGet(
                value, (known, next) -> known == NodeStatus.DRAINING ? known : next);
        check.request();
    }

    /** Returns this node as it was registered most recently. */
    Optional<LocalNode> localNode() {
        return Optional.ofNullable(localNode);
    }

    /** Returns the current lease, which ends together with the registration, or 0. */
    long leaseId() {
        return leaseLost ? NO_LEASE : leaseId;
    }

    private void onLeaseLost() {
        leaseLost = true;
        check.request();
    }

    /** Returns false if it has to be tried again without a change in ETCD. */
    private boolean check() {
        if (!mirror.connected()) {
            // The mirror reports when it is connected again.
            conflict.pause();
            return true;
        }
        if (registered.isCompletedExceptionally()) {
            return true;
        }
        try {
            if (leaseLost) {
                leaseLost = false;
                leaseId = NO_LEASE;
            }
            if (leaseId == NO_LEASE) {
                leaseId = keeper.acquire();
            }
            return checkRegistration(reader.current());
        } catch (EtcdException e) {
            LOG.debug("Node {} is not registered yet: {}", identity.nodeId(), e.getMessage());
            return false;
        }
    }

    private boolean checkRegistration(ClusterState state) {
        Versioned<NodeRecord> current = state.nodes().get(identity.nodeId());
        if (current != null && !identity.isRegisteredIn(state)) {
            waitForName();
            return false;
        }
        waitingForName = false;
        long lease = leaseId;
        NodeRecord record =
                new NodeRecord(
                        identity.instanceId(),
                        endpoint.host(),
                        endpoint.grpcPort(),
                        startedAt,
                        status.get());
        if (current != null
                && current.value().equals(record)
                && confirmedLease == lease
                && usesWorkerId(state)) {
            return true;
        }
        if (!chooseWorkerId(state)) {
            LOG.error("Node {} is not registered: all worker IDs are used", identity.nodeId());
            return false;
        }
        return write(state, record, lease);
    }

    private void waitForName() {
        if (!registered.isDone() && conflict.lastsTooLong()) {
            registered.completeExceptionally(
                    new IllegalStateException(
                            "another node with the name " + identity.nodeId() + " is running"));
        } else if (!waitingForName) {
            waitingForName = true;
            LOG.warn("Waiting for another node with the name {} to end", identity.nodeId());
        }
    }

    /**
     * Keeps the former worker ID unless another node uses it. One with the name of this node is its
     * own: that of another process with the same name would have disappeared together with its
     * registration.
     *
     * @return false if none is free
     */
    private boolean chooseWorkerId(ClusterState state) {
        if (workerId != NO_WORKER && (state.worker(workerId) == null || usesWorkerId(state))) {
            return true;
        }
        int[] free =
                IntStream.rangeClosed(0, EtcdKeys.MAX_WORKER_ID)
                        .filter(id -> state.worker(id) == null)
                        .toArray();
        if (free.length == 0) {
            return false;
        }
        // Remembered before it is written, because the result of the write may be unknown.
        workerId = free[ThreadLocalRandom.current().nextInt(free.length)];
        return true;
    }

    private boolean usesWorkerId(ClusterState state) {
        Versioned<String> user = state.worker(workerId);
        return user != null && user.value().equals(identity.nodeId());
    }

    private boolean write(ClusterState state, NodeRecord record, long lease) {
        String nodeKey = identity.key();
        String workerKey = EtcdKeys.worker(workerId);
        List<Condition> conditions =
                List.of(
                        Versioned.unchanged(nodeKey, state.nodes().get(identity.nodeId())),
                        Versioned.unchanged(workerKey, state.worker(workerId)));
        List<Write> writes =
                List.of(
                        new Write.Put(nodeKey, record.toJson(), lease),
                        new Write.Put(workerKey, EtcdValues.ofString(identity.nodeId()), lease));
        if (!store.commit(conditions, writes)) {
            return false;
        }
        confirmedLease = lease;
        localNode = new LocalNode(endpoint, identity.instanceId(), workerId);
        LOG.info(
                "Node {} is registered as {} with worker ID {}",
                identity.nodeId(),
                record.status(),
                workerId);
        registered.complete(null);
        return true;
    }

    /** Changes nothing any more, and lets a waiting start fail. */
    void stop() {
        registered.completeExceptionally(new IllegalStateException("the membership is closed"));
        thread.shutdown();
    }

    /** Removes the registration. To be called after {@link #stop}. */
    void revoke() {
        keeper.close();
    }
}
