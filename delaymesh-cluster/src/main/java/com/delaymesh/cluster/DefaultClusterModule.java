// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.ClusterView;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.DependencyObserver;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.util.List;
import java.util.Set;
import java.util.function.LongSupplier;

/** Puts the objects of this module together, and closes them in the right order. */
final class DefaultClusterModule implements ClusterModule {
    private final EtcdStore store;
    private final EtcdStore renewals;
    private final ClusterView view;
    private final ClusterMembership membership;
    private final ClusterController controller;
    private final ClusterAdmin admin;
    private final DelayMeshMetrics.Registration connected;

    /** Guarded by this. */
    private boolean closed;

    /**
     * @param store for the mirror and all transactions
     * @param renewals only for the lease. Both are closed by {@link #close}
     */
    DefaultClusterModule(
            ClusterConfig config,
            EtcdStore store,
            EtcdStore renewals,
            StoragePlugin storage,
            List<LeadershipListener> listeners,
            DelayMeshMetrics metrics,
            Clock clock) {
        this(config, store, renewals, storage, listeners, metrics, clock, System::nanoTime);
    }

    /**
     * @param nanoTime measures how long something takes, like {@link System#nanoTime}
     */
    DefaultClusterModule(
            ClusterConfig config,
            EtcdStore store,
            EtcdStore renewals,
            StoragePlugin storage,
            List<LeadershipListener> listeners,
            DelayMeshMetrics metrics,
            Clock clock,
            LongSupplier nanoTime) {
        this.store = store;
        this.renewals = renewals;
        LocalIdentity identity = LocalIdentity.create(config.nodeId());
        NodeEndpoint endpoint =
                new NodeEndpoint(config.nodeId(), config.advertisedHost(), config.grpcPort());
        EtcdMirror mirror = EtcdMirror.create(store);
        StateReader reader = new StateReader(mirror);
        Registration registration =
                new Registration(identity, endpoint, mirror, reader, store, renewals, clock);
        LocalRoles roles =
                new LocalRoles(
                        identity,
                        endpoint,
                        reader,
                        store,
                        listeners,
                        new TimeWheelCloser(storage, clock),
                        nanoTime);
        view = new MirroredClusterView(reader, registration::localNode);
        Handover handover = new Handover(identity, mirror, reader, nanoTime);
        membership = new DefaultClusterMembership(mirror, registration, roles, handover);
        DefaultClusterController elected =
                new DefaultClusterController(
                        identity,
                        registration,
                        mirror,
                        reader,
                        store,
                        storage,
                        config.timeWheelsPerNode(),
                        metrics,
                        clock,
                        nanoTime);
        controller = elected;
        admin = new DefaultClusterAdmin(mirror, reader, elected, clock);
        connected =
                metrics.gauge(
                        DelayMeshMetrics.Gauge.ETCD_CONNECTED,
                        "",
                        () -> mirror.connected() ? 1 : 0);
    }

    /** Uses two connections to ETCD, which are not established yet. */
    static ClusterModule connect(
            ClusterConfig config,
            EtcdConfig etcd,
            StoragePlugin storage,
            List<LeadershipListener> listeners,
            DelayMeshMetrics metrics,
            Clock clock) {
        config.requireValid();
        // One for both, because they are connected to the same ETCD.
        DependencyObserver observer =
                new DependencyObserver(
                        "etcd",
                        DependencyFailures::isOfEtcd,
                        DependencyFailures::isAnswerOfEtcd,
                        metrics);
        return new DefaultClusterModule(
                config,
                connect(etcd, config.clusterName(), observer),
                connect(etcd, config.clusterName(), observer),
                storage,
                listeners,
                metrics,
                clock);
    }

    private static EtcdStore connect(
            EtcdConfig etcd, String clusterName, DependencyObserver observer) {
        // A watch lasts as long as the connection, so it is no request.
        return observer.observe(
                EtcdStore.class, EtcdStore.create(etcd, clusterName), Set.of("watch", "close"));
    }

    @Override
    public ClusterView view() {
        return view;
    }

    @Override
    public ClusterMembership membership() {
        return membership;
    }

    @Override
    public ClusterController controller() {
        return controller;
    }

    @Override
    public ClusterAdmin admin() {
        return admin;
    }

    /** A second call waits for the first one, which still uses the connections. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            controller.close();
        } finally {
            closeMembership();
        }
    }

    private void closeMembership() {
        try {
            membership.close();
        } finally {
            closeConnections();
        }
    }

    private void closeConnections() {
        try {
            store.close();
        } finally {
            try {
                renewals.close();
            } finally {
                connected.close();
            }
        }
    }
}
