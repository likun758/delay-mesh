// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.api.AccessTokens;
import com.delaymesh.api.ApiAccess;
import com.delaymesh.cluster.ClusterMembership;
import com.delaymesh.cluster.ClusterModule;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.common.AdminService;
import com.delaymesh.common.ClusterAdmin;
import com.delaymesh.common.MessageService;
import com.delaymesh.delivery.DeliveryEngine;
import com.delaymesh.delivery.RetryPolicy;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.DependencyObserver;
import com.delaymesh.router.RouterModule;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.RpcServer;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.storage.redis.RedisStoragePlugin;
import com.delaymesh.timewheel.TimeWheelManager;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.tomcat.TomcatWebServer;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.support.GenericApplicationContext;

/** The modules of a node, put together. */
final class Node {
    private static final Logger LOG = LoggerFactory.getLogger(Node.class);

    /** Leaves enough time for the running deliveries within the 60 seconds of Kubernetes. */
    private static final Duration HANDOVER_TIMEOUT = Duration.ofSeconds(15);

    private final ServerSettings settings;
    private final NodeMetrics metrics;
    private final Readiness readiness;
    private final DeliveryEngine delivery;
    private final ClusterModule cluster;
    private final RouterModule router;
    private final Clock clock;
    private final RequestGate gate = new RequestGate();
    private GenericApplicationContext context;

    private Node(
            ServerSettings settings,
            NodeMetrics metrics,
            Readiness readiness,
            DeliveryEngine delivery,
            ClusterModule cluster,
            RouterModule router,
            Clock clock) {
        this.settings = settings;
        this.metrics = metrics;
        this.readiness = readiness;
        this.delivery = delivery;
        this.cluster = cluster;
        this.router = router;
        this.clock = clock;
    }

    /**
     * Creates the modules and begins to observe the storage. Neither Redis nor ETCD have to be
     * available.
     *
     * @param resources closes what this creates, also if it fails halfway
     */
    static Node create(
            ServerSettings settings,
            SettingsSource source,
            Readiness readiness,
            Resources resources) {
        // Before a port is open, and before the node waits for others.
        warnIfOpen(settings.access().business(), "The business API", ServerSettings.API_TOKENS);
        warnIfOpen(settings.access().admin(), "The admin API", ServerSettings.ADMIN_TOKENS);
        Clock clock = Clock.systemUTC();
        // First, because the modules use it from their creation until they are closed.
        Tracing tracing =
                resources.add("the export of traces", Tracing.start(settings.telemetry()));
        NodeMetrics nodeMetrics =
                resources.add(
                        "the metrics",
                        new NodeMetrics(settings.telemetry().metricsEnabled(), tracing));
        String clusterName = settings.cluster().clusterName();
        StoragePlugin redis = resources.add("the storage", new RedisStoragePlugin());
        redis.init(new ServerPluginContext(clusterName, settings.redis(), clock));
        SinkPlugins sinks = resources.add("the sinks", new SinkPlugins());
        sinks.load(source, clusterName, clock);
        DelayMeshMetrics metrics =
                new InstalledSinkTypes(nodeMetrics.modules(), sinks::isInstalled);
        DependencyObserver observer =
                new DependencyObserver(
                        redis.type(),
                        Node::isFailureOfStorage,
                        StaleEpochException.class::isInstance,
                        metrics);
        StoragePlugin observed =
                observer.observe(
                        StoragePlugin.class, redis, Set.of("type", "init", "close", "queries"));
        MessageQueries queries =
                observer.observe(MessageQueries.class, redis.queries().orElseThrow(), Set.of());
        ListIndexRepair indexRepair =
                resources.add(
                        "the repair of the list", new ListIndexRepair(observed, queries, clock));
        indexRepair.start();
        ListIndexQueue indexQueue =
                resources.add(
                        "the index of the list", new ListIndexQueue(queries, indexRepair::missing));
        indexQueue.start();
        StoragePlugin storage = IndexedStorage.of(observed, queries, indexQueue::offer);
        // The time wheels and the delivery need each other. No message is due before this node has
        // become a Leader, which is long after both have been created.
        AtomicReference<DeliveryEngine> handler = new AtomicReference<>();
        TimeWheelManager timeWheels =
                resources.add(
                        "the time wheels",
                        TimeWheelManager.create(
                                storage,
                                entry -> handler.get().onDue(entry),
                                metrics,
                                clock,
                                settings.timeWheels()));
        DeliveryEngine delivery =
                resources.add(
                        "the delivery",
                        DeliveryEngine.create(
                                storage,
                                sinks,
                                timeWheels,
                                RetryPolicy.standard(new Random()),
                                metrics,
                                clock,
                                settings.delivery()));
        handler.set(delivery);
        ClusterModule cluster =
                resources.add(
                        "the connection to ETCD",
                        ClusterModule.create(
                                settings.cluster(),
                                settings.etcd(),
                                storage,
                                List.of(timeWheels, delivery, indexRepair),
                                metrics,
                                clock));
        LeaderClients clients =
                resources.add("the connections to other nodes", LeaderClients.create());
        RouterModule router =
                resources.add(
                        "the router",
                        RouterModule.create(
                                storage,
                                sinks,
                                cluster.view(),
                                timeWheels,
                                clients,
                                metrics,
                                clock));
        readiness.setRing(cluster.view()::ring);
        resources
                .add("the storage monitor", new StorageMonitor(storage))
                .start(available -> reportStorage(available, readiness, cluster));
        return new Node(settings, nodeMetrics, readiness, delivery, cluster, router, clock);
    }

    /** That the epoch of a write is over is an answer of the storage. */
    private static boolean isFailureOfStorage(Throwable e) {
        return e instanceof StorageException && !(e instanceof StaleEpochException);
    }

    /**
     * An empty hash ring is not considered for the status: the first time wheels are only created
     * when there is a node that is ready.
     */
    private static void reportStorage(
            boolean available, Readiness readiness, ClusterModule cluster) {
        readiness.setStorageAvailable(available);
        cluster.membership().updateStatus(available ? NodeStatus.READY : NodeStatus.NOT_READY);
    }

    /** Makes everything that the HTTP endpoints need available to them. */
    void register(GenericApplicationContext target) {
        context = target;
        target.registerBean(Node.class, () -> this);
        target.registerBean(MessageService.class, router::messageService);
        target.registerBean(AdminService.class, () -> router.adminService(cluster.admin()));
        target.registerBean(ApiAccess.class, settings::access);
        target.registerBean(Clock.class, () -> clock);
        target.registerBean(Readiness.class, () -> readiness);
        target.registerBean(NodeMetrics.class, () -> metrics);
        target.registerBean(
                RequestObserver.class,
                () -> new RequestObserver(settings.managementPort(), metrics));
        target.registerBean(
                PortFilter.class, () -> new PortFilter(settings.managementPort(), gate));
    }

    ClusterAdmin admin() {
        return cluster.admin();
    }

    /**
     * Joins the cluster and opens the ports for other nodes and for clients. Waits as long as ETCD
     * is not available.
     *
     * @throws RuntimeException if a step fails, or if the resources are closed meanwhile
     */
    void join(Resources resources) {
        RpcServer rpc =
                resources.add(
                        "the port for other nodes",
                        RpcServer.create(
                                settings.cluster().grpcPort(),
                                router.localOperations(),
                                cluster.admin()));
        try {
            rpc.start();
        } catch (IOException e) {
            throw new UncheckedIOException("the gRPC port cannot be opened", e);
        }
        LOG.info("Waiting until the node is registered in ETCD");
        // Added before they start, so that closing them ends the waiting.
        ClusterMembership membership = resources.add("the registration", cluster.membership());
        // Once more, so that it is closed before the registration ends: another node would deliver
        // the messages again whose delivery is still running here. Closing it twice has no effect.
        resources.add("the running deliveries", delivery);
        membership.start();
        // From now on, this node may lead time wheels, even if the start does not get any further.
        Handover handover =
                resources.add("the handover of the time wheels", new Handover(membership));
        resources.add("the Controller", cluster.controller()).start();
        TomcatWebServer webServer =
                (TomcatWebServer) ((ServletWebServerApplicationContext) context).getWebServer();
        resources
                .add("the business port", new BusinessPort(webServer.getTomcat(), gate))
                .start(settings.httpPort());
        // Once more, so that it is closed first: this node keeps working until its time wheels run
        // on others. The first closing counts.
        resources.add("the handover of the time wheels", handover);
    }

    private static void warnIfOpen(AccessTokens tokens, String api, String setting) {
        if (!tokens.areRequired()) {
            LOG.warn("{} accepts all requests, because {} is not set", api, setting);
        }
    }

    /** Hands over the time wheels when it is closed for the first time. */
    private static final class Handover implements AutoCloseable {
        private final ClusterMembership membership;

        /** Guarded by this. */
        private boolean done;

        Handover(ClusterMembership membership) {
            this.membership = membership;
        }

        /** Another caller also waits until it has ended, but does not begin to wait again. */
        @Override
        public synchronized void close() {
            if (done) {
                return;
            }
            done = true;
            long start = System.nanoTime();
            try {
                boolean complete = membership.drain(HANDOVER_TIMEOUT);
                LOG.info(
                        "The time wheels {} handed over, after {} ms",
                        complete ? "are" : "are not all",
                        Duration.ofNanos(System.nanoTime() - start).toMillis());
            } catch (InterruptedException e) {
                LOG.warn("Interrupted while the time wheels were handed over");
                Thread.currentThread().interrupt();
            }
        }
    }
}
