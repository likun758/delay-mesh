// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.cluster.ClusterModule;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.MessageService;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.router.RouterModule;
import com.delaymesh.rpc.LeaderClients;
import com.delaymesh.rpc.RpcServer;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.storage.redis.RedisStoragePlugin;
import com.delaymesh.timewheel.TimeWheelManager;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.tomcat.TomcatWebServer;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.support.GenericApplicationContext;

/** The modules of a node, put together. */
final class Node {
    private static final Logger LOG = LoggerFactory.getLogger(Node.class);
    private static final Logger DUE = LoggerFactory.getLogger(DueMessageHandler.class);

    private final ServerSettings settings;
    private final Readiness readiness;
    private final ClusterModule cluster;
    private final RouterModule router;
    private final RequestGate gate = new RequestGate();
    private GenericApplicationContext context;

    private Node(
            ServerSettings settings,
            Readiness readiness,
            ClusterModule cluster,
            RouterModule router) {
        this.settings = settings;
        this.readiness = readiness;
        this.cluster = cluster;
        this.router = router;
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
        Clock clock = Clock.systemUTC();
        DelayMeshMetrics metrics = DelayMeshMetrics.NOOP;
        String clusterName = settings.cluster().clusterName();

        StoragePlugin storage = resources.add("the storage", new RedisStoragePlugin());
        storage.init(new ServerPluginContext(clusterName, settings.redis(), clock));
        SinkPlugins sinks = resources.add("the sinks", new SinkPlugins());
        sinks.load(source, clusterName, clock);
        TimeWheelManager timeWheels =
                resources.add(
                        "the time wheels",
                        TimeWheelManager.create(
                                storage, Node::logDue, metrics, clock, settings.timeWheels()));
        ClusterModule cluster =
                resources.add(
                        "the connection to ETCD",
                        ClusterModule.create(
                                settings.cluster(),
                                settings.etcd(),
                                storage,
                                List.of(timeWheels),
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
        return new Node(settings, readiness, cluster, router);
    }

    /**
     * Until messages are delivered. They stay pending and are reported again and again, so this
     * must not be logged at a higher level.
     */
    private static boolean logDue(ScheduleEntry entry) {
        DUE.debug("Message {} is due", entry.messageId());
        return true;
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
        target.registerBean(Readiness.class, () -> readiness);
        target.registerBean(
                PortFilter.class, () -> new PortFilter(settings.managementPort(), gate));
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
                        RpcServer.create(settings.cluster().grpcPort(), router.localOperations()));
        try {
            rpc.start();
        } catch (IOException e) {
            throw new UncheckedIOException("the gRPC port cannot be opened", e);
        }
        LOG.info("Waiting until the node is registered in ETCD");
        // Added before they start, so that closing them ends the waiting.
        resources.add("the registration", cluster.membership()).start();
        resources.add("the Controller", cluster.controller()).start();
        TomcatWebServer webServer =
                (TomcatWebServer) ((ServletWebServerApplicationContext) context).getWebServer();
        resources
                .add("the business port", new BusinessPort(webServer.getTomcat(), gate))
                .start(settings.httpPort());
        if (settings.hasUnsupportedTokens()) {
            LOG.warn(
                    "{} has no effect yet: the API accepts all requests",
                    ServerSettings.API_TOKENS);
        }
    }
}
