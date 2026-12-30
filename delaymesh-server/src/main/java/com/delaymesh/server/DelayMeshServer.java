// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.common.ClusterAdmin;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.env.ConfigurableEnvironment;

/**
 * A node of DelayMesh.
 *
 * <p>Several nodes with different ports can run in one process.
 */
public final class DelayMeshServer implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(DelayMeshServer.class);

    /** Everything that has been started. The management port is the first, and closed at last. */
    private final Resources resources = new Resources();

    private final Readiness readiness = new Readiness();
    private final Map<String, String> settings;

    /** Null until the start is complete. */
    private volatile ClusterAdmin admin;

    private DelayMeshServer(Map<String, String> settings) {
        this.settings = Map.copyOf(settings);
    }

    /**
     * Starts a node with the settings in the environment and in {@code application.yml}, and stops
     * it on SIGTERM. If the start fails, the process ends by itself with the status 1.
     */
    public static void main(String[] args) {
        // Otherwise, the JVM would write them to the console, and not in the format of the log. The
        // exception of a start that has failed is one of them.
        Thread.setDefaultUncaughtExceptionHandler(
                (thread, e) -> LOG.error("Thread {} has failed", thread.getName(), e));
        DelayMeshServer server = create(Map.of());
        // Already now, because the start waits as long as ETCD is not available.
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "dm-server-stop"));
        try {
            server.run();
        } catch (RuntimeException e) {
            if (!server.readiness.isShuttingDown()) {
                throw e;
            }
            LOG.info("Stopped during the start");
        }
    }

    /**
     * Starts a node. Returns when it accepts requests, and waits as long as ETCD is not available.
     *
     * @param settings take precedence over the environment and {@code application.yml}
     * @throws RuntimeException if the start fails. Nothing remains open then
     */
    public static DelayMeshServer start(Map<String, String> settings) {
        DelayMeshServer server = create(settings);
        server.run();
        return server;
    }

    /** Creates a node that can be closed while {@link #run} starts it. */
    static DelayMeshServer create(Map<String, String> settings) {
        return new DelayMeshServer(settings);
    }

    /** Starts the node, see {@link #start}. Must be called only once. */
    void run() {
        Node node;
        try {
            SpringApplication application = new SpringApplication(ServerConfiguration.class);
            // The order in which a node stops matters, see close().
            application.setRegisterShutdownHook(false);
            application.addInitializers(this::initialize);
            // Starts the management port as its last step.
            node = application.run().getBean(Node.class);
            node.join(resources);
        } catch (RuntimeException | Error e) {
            // Not a shutdown that somebody has asked for, so the readiness is left alone.
            resources.close();
            throw e;
        }
        admin = node.admin();
        readiness.setJoined();
        LOG.info("The node accepts requests");
    }

    /**
     * Returns what administrators can see and change in the cluster.
     *
     * @throws IllegalStateException if the start is not complete
     */
    public ClusterAdmin admin() {
        ClusterAdmin current = admin;
        if (current == null) {
            throw new IllegalStateException("the node has not been started");
        }
        return current;
    }

    /** Creates everything that does not need a port. */
    private void initialize(ConfigurableApplicationContext context) {
        resources.add("the management port", context);
        QuietLoggers.install();
        ConfigurableEnvironment environment = context.getEnvironment();
        SettingsSource source = SettingsSource.of(environment, settings);
        ServerSettings server = ServerSettings.read(source);
        JsonLogFormatter.setNodeId(server.cluster().nodeId());
        if (server.logLevel() != null) {
            LoggingSystem.get(getClass().getClassLoader())
                    .setLogLevel("com.delaymesh", LogLevel.valueOf(server.logLevel()));
        }
        ServerConfiguration.setManagementPort(environment, server.managementPort());
        Node node = Node.create(server, source, readiness, resources);
        node.register((GenericApplicationContext) context);
    }

    /**
     * Stops the node: it reports that it is not ready, hands over its time wheels, finishes the
     * requests and the deliveries that are running, leaves the cluster and closes everything, the
     * management port at last. May be called repeatedly, and while the node is starting.
     */
    @Override
    public void close() {
        readiness.setShuttingDown();
        resources.close();
    }
}
