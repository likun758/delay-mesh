// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import java.time.Duration;
import org.apache.catalina.connector.Connector;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.util.threads.VirtualThreadExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The port for clients: a second one of the web server that also has the management port. */
final class BusinessPort implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(BusinessPort.class);
    private static final Duration MAX_WAIT = Duration.ofSeconds(10);

    /** Also limits the virtual threads, because a connection has at most one request at a time. */
    private static final int MAX_CONNECTIONS = 8_192;

    /**
     * How many new connections may wait until the web server accepts them. If it pauses for a
     * moment, many clients connect at the same time, and those beyond this number are rejected or
     * delayed by the system. The system may have a lower limit of its own.
     */
    private static final int MAX_WAITING_CONNECTIONS = 1_024;

    /** How long a client may pause while it sends a request. */
    private static final int READ_TIMEOUT_MILLIS = 10_000;

    private static final int KEEP_ALIVE_MILLIS = 60_000;

    private final Tomcat tomcat;
    private final RequestGate gate;

    /** Null before the start and after closing. */
    private Connector connector;

    BusinessPort(Tomcat tomcat, RequestGate gate) {
        this.tomcat = tomcat;
        this.gate = gate;
    }

    /**
     * Opens the port on all interfaces.
     *
     * @throws RuntimeException if it cannot be used
     */
    synchronized void start(int port) {
        Connector created = new Connector("org.apache.coyote.http11.Http11NioProtocol");
        created.setPort(port);
        created.setThrowOnFailure(true);
        // Otherwise the port would not be released before the web server is destroyed.
        setProperty(created, "bindOnInit", "false");
        setProperty(created, "maxConnections", Integer.toString(MAX_CONNECTIONS));
        setProperty(created, "acceptCount", Integer.toString(MAX_WAITING_CONNECTIONS));
        setProperty(created, "connectionTimeout", Integer.toString(READ_TIMEOUT_MILLIS));
        setProperty(created, "keepAliveTimeout", Integer.toString(KEEP_ALIVE_MILLIS));
        created.getProtocolHandler().setExecutor(new VirtualThreadExecutor("dm-http-"));
        QuietLoggers.portOpens(port);
        // Starts it. If that fails, it is closed together with the web server.
        tomcat.getService().addConnector(created);
        connector = created;
    }

    private static void setProperty(Connector connector, String name, String value) {
        if (!connector.setProperty(name, value)) {
            throw new IllegalStateException("the web server does not know " + name);
        }
    }

    /**
     * Accepts no more connections, and waits up to 10 seconds for the running requests. New ones on
     * the open connections are rejected by {@link PortFilter} until the web server is stopped,
     * which closes the connections, so that all responses get out.
     */
    @Override
    public synchronized void close() {
        if (connector == null) {
            return;
        }
        gate.close();
        QuietLoggers.portCloses(connector.getPort());
        // Without pausing the connector, which would close the open connections without a response.
        connector.getProtocolHandler().closeServerSocketGraceful();
        connector = null;
        try {
            if (!gate.awaitIdle(MAX_WAIT)) {
                LOG.warn("Stopping, although some requests have not ended yet");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
