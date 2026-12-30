// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedChannelException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;

/**
 * Suppresses what libraries must not log.
 *
 * <ul>
 *   <li>The DEBUG and TRACE output of those that log the content of messages: complete frames,
 *       requests and replies. No setting can enable it, not even one for a single logger.
 *   <li>All output of the Kafka client. It logs the parameters of its producers at INFO, and
 *       servers and topics in warnings and errors. The Kafka sink itself reports why a delivery
 *       failed.
 *   <li>All output of the exporter of OpenTelemetry. It logs the responses of the collector and its
 *       address. {@link BackgroundExport} itself reports how many spans were dropped.
 *   <li>What the clients of Redis and ETCD log below ERROR while they connect again. It is repeated
 *       as long as the dependency does not work, which the nodes themselves log, and contains
 *       addresses.
 *   <li>The error of the web server that {@link BusinessPort} has closed its port while the web
 *       server waited for connections. If a port is closed for any other reason, the error is the
 *       only sign of it and remains.
 * </ul>
 */
final class QuietLoggers extends TurboFilter {
    private static final List<String> PREFIXES =
            List.of(
                    // Also io.grpc.netty.shaded
                    "io.grpc.netty", "io.lettuce", "org.apache.coyote", "org.apache.tomcat");

    /**
     * The loggers that write addresses or attempts to connect. In the case of ETCD, these are all
     * that the client has: each of its classes logs with its own name, and only about attempts that
     * are repeated or addresses that cannot be resolved.
     */
    private static final List<String> CONNECTING =
            List.of(
                    "io.lettuce.core.protocol.ConnectionWatchdog",
                    "io.lettuce.core.protocol.ReconnectionHandler",
                    "io.lettuce.core.cluster.ClusterTopologyRefreshScheduler",
                    "io.lettuce.core.cluster.RedisClusterClient",
                    "io.lettuce.core.cluster.topology.DefaultClusterTopologyRefresh",
                    "io.etcd.jetcd",
                    "io.grpc.internal.ManagedChannelImpl");

    /** Their errors contain addresses or the content of responses, too. */
    private static final List<String> SILENT =
            List.of("org.apache.kafka", "io.opentelemetry.exporter");

    private static final String ACCEPTOR = "org.apache.tomcat.util.net.Acceptor";

    /**
     * The threads that wait for connections at the ports that are being closed. Each of them ends
     * after its first error.
     */
    private static final Set<String> CLOSING = ConcurrentHashMap.newKeySet();

    /** Has to be called before a port is closed on purpose. */
    static void portCloses(int port) {
        CLOSING.add(acceptorOf(port));
    }

    /** Has to be called before a port is opened, which may have been closed before. */
    static void portOpens(int port) {
        CLOSING.remove(acceptorOf(port));
    }

    /** Returns the name that the web server gives to the thread. */
    private static String acceptorOf(int port) {
        return "http-nio-" + port + "-Acceptor";
    }

    /** Has to be called whenever the logging system has been initialized. */
    static synchronized void install() {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        if (context.getTurboFilterList().stream().noneMatch(QuietLoggers.class::isInstance)) {
            context.addTurboFilter(new QuietLoggers());
        }
    }

    @Override
    public FilterReply decide(
            Marker marker,
            Logger logger,
            Level level,
            String format,
            Object[] arguments,
            Throwable failure) {
        String name = logger.getName();
        boolean hasContent = !level.isGreaterOrEqual(Level.INFO) && isOneOf(PREFIXES, name);
        boolean isConnecting = !level.isGreaterOrEqual(Level.ERROR) && isOneOf(CONNECTING, name);
        return hasContent
                        || isConnecting
                        || isOneOf(SILENT, name)
                        || isClosedOnPurpose(logger, failure)
                ? FilterReply.DENY
                : FilterReply.NEUTRAL;
    }

    /** The error is logged by the thread that has waited, and hidden only once. */
    private static boolean isClosedOnPurpose(Logger logger, Throwable failure) {
        return isClosed(failure)
                && logger.getName().equals(ACCEPTOR)
                && CLOSING.remove(Thread.currentThread().getName());
    }

    /** Not for other subclasses: an interrupted thread also closes the port. */
    private static boolean isClosed(Throwable failure) {
        return failure != null
                && (failure.getClass() == AsynchronousCloseException.class
                        || failure.getClass() == ClosedChannelException.class);
    }

    private static boolean isOneOf(List<String> prefixes, String name) {
        return prefixes.stream().anyMatch(name::startsWith);
    }
}
