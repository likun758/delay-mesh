// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class QuietLoggersTest {
    private static final String ACCEPTOR = "org.apache.tomcat.util.net.Acceptor";

    private final LoggerContext context = new LoggerContext();

    QuietLoggersTest() {
        context.addTurboFilter(new QuietLoggers());
        context.getLogger(Logger.ROOT_LOGGER_NAME).setLevel(Level.TRACE);
    }

    private Logger enabled(String name) {
        Logger logger = context.getLogger(name);
        logger.setLevel(Level.TRACE);
        return logger;
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "io.grpc.netty.NettyClientHandler",
                "io.grpc.netty.shaded.io.grpc.netty.NettyServerHandler",
                "io.lettuce.core.RedisChannelHandler",
                "org.apache.coyote.http11.Http11InputBuffer",
                "org.apache.tomcat.util.net.NioEndpoint"
            })
    void cannotBeEnabled(String name) {
        Logger logger = enabled(name);
        assertFalse(logger.isTraceEnabled());
        assertFalse(logger.isDebugEnabled());
        assertTrue(logger.isInfoEnabled());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "io.lettuce.core.protocol.ConnectionWatchdog",
                "io.lettuce.core.protocol.ReconnectionHandler",
                "io.lettuce.core.cluster.ClusterTopologyRefreshScheduler",
                "io.lettuce.core.cluster.RedisClusterClient",
                "io.lettuce.core.cluster.topology.DefaultClusterTopologyRefresh",
                "io.etcd.jetcd.impl.WatchImpl",
                "io.grpc.internal.ManagedChannelImpl"
            })
    void clientsOnlyLogErrorsWhileTheyConnect(String name) {
        Logger logger = enabled(name);

        assertFalse(logger.isDebugEnabled());
        assertFalse(logger.isInfoEnabled());
        assertFalse(logger.isWarnEnabled());
        assertTrue(logger.isErrorEnabled());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "org.apache.kafka.clients.producer.ProducerConfig",
                "io.opentelemetry.exporter.otlp.internal.HttpExporter"
            })
    void someLogNothing(String name) {
        Logger logger = enabled(name);
        assertFalse(logger.isInfoEnabled());
        assertFalse(logger.isWarnEnabled());
        assertFalse(logger.isErrorEnabled());
    }

    /** Returns whether an error appears that the web server logs while it waits at a port. */
    private boolean appears(int port, String logger, Exception failure)
            throws InterruptedException {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger root = context.getLogger(Logger.ROOT_LOGGER_NAME);
        root.addAppender(appender);
        Thread.ofPlatform()
                .name("http-nio-" + port + "-Acceptor")
                .start(() -> context.getLogger(logger).error("failed", failure))
                .join();
        root.detachAppender(appender);
        return !appender.list.isEmpty();
    }

    @Test
    void hidesOnlyThatAPortWasClosedOnPurpose() throws InterruptedException {
        assertTrue(appears(1, ACCEPTOR, new AsynchronousCloseException()), "not on purpose");
        QuietLoggers.portCloses(1);
        assertTrue(appears(2, ACCEPTOR, new AsynchronousCloseException()), "another port");
        assertTrue(appears(1, ACCEPTOR, new ClosedByInterruptException()), "interrupted");
        assertTrue(appears(1, ACCEPTOR, new IOException()), "another failure");
        assertTrue(appears(1, "com.delaymesh", new AsynchronousCloseException()));
        assertFalse(appears(1, ACCEPTOR, new AsynchronousCloseException()));
        assertTrue(appears(1, ACCEPTOR, new AsynchronousCloseException()), "only once");
        QuietLoggers.portCloses(1);
        assertFalse(appears(1, ACCEPTOR, new ClosedChannelException()), "closed before waiting");
    }

    @Test
    void aPortThatIsOpenedAgainIsNotExpectedToClose() throws InterruptedException {
        QuietLoggers.portCloses(3);
        QuietLoggers.portOpens(3);
        assertTrue(appears(3, ACCEPTOR, new AsynchronousCloseException()));
    }

    @Test
    void othersAreNotAffected() {
        assertTrue(enabled("com.delaymesh.server").isTraceEnabled());
        assertTrue(enabled("com.delaymesh.sink.kafka.KafkaSink").isInfoEnabled());
        assertTrue(
                enabled("io.lettuce.core.cluster.PooledClusterConnectionProvider").isInfoEnabled());
        assertTrue(enabled("org.apache.catalina").isDebugEnabled());
    }
}
