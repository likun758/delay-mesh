// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.nio.channels.AsynchronousCloseException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class QuietLoggersTest {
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

    @Test
    void hidesThatAPortWasClosed() {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        context.getLogger(Logger.ROOT_LOGGER_NAME).addAppender(appender);
        Logger acceptor = context.getLogger("org.apache.tomcat.util.net.Acceptor");
        acceptor.error("closed", new AsynchronousCloseException());
        assertEquals(0, appender.list.size());
        acceptor.error("too many open files", new IOException());
        context.getLogger("com.delaymesh").error("closed", new AsynchronousCloseException());
        assertEquals(2, appender.list.size());
    }

    @Test
    void othersAreNotAffected() {
        assertTrue(enabled("com.delaymesh.server").isTraceEnabled());
        assertTrue(enabled("org.apache.catalina").isDebugEnabled());
    }
}
