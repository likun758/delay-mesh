// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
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
    void othersAreNotAffected() {
        assertTrue(enabled("com.delaymesh.server").isTraceEnabled());
        assertTrue(enabled("org.apache.catalina").isDebugEnabled());
    }
}
