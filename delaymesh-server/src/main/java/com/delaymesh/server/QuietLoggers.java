// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;
import java.util.List;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;

/**
 * Suppresses the DEBUG and TRACE output of libraries that log the content of messages: complete
 * frames, requests and replies. No setting can enable it, not even one for a single logger.
 */
final class QuietLoggers extends TurboFilter {
    private static final List<String> PREFIXES =
            List.of(
                    // Also io.grpc.netty.shaded
                    "io.grpc.netty", "io.lettuce", "org.apache.coyote", "org.apache.tomcat");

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
        return !level.isGreaterOrEqual(Level.INFO) && isQuiet(logger.getName())
                ? FilterReply.DENY
                : FilterReply.NEUTRAL;
    }

    private static boolean isQuiet(String name) {
        return PREFIXES.stream().anyMatch(name::startsWith);
    }
}
