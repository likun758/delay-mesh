// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.sun.net.httpserver.HttpServer;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

@Timeout(30)
class TracingTest {
    private static final byte[] RESPONSE = "private response".getBytes(StandardCharsets.UTF_8);

    private final List<String> received = new CopyOnWriteArrayList<>();
    private volatile int status = 200;
    private HttpServer collector;

    @BeforeEach
    void startCollector() throws IOException {
        collector =
                HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        collector.createContext(
                "/",
                exchange -> {
                    received.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
                    exchange.getRequestBody().readAllBytes();
                    exchange.sendResponseHeaders(status, RESPONSE.length);
                    exchange.getResponseBody().write(RESPONSE);
                    exchange.close();
                });
        collector.start();
    }

    @AfterEach
    void stopCollector() {
        collector.stop(0);
    }

    private Tracing tracing(double samplingRatio) {
        String url = "http://127.0.0.1:" + collector.getAddress().getPort() + "/v1/traces";
        return new Tracing(new TelemetrySettings(url, samplingRatio, true));
    }

    private static Span span(Tracing tracing, Context parent) {
        Span span = tracing.sdk().getTracer("test").spanBuilder("a").setParent(parent).startSpan();
        span.end();
        return span;
    }

    private static Context parent(TraceFlags flags) {
        return Context.root()
                .with(
                        Span.wrap(
                                SpanContext.createFromRemoteParent(
                                        "0af7651916cd43dd8448eb211c80319c",
                                        "b7ad6b7169203331",
                                        flags,
                                        TraceState.getDefault())));
    }

    @Test
    void exportsWhatIsLeftWhenANodeStops() {
        Tracing tracing = tracing(1);
        span(tracing, Context.root());
        tracing.close();
        assertEquals(List.of("POST /v1/traces"), received);
        assertEquals(0, tracing.dropped());

        // Other nodes may still use it.
        span(tracing, Context.root());
        tracing.close();
        assertEquals(2, received.size());
    }

    @Test
    void aFailedExportIsNotRepeated() {
        status = 503;
        Tracing tracing = tracing(1);
        span(tracing, Context.root());
        tracing.close();

        assertEquals(1, received.size());
        assertEquals(1, tracing.dropped());
    }

    /** The library logs through the logging of Java, which Spring Boot passes on. */
    @Test
    void neitherTheResponseNorTheAddressIsLogged() {
        if (!SLF4JBridgeHandler.isInstalled()) {
            SLF4JBridgeHandler.install();
        }
        QuietLoggers.install();
        Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        root.addAppender(appender);
        try {
            java.util.logging.Logger.getLogger("io.opentelemetry.sdk").warning("passed on");
            status = 400;
            Tracing tracing = tracing(1);
            span(tracing, Context.root());
            tracing.close();
            assertEquals(1, tracing.dropped());

            collector.stop(0);
            span(tracing, Context.root());
            tracing.close();
            assertEquals(2, tracing.dropped());
        } finally {
            root.detachAppender(appender);
        }

        assertEquals(1, received.size());
        assertEquals(
                List.of("passed on", "1 spans have not been exported and are lost"),
                List.copyOf(appender.list).stream()
                        .filter(event -> event.getLevel().isGreaterOrEqual(Level.INFO))
                        .map(ILoggingEvent::getFormattedMessage)
                        .toList());
    }

    @Test
    void theCallerDecidesWhetherItsTraceIsExported() {
        Tracing never = tracing(0);
        assertFalse(span(never, Context.root()).getSpanContext().isSampled());
        assertTrue(span(never, parent(TraceFlags.getSampled())).getSpanContext().isSampled());

        Tracing always = tracing(1);
        assertTrue(span(always, Context.root()).getSpanContext().isSampled());
        assertFalse(span(always, parent(TraceFlags.getDefault())).getSpanContext().isSampled());
    }

    /** The logs need them. */
    @Test
    void thereAreTraceIdsWithoutAnExport() {
        Tracing tracing = new Tracing(new TelemetrySettings(null, 0, true));
        assertTrue(span(tracing, Context.root()).getSpanContext().isValid());
        tracing.close();
        assertEquals(0, tracing.dropped());
    }

    @Test
    void thereIsOneForAllNodesOfAProcess() {
        Tracing first = Tracing.start(new TelemetrySettings(null, 0, true));
        first.close();

        assertSame(first, Tracing.start(new TelemetrySettings("http://localhost/x", 1, true)));
    }
}
