// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.util.Set;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerMapping;

/**
 * Measures the requests on the business port, and processes each of them in a span. It comes before
 * {@link PortFilter}, whose rejections count as well.
 */
@Order(Ordered.HIGHEST_PRECEDENCE + 1)
final class RequestObserver extends OncePerRequestFilter {

    private static final Set<String> METHODS =
            Set.of("GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH");

    /** The propagator asks for {@code tracestate} as well, and gets nothing. */
    private static final TextMapGetter<HttpServletRequest> TRACE_PARENT =
            (request, name) -> name.equals("traceparent") ? request.getHeader(name) : null;

    private final int managementPort;
    private final NodeMetrics metrics;

    RequestObserver(int managementPort, NodeMetrics metrics) {
        this.managementPort = managementPort;
        this.metrics = metrics;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return request.getLocalPort() == managementPort;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        long start = System.nanoTime();
        Span span =
                GlobalOpenTelemetry.getOrNoop()
                        .getTracer("com.delaymesh.server")
                        .spanBuilder("request")
                        .setParent(
                                W3CTraceContextPropagator.getInstance()
                                        .extract(Context.root(), request, TRACE_PARENT))
                        .setSpanKind(SpanKind.SERVER)
                        .startSpan();
        Scope scope = span.makeCurrent();
        // If an exception is thrown, the web server responds with this status.
        int status = HttpServletResponse.SC_INTERNAL_SERVER_ERROR;
        try {
            chain.doFilter(request, response);
            status = response.getStatus();
        } finally {
            scope.close();
            String route = routeOf(request);
            String method = METHODS.contains(request.getMethod()) ? request.getMethod() : "other";
            span.updateName(method + " " + route);
            span.setAttribute("http.request.method", method);
            span.setAttribute("http.route", route);
            span.setAttribute("http.response.status_code", status);
            span.end();
            metrics.requestEnded(
                    route, method, status, Duration.ofNanos(System.nanoTime() - start));
        }
    }

    /** Returns the template of the path. The path itself could be anything. */
    private static String routeOf(HttpServletRequest request) {
        Object pattern = request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE);
        return pattern == null ? "unknown" : pattern.toString();
    }
}
