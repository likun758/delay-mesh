// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Set;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Decides which paths exist on which port: one web server listens on both. The errors are written
 * in the format of the API.
 */
@Order(Ordered.HIGHEST_PRECEDENCE + 2)
final class PortFilter extends OncePerRequestFilter {
    private static final String BUSINESS_PATHS = "/api/v1/";
    private static final String ADMIN_PATHS = "/admin/v1/";
    private static final Set<String> MANAGEMENT_PATHS = Set.of("/health", "/ready", "/metrics");

    private final int managementPort;
    private final RequestGate gate;

    PortFilter(int managementPort, RequestGate gate) {
        this.managementPort = managementPort;
        this.gate = gate;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        // The port that is connected to, not the one in the Host header.
        boolean management = request.getLocalPort() == managementPort;
        String path = request.getRequestURI();
        boolean exists =
                management
                        ? MANAGEMENT_PATHS.contains(path) || path.startsWith(ADMIN_PATHS)
                        : path.startsWith(BUSINESS_PATHS);
        if (!exists) {
            response.sendError(HttpServletResponse.SC_NOT_FOUND);
        } else if (management) {
            chain.doFilter(request, response);
        } else {
            process(request, response, chain);
        }
    }

    private void process(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (!gate.enter()) {
            // Too many requests, or the connection was open before the node began to stop. The web
            // server closes the connection after this status, and says so in the response.
            response.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
            return;
        }
        try {
            chain.doFilter(request, response);
        } finally {
            gate.leave();
        }
    }
}
