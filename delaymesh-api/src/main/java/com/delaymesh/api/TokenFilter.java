// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.web.cors.CorsUtils;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Lets only requests with a valid token reach the APIs, also those for paths that do not exist. A
 * missing token leads to the same response as a wrong one. The server decides before which paths
 * exist on which port.
 */
@Order(Ordered.HIGHEST_PRECEDENCE + 11)
final class TokenFilter extends OncePerRequestFilter {
    private static final String BUSINESS_PATHS = "/api/v1/";

    private final ApiAccess access;

    TokenFilter(ApiAccess access) {
        this.access = access;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (isAllowed(request)) {
            chain.doFilter(request, response);
        } else {
            response.sendError(HttpServletResponse.SC_UNAUTHORIZED);
        }
    }

    private boolean isAllowed(HttpServletRequest request) {
        String authorization = request.getHeader(HttpHeaders.AUTHORIZATION);
        String path = request.getRequestURI();
        // Browsers send no token with a preflight request.
        if (CorsUtils.isPreFlightRequest(request)) {
            return true;
        }
        if (path.startsWith(BUSINESS_PATHS)) {
            return access.business().accept(authorization);
        }
        return !path.startsWith(AdminCorsFilter.ADMIN_PATHS)
                || access.admin().accept(authorization);
    }
}
