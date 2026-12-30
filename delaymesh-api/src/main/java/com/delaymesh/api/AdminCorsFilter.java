// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.RequestDispatcher;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Set;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.web.cors.CorsUtils;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Lets web pages of known origins use the admin API, and read its errors.
 *
 * <p>Requests with other origins are not rejected, unlike by the filter of Spring: browsers also
 * send the origin with requests to the same origin, which a server behind a proxy cannot recognize.
 * Without the headers, browsers do not let a page of another origin read the response.
 */
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
final class AdminCorsFilter extends OncePerRequestFilter {
    static final String ADMIN_PATHS = "/admin/v1/";

    private final Set<String> origins;

    AdminCorsFilter(ApiAccess access) {
        origins = access.adminOrigins();
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        boolean isError = request.getDispatcherType() == DispatcherType.ERROR;
        if (!originalPath(request, isError).startsWith(ADMIN_PATHS)) {
            chain.doFilter(request, response);
            return;
        }
        String origin = request.getHeader(HttpHeaders.ORIGIN);
        boolean isKnown = origin != null && origins.contains(origin);
        // The header may still be there from the first dispatch, or have been set by others.
        if (!origins.isEmpty()
                && !response.getHeaders(HttpHeaders.VARY).contains(HttpHeaders.ORIGIN)) {
            response.addHeader(HttpHeaders.VARY, HttpHeaders.ORIGIN);
        }
        if (isKnown) {
            response.setHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, origin);
            response.setHeader(
                    HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS,
                    "X-Request-Id, " + AdminController.UNSUPPORTED);
        }
        if (isError || !CorsUtils.isPreFlightRequest(request)) {
            chain.doFilter(request, response);
            return;
        }
        if (isKnown) {
            response.setHeader(HttpHeaders.ACCESS_CONTROL_ALLOW_METHODS, "GET, POST, DELETE");
            response.setHeader(
                    HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS,
                    "Authorization, Content-Type, X-Request-Id");
        }
        response.setStatus(HttpServletResponse.SC_NO_CONTENT);
    }

    private static String originalPath(HttpServletRequest request, boolean isError) {
        Object path = isError ? request.getAttribute(RequestDispatcher.ERROR_REQUEST_URI) : null;
        return path == null ? request.getRequestURI() : path.toString();
    }

    /** An error can reset the response, so the headers are set again. */
    @Override
    protected boolean shouldNotFilterErrorDispatch() {
        return false;
    }
}
