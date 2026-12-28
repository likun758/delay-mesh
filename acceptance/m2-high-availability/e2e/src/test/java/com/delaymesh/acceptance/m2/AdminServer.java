// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.delaymesh.server.DelayMeshServer;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The server, and an HTTP port through which the tests can call its {@code ClusterAdmin}. The real
 * API follows in iteration 14.
 */
public final class AdminServer {
    private AdminServer() {}

    public static void main(String[] args) throws IOException {
        // The server ends the process if it cannot start, and also stops on SIGTERM.
        DelayMeshServer server = DelayMeshServer.start(Map.of());
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "shutdown"));
        HttpServer admin =
                HttpServer.create(
                        new InetSocketAddress(
                                InetAddress.getLoopbackAddress(),
                                Integer.getInteger("delaymesh.test.admin.port")),
                        0);
        admin.createContext("/shrink/", exchange -> shrink(server, exchange));
        admin.start();
    }

    /** By reflection, because the other scenarios have to compile before iteration 11 is done. */
    private static void shrink(DelayMeshServer server, HttpExchange exchange) throws IOException {
        int status = 200;
        String answer;
        try {
            String path = exchange.getRequestURI().getPath();
            int nodes = Integer.parseInt(path.substring(path.lastIndexOf('/') + 1));
            Object admin = DelayMeshServer.class.getMethod("admin").invoke(server);
            Class<?> type = Class.forName("com.delaymesh.common.ClusterAdmin");
            List<?> retired = (List<?>) type.getMethod("shrink", int.class).invoke(admin, nodes);
            answer = retired.stream().map(Object::toString).collect(Collectors.joining(","));
        } catch (ReflectiveOperationException e) {
            status = 500;
            answer = e + ", caused by " + e.getCause();
        }
        byte[] body = answer.getBytes(UTF_8);
        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }
}
