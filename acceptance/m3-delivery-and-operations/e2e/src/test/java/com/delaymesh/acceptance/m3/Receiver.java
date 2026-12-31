// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m3;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;

/** Receives messages over HTTP. {@code /broken} answers 503 until it is repaired. */
final class Receiver implements AutoCloseable {
    record Request(long time, String signature, byte[] body) {}

    volatile boolean repaired;

    static {
        // With its default of 200, it closes connections that three nodes want to use again.
        System.setProperty("sun.net.httpserver.maxIdleConnections", "1000");
    }

    private final Map<String, List<Request>> requests = new ConcurrentHashMap<>();
    private final HttpServer server;

    Receiver() {
        try {
            server =
                    HttpServer.create(
                            new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 1_024);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", this::answer);
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    private void answer(HttpExchange exchange) throws IOException {
        long time = System.currentTimeMillis();
        byte[] body = exchange.getRequestBody().readAllBytes();
        String id = exchange.getRequestHeaders().getFirst("X-DelayMesh-Message-Id");
        String signature = exchange.getRequestHeaders().getFirst("X-DelayMesh-Signature");
        requests.computeIfAbsent(id, any -> new CopyOnWriteArrayList<>())
                .add(new Request(time, signature, body));
        boolean broken = exchange.getRequestURI().getPath().contains("broken") && !repaired;
        exchange.sendResponseHeaders(broken ? 503 : 200, -1);
        exchange.close();
    }

    List<Request> of(String messageId) {
        return requests.getOrDefault(messageId, List.of());
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
