// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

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
    record Request(long time, int attempt, String signature, byte[] body) {}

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
        int attempt =
                Integer.parseInt(exchange.getRequestHeaders().getFirst("X-DelayMesh-Attempt"));
        String signature = exchange.getRequestHeaders().getFirst("X-DelayMesh-Signature");
        requests.computeIfAbsent(id, any -> new CopyOnWriteArrayList<>())
                .add(new Request(time, attempt, signature, body));
        if (exchange.getRequestURI().getPath().contains("slow")) {
            Waiting.sleep(20_000);
        }
        String path = exchange.getRequestURI().getPath();
        boolean broken =
                path.contains("broken") && !repaired || path.contains("recovers") && attempt == 1;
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
