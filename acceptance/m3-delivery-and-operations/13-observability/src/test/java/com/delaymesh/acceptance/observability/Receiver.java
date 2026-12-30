// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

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
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Receives the messages. The path decides about the answer: {@code /ok}, {@code /once} fails the
 * first time, {@code /reject} always, and {@code /slow} answers after 3 seconds.
 */
final class Receiver implements AutoCloseable {
    record Request(String messageId, String traceParent, String traceState) {}

    final List<Request> requests = new CopyOnWriteArrayList<>();
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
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

    /** The configuration of a message for this receiver. */
    String config(String path) {
        return "{\"url\": \"http://127.0.0.1:" + server.getAddress().getPort() + path + "\"}";
    }

    private void answer(HttpExchange exchange) throws IOException {
        exchange.getRequestBody().readAllBytes();
        String id = exchange.getRequestHeaders().getFirst("X-DelayMesh-Message-Id");
        requests.add(
                new Request(
                        id,
                        exchange.getRequestHeaders().getFirst("traceparent"),
                        exchange.getRequestHeaders().getFirst("tracestate")));
        int attempt = attempts.computeIfAbsent(id, any -> new AtomicInteger()).incrementAndGet();
        String path = exchange.getRequestURI().getPath();
        if (path.startsWith("/slow")) {
            Waiting.sleep(3_000);
        }
        int status =
                path.startsWith("/reject")
                        ? 400
                        : path.startsWith("/once") && attempt == 1 ? 503 : 200;
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
    }

    List<Request> of(String messageId) {
        return requests.stream().filter(r -> messageId.equals(r.messageId())).toList();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
