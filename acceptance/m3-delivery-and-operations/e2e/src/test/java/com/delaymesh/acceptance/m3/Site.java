// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m3;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * A server for static files that knows nothing about the console: unknown paths are not found. It
 * can pass the admin API on to a node.
 */
final class Site implements AutoCloseable {
    private static final Map<String, String> TYPES =
            Map.of(
                    "html", "text/html",
                    "js", "text/javascript",
                    "css", "text/css",
                    "svg", "image/svg+xml",
                    "woff2", "font/woff2",
                    "txt", "text/plain");

    private final HttpServer server;
    private final HttpClient http = HttpClient.newHttpClient();
    private final Path files;
    private final String prefix;
    private String config;
    private String connect = "'self'";
    private URI api;

    /**
     * @param prefix the path of the console, which ends with a slash
     */
    Site(String prefix) {
        this.prefix = prefix;
        this.files =
                Path.of(
                                System.getProperty("user.dir"),
                                "..",
                                "..",
                                "..",
                                "delaymesh-admin-web",
                                "dist")
                        .normalize();
        try {
            server =
                    HttpServer.create(
                            new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", this::answer);
        server.start();
    }

    /** Replaces config.js. An empty text removes the file. */
    Site config(String text) {
        config = text;
        return this;
    }

    /** Lets the page connect to another origin, as whoever deploys it has to do. */
    Site connect(String origin) {
        connect = "'self' " + origin;
        return this;
    }

    /** Passes requests for the admin API below the given path on to this address. */
    Site api(URI address) {
        api = address;
        return this;
    }

    String origin() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    String url() {
        return origin() + prefix;
    }

    static Path dist() {
        try (Site site = new Site("/")) {
            return site.files;
        }
    }

    private void answer(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if (api != null && path.contains("/admin/v1/")) {
            pass(exchange);
            return;
        }
        byte[] content = path.startsWith(prefix) ? content(path.substring(prefix.length())) : null;
        String type = path.endsWith("/") ? "html" : path.substring(path.lastIndexOf('.') + 1);
        exchange.getResponseHeaders()
                .set("Content-Type", TYPES.getOrDefault(type, "application/octet-stream"));
        exchange.getResponseHeaders()
                .set(
                        "Content-Security-Policy",
                        "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:;"
                                + " font-src 'self'; connect-src "
                                + connect
                                + "; base-uri 'none'; form-action 'none'; frame-ancestors 'none'");
        exchange.sendResponseHeaders(
                content == null ? 404 : 200,
                content == null || content.length == 0 ? -1 : content.length);
        if (content != null && content.length > 0) {
            exchange.getResponseBody().write(content);
        }
        exchange.close();
    }

    private byte[] content(String name) throws IOException {
        if (name.equals("config.js") && config != null) {
            return config.isEmpty() ? null : config.getBytes();
        }
        Path file = files.resolve(name.isEmpty() ? "index.html" : name).normalize();
        return file.startsWith(files) && Files.isRegularFile(file)
                ? Files.readAllBytes(file)
                : null;
    }

    private void pass(HttpExchange exchange) throws IOException {
        URI uri = exchange.getRequestURI();
        String path = uri.getRawPath().substring(uri.getRawPath().indexOf("/admin/v1/"));
        String query = uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery();
        HttpRequest.Builder request =
                HttpRequest.newBuilder(api.resolve(path + query))
                        .method(
                                exchange.getRequestMethod(),
                                BodyPublishers.ofByteArray(
                                        exchange.getRequestBody().readAllBytes()));
        for (String name : List.of("Authorization", "Content-Type")) {
            String value = exchange.getRequestHeaders().getFirst(name);
            if (value != null) {
                request.header(name, value);
            }
        }
        try {
            HttpResponse<byte[]> response = http.send(request.build(), BodyHandlers.ofByteArray());
            Node.ANSWERS.add(response.headers().map() + new String(response.body()));
            for (String name : List.of("Content-Type", "X-Request-Id")) {
                response.headers()
                        .firstValue(name)
                        .ifPresent(value -> exchange.getResponseHeaders().set(name, value));
            }
            exchange.sendResponseHeaders(
                    response.statusCode(),
                    response.body().length == 0 ? -1 : response.body().length);
            exchange.getResponseBody().write(response.body());
        } catch (InterruptedException e) {
            throw new IOException(e);
        } finally {
            exchange.close();
        }
    }

    @Override
    public void close() {
        server.stop(0);
        http.close();
    }
}
