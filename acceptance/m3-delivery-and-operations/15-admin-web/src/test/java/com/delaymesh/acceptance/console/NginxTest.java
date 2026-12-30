// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.MountableFile;

/** The example of a configuration for Nginx. */
class NginxTest {
    private static final String IMAGE = "nginx:1.29.4-alpine";

    /** Answers with what it has received. */
    private static final String NODE =
            """
            server {
              listen 8081;
              location / { return 200 "$request_method $request_uri $http_authorization"; }
            }
            """;

    private static HttpResponse<String> get(GenericContainer<?> nginx, String path)
            throws IOException, InterruptedException {
        String url = "http://" + nginx.getHost() + ":" + nginx.getMappedPort(80) + path;
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(
                    HttpRequest.newBuilder(URI.create(url))
                            .header("Authorization", "Bearer abc")
                            .build(),
                    BodyHandlers.ofString());
        }
    }

    private static Set<String> directives(String policy) {
        return Stream.of(policy.split(";"))
                .map(String::strip)
                .filter(directive -> !directive.isEmpty())
                .collect(Collectors.toSet());
    }

    private static String header(HttpResponse<?> response, String name) {
        return String.join(", ", response.headers().allValues(name));
    }

    @Test
    void servesTheConsoleAndPassesRequestsOn() throws IOException, InterruptedException {
        Path dist = Site.dist();
        MountableFile example =
                MountableFile.forHostPath(dist.resolveSibling("nginx").resolve("default.conf"));
        try (Network network = Network.newNetwork();
                GenericContainer<?> node =
                        new GenericContainer<>(IMAGE)
                                .withNetwork(network)
                                .withNetworkAliases("delaymesh")
                                .withCopyToContainer(
                                        Transferable.of(NODE), "/etc/nginx/conf.d/default.conf");
                GenericContainer<?> nginx =
                        new GenericContainer<>(IMAGE)
                                .withNetwork(network)
                                .withCopyFileToContainer(example, "/etc/nginx/conf.d/default.conf")
                                .withCopyFileToContainer(
                                        MountableFile.forHostPath(dist), "/usr/share/nginx/html")
                                .withExposedPorts(80)) {
            node.start();
            nginx.start();
            String asset;
            try (Stream<Path> files = Files.walk(dist)) {
                asset =
                        files.filter(file -> file.toString().endsWith(".js"))
                                .map(file ->
                                        "/" + dist.relativize(file).toString().replace('\\', '/'))
                                .filter(file -> !file.equals("/config.js"))
                                .findFirst()
                                .orElseThrow();
            }
            for (String path : List.of("/", "/index.html", "/config.js", "/licenses.txt", asset)) {
                HttpResponse<String> response = get(nginx, path);
                assertEquals(200, response.statusCode(), path);
                assertEquals(
                        directives(Site.policy("'self'")),
                        directives(header(response, "Content-Security-Policy")),
                        path);
                String caching = header(response, "Cache-Control");
                if (path.equals(asset)) {
                    assertTrue(caching.matches(".*max-age=\\d{7,}.*"), path + ": " + caching);
                } else {
                    assertTrue(caching.matches(".*(no-cache|no-store).*"), path + ": " + caching);
                }
            }
            HttpResponse<String> missing = get(nginx, "/missing.js");
            assertEquals(404, missing.statusCode());
            assertEquals(
                    directives(Site.policy("'self'")),
                    directives(header(missing, "Content-Security-Policy")));
            String all = nginx.execInContainer("nginx", "-T").getStdout();
            Matcher limit = Pattern.compile("proxy_read_timeout\\s+(\\d+)s").matcher(all);
            // The default is 60 seconds.
            while (limit.find()) {
                assertTrue(Integer.parseInt(limit.group(1)) >= 30, limit.group());
            }
            String request = "/admin/v1/messages/a%2Fb%3Fc?limit=20";
            assertEquals("GET " + request + " Bearer abc", get(nginx, request).body());
        }
    }
}
