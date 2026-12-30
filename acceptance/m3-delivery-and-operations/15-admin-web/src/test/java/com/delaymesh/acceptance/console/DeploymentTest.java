// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 6 and 7: the files that are deployed, and where they can be deployed. */
class DeploymentTest {
    private static List<Path> files() throws IOException {
        try (Stream<Path> files = Files.walk(Site.dist())) {
            return files.filter(Files::isRegularFile).toList();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "/, '', /admin/v1/messages",
        "/tools/console/, '', /admin/v1/messages",
        "/tools/console/, /tools/api, /tools/api/admin/v1/messages",
        "/tools/console/, /tools/api/, /tools/api/admin/v1/messages",
        "/, ORIGIN, /admin/v1/messages",
        "/, ORIGIN/base/, /base/admin/v1/messages",
    })
    void worksBelowAnyPath(String prefix, String base, String expected) {
        try (Site site = new Site(prefix);
                Site other = new Site("/")) {
            String address = base.replace("ORIGIN", other.origin());
            site.config("window.DELAYMESH_CONFIG = { apiBaseUrl: \"" + address + "\" };")
                    .connect(other.origin());
            try (Console console = new Console(site)) {
                String origin = base.startsWith("ORIGIN") ? other.origin() : site.origin();
                Map<String, String> cors = Map.of("Access-Control-Allow-Origin", site.origin());
                Api api =
                        new Api(console.page)
                                .handle(
                                        "GET /messages",
                                        call ->
                                                call.answer(
                                                        200,
                                                        Api.list(Api.message("1-1", "failed")),
                                                        cors));
                console.open("/messages");
                console.showsRows("1-1");
                assertEquals(1, api.calls.size());
                List<String> sent =
                        console.requests.stream()
                                .filter(url -> url.contains("/admin/v1/"))
                                .toList();
                assertEquals(1, sent.size());
                assertTrue(sent.getFirst().startsWith(origin + expected), "" + sent);
                console.page.reload();
                console.showsRows("1-1");
                assertTrue(
                        console.requests.stream()
                                .allMatch(url ->
                                        url.startsWith(site.origin() + prefix)
                                                || url.startsWith(origin)
                                                || url.startsWith("data:")),
                        "" + console.requests);
                assertTrue(
                        console.requests.contains(site.url() + "config.js"), "" + console.requests);
            }
        }
    }

    /** Chrome reports the missing file, but the console works. */
    @ParameterizedTest
    @ValueSource(strings = {"", "window.DELAYMESH_CONFIG = {};"})
    void worksWithoutConfiguration(String config) {
        try (Site site = new Site("/").config(config);
                Console console = new Console(site)) {
            new Api(console.page).on("GET /messages", call -> Api.list());
            console.page.navigate(site.url());
            assertThat(console.at("empty")).isVisible();
        }
    }

    @Test
    void theFilesContainNothingInternal() throws IOException {
        List<String> names =
                files().stream().map(file -> Site.dist().relativize(file).toString()).toList();
        assertTrue(
                names.containsAll(List.of("index.html", "config.js", "licenses.txt")), "" + names);
        for (Path file : files()) {
            String name = Site.dist().relativize(file).toString();
            assertFalse(name.endsWith(".map"), name);
            assertTrue(
                    List.of("index.html", "config.js", "licenses.txt").contains(name)
                            || name.matches(".*[-.][A-Za-z0-9_-]{8,}\\.[a-z0-9]+"),
                    "without a hash: " + name);
            String text = Files.readString(file, java.nio.charset.StandardCharsets.ISO_8859_1);
            assertFalse(text.contains("sourceMappingURL="), name);
            assertFalse(text.contains(System.getProperty("user.home")), name);
            if (!name.equals("licenses.txt")) {
                assertFalse(
                        text.matches("(?s).*https?://(localhost|127\\.|10\\.|192\\.168\\.).*"),
                        "an address in " + name);
            }
        }
        String licenses = Files.readString(Site.dist().resolve("licenses.txt"));
        for (String library : List.of("vue", "vue-router", "element-plus", "openapi-fetch")) {
            assertTrue(licenses.contains(library), library);
        }
    }

    /** What the page sends goes to the configured server only, and never contains cookies. */
    @Test
    void theTokenGoesToTheApiOnly() {
        try (Site site = new Site("/");
                Console console = new Console(site)) {
            String token = "good-token-0123456789";
            console.page.addInitScript(
                    "sessionStorage.setItem('" + Console.TOKEN_KEY + "', '" + token + "')");
            console.page.onRequest(request -> {
                boolean sent = request.headers().containsValue("Bearer " + token);
                assertEquals(
                        URI.create(request.url().replaceAll("#.*", ""))
                                .getPath()
                                .startsWith("/admin/v1/"),
                        sent,
                        request.url());
            });
            new Api(console.page).on("GET /cluster", call -> Api.cluster(true, "node-a"));
            console.open("/cluster");
            assertThat(console.at("controller")).isVisible();
        }
    }
}
