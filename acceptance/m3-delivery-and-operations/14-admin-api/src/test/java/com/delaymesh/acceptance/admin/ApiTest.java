// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

/** Checks 1, 10 and 11 of the spec. */
class ApiTest {
    private static final String LIST = "/messages";
    private static final String ONE = "/messages/{message_id}";
    private static final String REDELIVER = "/messages/redeliver";
    private static final String SHRINK = "/timewheels/shrink";

    private final List<String> bodies = new ArrayList<>();

    private Node.Reply check(
            Node node, int status, String method, String template, String path, String body) {
        Node.Reply reply = node.admin(method, path, body);
        assertEquals(status, reply.status(), () -> method + " " + path + ": " + reply.body());
        OpenApi.check(method, "/admin/v1" + template, reply);
        bodies.add(reply.body().toString());
        return reply;
    }

    private void rejects(Node node, String method, String template, String path, String body) {
        Node.Reply reply = check(node, 400, method, template, path, body);
        assertEquals("INVALID_ARGUMENT", Node.text(reply.body(), "code"), path + " " + body);
    }

    @Test
    void theResponsesAreDocumentedAndContainNothingSecret() {
        try (Receiver receiver = new Receiver();
                Node node = new Node(Node.cluster(), "a").start().ready()) {
            String config =
                    receiver.config("/reject/secret-path")
                            .replace("}", ", \"headers\": {\"X-Key\": \"secret-header\"}}");
            String payload = "c2VjcmV0LXBheWxvYWQ=";
            String key = "secret-idempotency-key";
            String failed = node.submit(Node.body(1, config, payload), "Idempotency-Key", key).id();
            String pending = node.submit(Node.body(600, config, payload)).id();
            Waiting.until(20, () -> node.status(failed).equals("failed"));
            Waiting.until(100, () -> Pages.all(node, "").size() == 2);

            check(node, 200, "GET", LIST, LIST, null);
            check(node, 200, "GET", LIST, LIST + "?status=failed&sink_type=http&limit=1", null);
            check(node, 200, "GET", ONE, "/messages/" + failed, null);
            check(node, 200, "DELETE", ONE, "/messages/" + pending, null);
            check(node, 409, "DELETE", ONE, "/messages/" + pending, null);
            check(node, 200, "POST", REDELIVER, REDELIVER, ids(List.of(failed, "1-1")));
            check(node, 200, "GET", "/timewheels", "/timewheels", null);
            check(node, 200, "POST", SHRINK, SHRINK, "{\"node_count\": 1}");
            check(node, 409, "POST", SHRINK, SHRINK, "{\"node_count\": 2}");
            check(node, 200, "GET", "/cluster", "/cluster", null);
            for (String id : List.of("1-1", "x")) {
                check(node, 404, "GET", ONE, "/messages/" + id, null);
                check(node, 404, "DELETE", ONE, "/messages/" + id, null);
            }

            assertEquals(
                    List.of("message_id", "request_id", "result"),
                    fields(node.log("admin.cancelled").get(0)));
            assertEquals(pending, Node.text(node.log("admin.cancelled").get(0), "message_id"));
            assertEquals("cancelled", Node.text(node.log("admin.cancelled").get(0), "result"));
            assertEquals(
                    List.of("request_id", "result", "tw_ids"),
                    fields(node.log("admin.shrunk").get(0)));

            long week = 7 * 86_400_000L;
            for (String query :
                    List.of(
                            "limit=0",
                            "limit=101",
                            "limit=x",
                            "from=2&to=2",
                            "from=0&to=" + (week + 1),
                            "status=unknown")) {
                rejects(node, "GET", LIST, LIST + "?" + query, null);
            }
            check(node, 200, "GET", LIST, LIST + "?from=0&to=" + week, null);
            rejects(node, "POST", REDELIVER, REDELIVER, ids(List.of()));
            rejects(node, "POST", REDELIVER, REDELIVER, ids(List.of("1-1", "1-1")));
            rejects(node, "POST", REDELIVER, REDELIVER, ids(Collections.nCopies(101, "1-1")));
            rejects(node, "POST", REDELIVER, REDELIVER, "{");
            rejects(node, "POST", SHRINK, SHRINK, "{}");
            rejects(node, "POST", SHRINK, SHRINK, "{\"node_count\": 0}");

            String large = "{\"message_ids\": [\"" + "1".repeat(16 * 1024) + "\"]}";
            Node.Reply tooLarge = check(node, 413, "POST", REDELIVER, REDELIVER, large);
            assertEquals("PAYLOAD_TOO_LARGE", Node.text(tooLarge.body(), "code"));
            HttpRequest.Builder text =
                    HttpRequest.newBuilder(node.managementUri("/admin/v1" + SHRINK))
                            .header("Content-Type", "text/plain")
                            .POST(BodyPublishers.ofString("{\"node_count\": 1}"));
            Node.Reply wrongType = Node.reply(Node.send(text));
            assertEquals(415, wrongType.status());
            OpenApi.check("POST", "/admin/v1" + SHRINK, wrongType);

            String all = String.join("\n", bodies) + node.output();
            for (String secret :
                    List.of("secret-", payload, "X-Key", "idempotency_hash", "trace_parent")) {
                assertFalse(all.contains(secret), secret);
            }
            assertFalse(String.join("\n", bodies).contains("\"destination\""));
        }
    }

    private static List<String> fields(JsonNode entry) {
        return Stream.of("message_id", "request_id", "result", "tw_ids")
                .filter(name -> entry.hasNonNull(name))
                .toList();
    }

    private static String ids(List<String> ids) {
        String list = ids.isEmpty() ? "" : '"' + String.join("\", \"", ids) + '"';
        return "{\"message_ids\": [" + list + "]}";
    }

    @Test
    void theTokensOfTheTwoApisAreSeparate() {
        String business = "business-token-0123";
        String second = "business-token-4567";
        String admin = "Admin-token-01234567";
        try (Node node =
                new Node(Node.cluster(), "a")
                        .with("DELAYMESH_API_TOKENS", business + " , " + second)
                        .with("DELAYMESH_ADMIN_TOKENS", admin)
                        .start()
                        .ready()) {
            for (String token : List.of(business, second)) {
                assertEquals(404, find(node, "Bearer " + token).status());
                assertEquals(404, find(node, "bearer " + token).status());
                assertUnauthorized(cluster(node, "Bearer " + token));
            }
            assertEquals(200, cluster(node, "Bearer " + admin).status());
            assertUnauthorized(find(node, "Bearer " + admin));
            for (String wrong :
                    List.of(
                            admin,
                            "Basic " + admin,
                            "Bearer",
                            "Bearer " + admin.toLowerCase(),
                            "Bearer " + admin + "x",
                            "Bearer " + admin.substring(1),
                            "Bearer " + admin + "," + admin)) {
                assertUnauthorized(cluster(node, wrong));
            }
            assertUnauthorized(node.admin("GET", "/cluster", null));
            assertUnauthorized(node.admin("GET", "/nothing", null));
            // Not even a wrong body is read before.
            assertUnauthorized(node.submit("{"));
            assertEquals(200, node.management("/metrics").statusCode());
            assertEquals(200, node.management("/health").statusCode());
            for (String part : List.of("business-token", "dmin-token")) {
                assertFalse(node.output().contains(part), part);
            }
            assertFalse(node.output().contains("DELAYMESH_API_TOKENS"));
        }
    }

    private static Node.Reply find(Node node, String authorization) {
        return Node.reply(
                Node.send(
                        node.request("/api/v1/messages/1-1")
                                .header("Authorization", authorization)));
    }

    private static Node.Reply cluster(Node node, String authorization) {
        return node.admin("GET", "/cluster", null, "Authorization", authorization);
    }

    private static void assertUnauthorized(Node.Reply reply) {
        assertEquals(401, reply.status());
        assertEquals("UNAUTHORIZED", Node.text(reply.body(), "code"));
        assertEquals("Bearer", reply.headers().firstValue("WWW-Authenticate").orElse(null));
        assertTrue(reply.headers().firstValue("X-Request-Id").isPresent());
    }

    @Test
    void aMissingTokenIsReportedAtTheStart() {
        try (Node node = new Node(Node.cluster(), "a").start().ready()) {
            for (String name : List.of("DELAYMESH_API_TOKENS", "DELAYMESH_ADMIN_TOKENS")) {
                assertTrue(
                        node.log().stream()
                                .anyMatch(entry ->
                                        "WARN".equals(Node.text(entry, "level"))
                                                && Node.text(entry, "message").contains(name)),
                        name);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "DELAYMESH_API_TOKENS=too-short-Pw31",
                "DELAYMESH_ADMIN_TOKENS=long-enough-token-Pw31,",
                "DELAYMESH_ADMIN_TOKENS=long-enough token-Pw31",
                "DELAYMESH_ADMIN_CORS_ORIGINS=*",
                "DELAYMESH_ADMIN_CORS_ORIGINS=https://a.example/Pw31",
            })
    void aWrongSettingPreventsTheStart(String setting) {
        int end = setting.indexOf('=');
        String name = setting.substring(0, end);
        try (Node node =
                new Node(Node.cluster(), "a").with(name, setting.substring(end + 1)).start()) {
            assertNotEquals(0, node.exit(30));
            assertTrue(node.output().contains(name), node.output());
            assertFalse(node.output().contains("Pw31"), node.output());
        }
    }

    @Test
    void onlyKnownOriginsMayReadTheAdminApi() {
        String origin = "https://console.example";
        try (Node node =
                new Node(Node.cluster(), "a")
                        .with("DELAYMESH_ADMIN_CORS_ORIGINS", origin)
                        .with("DELAYMESH_ADMIN_TOKENS", "admin-token-01234567")
                        .start()
                        .ready()) {
            Node.Reply accepted = preflight(node, origin);
            // Otherwise a browser does not send the request itself.
            assertTrue(accepted.status() == 200 || accepted.status() == 204, "" + accepted);
            assertEquals(origin, allowed(accepted));
            assertEquals(null, allowed(preflight(node, "https://other.example")));
            // It may be a page of the same origin behind a proxy.
            Node.Reply other =
                    node.admin(
                            "POST",
                            REDELIVER,
                            ids(List.of("1-1")),
                            "Origin",
                            "https://other.example",
                            "Authorization",
                            "Bearer admin-token-01234567");
            assertEquals(200, other.status(), () -> "" + other.body());
            assertEquals(null, allowed(other));
            // The page has to be able to read why it is refused.
            assertEquals(origin, allowed(node.admin("GET", "/cluster", null, "Origin", origin)));
            assertEquals(
                    null,
                    allowed(
                            Node.reply(
                                    Node.send(
                                            node.request("/api/v1/messages/1-1")
                                                    .header("Origin", origin)))));
        }
    }

    private static Node.Reply preflight(Node node, String origin) {
        return node.admin(
                "OPTIONS",
                "/messages/redeliver",
                null,
                "Origin",
                origin,
                "Access-Control-Request-Method",
                "POST",
                "Access-Control-Request-Headers",
                "authorization,content-type,x-request-id");
    }

    private static String allowed(Node.Reply reply) {
        assertTrue(
                reply.headers().firstValue("Access-Control-Allow-Credentials").isEmpty(),
                "cookies are allowed");
        return reply.headers().firstValue("Access-Control-Allow-Origin").orElse(null);
    }
}
