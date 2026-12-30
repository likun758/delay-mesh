// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static com.delaymesh.server.TestNode.await;
import static com.delaymesh.server.TestNode.field;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.http.HttpResponse;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The admin API of two nodes, of which the first one leads everything for 30 seconds. */
class AdminIT {
    private static final String TOKEN = "admin-token-for-tests";
    private static TestServices services;
    private static TestNode leader;
    private static TestNode other;

    @BeforeAll
    static void start() {
        services = new TestServices();
        leader = node("node-1").start();
        other = node("node-2").start();
    }

    private static TestNode node(String id) {
        TestNode node = new TestNode(services, "admin", id);
        node.settings.put("DELAYMESH_ADMIN_TOKENS", TOKEN);
        return node;
    }

    @AfterAll
    static void stop() {
        for (AutoCloseable closeable : new AutoCloseable[] {other, leader, services}) {
            if (closeable != null) {
                assertDoesNotThrow(closeable::close);
            }
        }
    }

    private static JsonNode admin(TestNode node, String method, String path, String body) {
        HttpResponse<String> response = node.admin(method, "/admin/v1" + path, body, TOKEN);
        assertEquals(200, response.statusCode(), response.body());
        return JsonMapper.shared().readTree(response.body());
    }

    private static String submit(String tag, int delay, String sinkConfig) {
        HttpResponse<String> created =
                other.submit(
                        """
                        {"delay_seconds": %d, "sink_type": "test", "business_tag": "%s",
                         "sink_config": %s, "payload": "cHJpdmF0ZQ=="}
                        """
                                .formatted(delay, tag, sinkConfig),
                        null);
        assertEquals(201, created.statusCode(), created.body());
        return field(created, "message_id");
    }

    private static List<String> ids(JsonNode page) {
        return page.get("items")
                .valueStream()
                .map(item -> item.get("message_id").stringValue())
                .toList();
    }

    @Test
    void listsMessagesPageByPage() {
        String first = submit("pages", 600, "{\"destination\": \"a\"}");
        String second = submit("pages", 700, "{\"destination\": \"a\"}");
        String path = "/messages?limit=1&status=pending&business_tag=pages";
        await(() ->
                ids(admin(leader, "GET", path.replace("=1&", "=9&"), null))
                        .equals(List.of(second, first)));

        JsonNode page = admin(other, "GET", path, null);
        assertEquals(List.of(second), ids(page));
        assertTrue(page.get("has_more").booleanValue());
        // Another node can continue.
        String cursor = "&cursor=" + page.get("next_cursor").stringValue();
        assertEquals(List.of(first), ids(admin(leader, "GET", path + cursor, null)));
    }

    @Test
    void deliversAFailedMessageAgain() {
        String id = submit("failing", 1, "{\"destination\": \"a\", \"permanent_failure\": true}");
        await(() -> attempts(id).size() == 1);
        assertEquals("failed", attempts(id).get(0).get("result").stringValue());
        await(() ->
                ids(admin(other, "GET", "/messages?status=failed&business_tag=failing", null))
                        .equals(List.of(id)));

        JsonNode results =
                admin(
                                other,
                                "POST",
                                "/messages/redeliver",
                                "{\"message_ids\": [\"%s\", \"1-1\"]}".formatted(id))
                        .get("results");
        assertEquals("redelivered", results.get(0).get("result").stringValue());
        assertTrue(results.get(0).get("error_code").isNull());
        assertEquals("MESSAGE_NOT_FOUND", results.get(1).get("error_code").stringValue());
        await(() -> attempts(id).size() == 2);
        assertEquals(2, attempts(id).get(0).get("attempt").intValue());
    }

    private static JsonNode attempts(String id) {
        JsonNode detail = admin(other, "GET", "/messages/" + id, null);
        assertFalse(detail.toString().contains("cHJpdmF0ZQ"));
        assertFalse(detail.toString().contains("destination"));
        return detail.get("attempts");
    }

    @Test
    void cancelsAsTheBusinessApiDoes() {
        String id = submit("cancelled", 600, "{\"destination\": \"a\"}");
        assertEquals(
                "cancelled",
                admin(other, "DELETE", "/messages/" + id, null).get("status").stringValue());
        HttpResponse<String> repeated =
                leader.admin("DELETE", "/admin/v1/messages/" + id, null, TOKEN);
        assertEquals(409, repeated.statusCode());
        assertEquals("MESSAGE_STATE_CONFLICT", field(repeated, "code"));
    }

    @Test
    void showsAndShrinksTheCluster() {
        await(() -> admin(other, "GET", "/cluster", null).get("nodes").size() == 2);
        JsonNode timeWheels = admin(other, "GET", "/timewheels", null);
        assertTrue(timeWheels.get("connected").booleanValue());
        assertFalse(timeWheels.get("items").isEmpty());
        timeWheels.get("items").forEach(item -> assertTrue(item.get("pending").isNumber()));

        // Both nodes reach the Controller, on whichever node it runs.
        for (TestNode node : List.of(leader, other)) {
            HttpResponse<String> wrong =
                    node.admin("POST", "/admin/v1/timewheels/shrink", "{\"node_count\": 1}", TOKEN);
            assertEquals(409, wrong.statusCode(), wrong.body());
            assertEquals("NODE_COUNT_MISMATCH", field(wrong, "code"));
        }
    }

    @Test
    void requiresTheToken() {
        assertEquals(
                401,
                other.admin("GET", "/admin/v1/cluster", null, "another-token-for-tests")
                        .statusCode());
    }

    @Test
    void measuresTheQueriesAsRequestsToTheStorage() {
        admin(other, "GET", "/messages", null);
        String metrics = other.management("/metrics").body();
        assertTrue(metrics.contains("operation=\"list\""), metrics);
        assertFalse(metrics.contains("operation=\"queries\""), metrics);
    }
}
