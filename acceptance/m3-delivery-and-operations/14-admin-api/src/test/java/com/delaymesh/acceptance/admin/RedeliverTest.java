// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;

/** Check 7 of the spec. */
class RedeliverTest {
    static Node.Reply redeliver(Node node, List<String> ids) {
        String list = ids.stream().map(id -> '"' + id + '"').collect(Collectors.joining(","));
        return node.admin("POST", "/messages/redeliver", "{\"message_ids\": [" + list + "]}");
    }

    @Test
    @Timeout(400)
    void eachMessageHasItsOwnResult() {
        String cluster = Node.cluster();
        try (Receiver receiver = new Receiver();
                Node a = new Node(cluster, "a").start().ready();
                Node b = new Node(cluster, "b").start().ready()) {
            ClusterTest.awaitTimeWheels(a, 8);
            List<String> failed = new ArrayList<>();
            for (int i = 0; i < 90; i++) {
                failed.add(a.send(1, receiver.config("/reject")));
            }
            List<String> delivered = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                delivered.add(a.send(1, receiver.config("/ok")));
            }
            for (String id : failed) {
                Waiting.until(20, () -> a.status(id).equals("failed"));
            }
            for (String id : delivered) {
                Waiting.until(20, () -> a.status(id).equals("delivered"));
            }
            receiver.accepting = true;
            List<String> all = new ArrayList<>(failed);
            all.addAll(delivered);
            all.addAll(List.of("1-1", "2-2", "999-5", "x", "1-x"));
            Collections.shuffle(all, new Random(1));

            Node.Reply reply = redeliver(b, all);
            assertEquals(200, reply.status(), () -> "" + reply.body());
            JsonNode results = reply.body().get("results");
            assertEquals(100, results.size());
            for (int i = 0; i < 100; i++) {
                String id = all.get(i);
                JsonNode result = results.get(i);
                assertEquals(id, Node.text(result, "message_id"));
                String error =
                        failed.contains(id)
                                ? null
                                : delivered.contains(id)
                                        ? "MESSAGE_STATE_CONFLICT"
                                        : "MESSAGE_NOT_FOUND";
                assertEquals(error, Node.text(result, "error_code"));
                assertEquals(
                        error == null ? "redelivered" : "rejected", Node.text(result, "result"));
            }
            for (String id : failed) {
                Waiting.until(20, () -> b.status(id).equals("delivered"));
                assertEquals(
                        List.of(1, 2),
                        receiver.of(id).stream().map(Receiver.Request::attempt).toList());
                JsonNode attempts = b.get("/messages/" + id).get("attempts");
                assertEquals(2, attempts.size());
                assertEquals(2, attempts.get(0).get("attempt").intValue());
                assertEquals("success", Node.text(attempts.get(0), "result"));
                assertEquals("failed", Node.text(attempts.get(1), "result"));
            }
            for (String id : delivered) {
                assertEquals(1, receiver.of(id).size());
            }
            List<JsonNode> logged = b.log("admin.redelivered");
            assertEquals(100, logged.size());
            for (JsonNode entry : logged) {
                String id = Node.text(entry, "message_id");
                assertTrue(all.contains(id), "" + entry);
                assertEquals(failed.contains(id), "redelivered".equals(Node.text(entry, "result")));
            }
            assertTrue(logged.stream().allMatch(entry -> Node.text(entry, "request_id") != null));
        }
    }
}
