// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import tools.jackson.databind.JsonNode;

/** Checks 2 to 5 of the spec. */
class ListTest {
    private static final long HOUR = 3_600_000;
    private static final String CONFIG = "{\"url\": \"http://127.0.0.1:1/\"}";

    private static String body(long deliverAt, String tag) {
        return """
        {"deliver_at": %d, "sink_type": "http", "sink_config": %s, "business_tag": "%s"}
        """
                .formatted(deliverAt, CONFIG, tag);
    }

    /** A busy computer may reject a request. The key prevents a second message. */
    private static String submitUntilAccepted(Node node, long deliverAt) {
        String key = UUID.randomUUID().toString();
        for (int i = 0; i < 20; i++) {
            Node.Reply reply = node.submit(body(deliverAt, "load"), "Idempotency-Key", key);
            if (reply.status() < 300) {
                return Node.text(reply.body(), "message_id");
            }
            assertEquals(503, reply.status(), () -> "" + reply.body());
            Waiting.sleep(500);
        }
        throw new AssertionError("the message is never accepted");
    }

    /** Submits messages, and returns their IDs. */
    private static Set<String> submit(Node node, int count, long from, int same) {
        Set<String> ids = ConcurrentHashMap.newKeySet();
        Semaphore permits = new Semaphore(64);
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                long deliverAt = i < same ? from : from + i * 30L;
                permits.acquireUninterruptibly();
                threads.execute(() -> {
                    try {
                        ids.add(submitUntilAccepted(node, deliverAt));
                    } finally {
                        permits.release();
                    }
                });
            }
        }
        assertEquals(count, ids.size());
        return ids;
    }

    @Test
    @Timeout(600)
    void allPagesTogetherAreComplete() throws InterruptedException {
        try (Node node = new Node(Node.cluster(), "a").start().ready()) {
            // Due in the next two hours, so that lost entries are written again.
            long from = System.currentTimeMillis() + HOUR / 2;
            Set<String> expected = submit(node, 100_000, from, 3_000);
            String query = "limit=100&from=" + from + "&to=" + (from + 2 * HOUR);
            Waiting.until(200, () -> node.get(query(query)).get("items").size() == 100);
            Waiting.until(
                    200, () -> new HashSet<>(Pages.ids(Pages.all(node, query))).equals(expected));

            AtomicBoolean ended = new AtomicBoolean();
            AtomicInteger added = new AtomicInteger();
            Thread more =
                    Thread.startVirtualThread(() -> {
                        for (int i = 0; !ended.get(); i++) {
                            submitUntilAccepted(node, from + i % 3 * 1_000_000L);
                            added.incrementAndGet();
                        }
                    });
            List<String> found = Pages.ids(Pages.all(node, query));
            assertTrue(more.isAlive() && added.get() > 0, "nothing has been submitted");
            ended.set(true);
            more.join();
            Set<String> unique = new HashSet<>(found);
            assertEquals(found.size(), unique.size(), "some messages are listed twice");
            assertTrue(unique.containsAll(expected), "some messages are missing");
        }
    }

    private static String query(String parameters) {
        return "/messages?" + parameters;
    }

    @Test
    void oneRequestExaminesALimitedNumberOfMessages() {
        try (Node node = new Node(Node.cluster(), "a").start().ready()) {
            long from = System.currentTimeMillis() + HOUR / 2;
            submit(node, 7_000, from, 0);
            String range = "limit=100&from=" + from + "&to=" + (from + 2 * HOUR);
            Waiting.until(100, () -> Pages.all(node, range).size() == 7_000);

            String filter = "&business_tag=nobody";
            JsonNode first = node.get(query(range + filter));
            assertEquals(0, first.get("items").size());
            assertTrue(first.get("has_more").booleanValue());
            String cursor = "&cursor=" + first.get("next_cursor").stringValue();
            // The cursor is behind the last of the 5,000 that have been examined.
            submitOne(node, from + 30_000, "nobody", range);
            JsonNode second = node.get(query(range + filter + cursor));
            assertEquals(1, second.get("items").size());
            assertTrue(!second.get("has_more").booleanValue());
        }
    }

    /** Submits a message that only the second page can contain. */
    private static void submitOne(Node node, long deliverAt, String tag, String range) {
        String id = node.submit(body(deliverAt, tag)).id();
        Waiting.until(100, () -> Pages.ids(Pages.all(node, range)).contains(id));
    }

    @Test
    void failedMessagesAreListedWithoutDelay() {
        try (Receiver receiver = new Receiver();
                Node node = new Node(Node.cluster(), "a").start().ready()) {
            long start = System.currentTimeMillis();
            Set<String> ids = ConcurrentHashMap.newKeySet();
            try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < 100; i++) {
                    long delay = 1 + i % 5;
                    threads.execute(() -> ids.add(node.send(delay, receiver.config("/reject"))));
                }
            }
            assertEquals(100, ids.size());
            Set<String> failed = new HashSet<>();
            while (failed.size() < 100) {
                // What has failed before the request must be in the list, and nothing else.
                Set<String> before = withStatusFailed(node, ids);
                Set<String> listed = failed(node);
                assertTrue(listed.containsAll(before), "some failed messages are missing");
                failed = withStatusFailed(node, ids);
                assertTrue(failed.containsAll(listed), "some messages have not failed");
                assertTrue(System.currentTimeMillis() < start + 60_000, "not all have failed");
            }
            assertEquals(ids, failed(node));
            receiver.accepting = true;
            List<String> chosen = new ArrayList<>(failed).subList(0, 30);
            assertEquals(200, RedeliverTest.redeliver(node, chosen).status());
            chosen.forEach(failed::remove);
            assertEquals(failed, failed(node));
        }
    }

    private static Set<String> withStatusFailed(Node node, Set<String> ids) {
        Set<String> found = new HashSet<>();
        for (String id : ids) {
            if (node.status(id).equals("failed")) {
                found.add(id);
            }
        }
        return found;
    }

    private static Set<String> failed(Node node) {
        List<JsonNode> found = Pages.all(node, "status=failed&limit=20");
        found.forEach(message -> assertEquals("failed", Node.text(message, "status")));
        Set<String> ids = new HashSet<>(Pages.ids(found));
        assertEquals(found.size(), ids.size());
        return ids;
    }

    /** Nothing is due before the index works again. */
    @Test
    @Timeout(400)
    void lostEntriesAreWrittenAgain() {
        String cluster = Node.cluster();
        try (Node node = new Node(cluster, "a").start().ready()) {
            long deliverAt = System.currentTimeMillis() + HOUR / 2;
            List<String> keys = spoil(cluster, deliverAt);
            Set<String> ids = new HashSet<>();
            for (int i = 0; i < 200; i++) {
                ids.add(node.submit(body(deliverAt, "lost")).id());
            }
            Waiting.sleep(5_000);
            keys.forEach(key -> Services.redis("DEL", key));
            String range = "from=" + deliverAt + "&to=" + (deliverAt + 1);
            Waiting.until(120, () -> new HashSet<>(Pages.ids(Pages.all(node, range))).equals(ids));
        }
    }

    /** Puts values of another type where the index of an hour belongs. */
    static List<String> spoil(String cluster, long deliverAt) {
        String hour =
                DateTimeFormatter.ofPattern("yyyyMMddHH")
                        .withZone(ZoneOffset.UTC)
                        .format(Instant.ofEpochMilli(deliverAt));
        List<String> keys = new ArrayList<>();
        for (int shard = 0; shard < 16; shard++) {
            String key = "delaymesh:" + cluster + ":adm:{" + hour + ":" + shard + "}:0";
            assertEquals("OK", Services.redis("SET", key, "spoiled").strip());
            keys.add(key);
        }
        return keys;
    }

    /** The default range is another one for each request. */
    @Test
    void aCursorBelongsToItsFilters() {
        try (Node node = new Node(Node.cluster(), "a").start().ready()) {
            for (int i = 0; i < 5; i++) {
                node.submit(body(System.currentTimeMillis() + HOUR, "mine")).id();
            }
            String filter = "/messages?limit=2&business_tag=mine";
            Waiting.until(100, () -> Pages.all(node, "business_tag=mine").size() == 5);
            String cursor = node.get(filter).get("next_cursor").stringValue();
            assertTrue(Pattern.matches("[A-Za-z0-9_-]+", cursor), cursor);
            Waiting.sleep(50);
            assertEquals(2, node.get(filter + "&cursor=" + cursor).get("items").size());
            for (String wrong :
                    List.of(
                            "/messages?limit=2&cursor=" + cursor,
                            "/messages?limit=2&business_tag=other&cursor=" + cursor,
                            filter + "&status=pending&cursor=" + cursor,
                            filter + "&from=1&cursor=" + cursor,
                            filter + "&cursor=" + cursor.substring(1),
                            filter + "&cursor=x")) {
                Node.Reply reply = node.admin("GET", wrong, null);
                assertEquals(400, reply.status(), wrong);
                assertEquals("INVALID_CURSOR", Node.text(reply.body(), "code"), wrong);
            }
        }
    }
}
