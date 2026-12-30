// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import tools.jackson.databind.JsonNode;

/** Check 6 of the spec. Measures times, so nothing else runs meanwhile. */
@Isolated
class IsolationTest {
    private static final long HOUR = 3_600_000;

    @Test
    @Timeout(400)
    void queriesAndABrokenIndexDoNotDelayMessages() throws InterruptedException {
        String cluster = Node.cluster();
        try (Receiver receiver = new Receiver();
                Node node = new Node(cluster, "a").start().ready()) {
            long later = System.currentTimeMillis() + 3 * HOUR;
            for (int i = 0; i < 6_000; i++) {
                node.send(3 * HOUR / 1_000, receiver.config("/ok"));
            }
            // Nothing can be written for the messages that follow.
            ListTest.spoil(cluster, System.currentTimeMillis());
            ListTest.spoil(cluster, System.currentTimeMillis() + HOUR);

            AtomicBoolean ended = new AtomicBoolean();
            AtomicInteger answered = new AtomicInteger();
            AtomicInteger rejected = new AtomicInteger();
            AtomicInteger failed = new AtomicInteger();
            List<Thread> readers = new ArrayList<>();
            String query = "/messages?business_tag=nobody&from=" + (later - HOUR);
            for (int i = 0; i < 40; i++) {
                readers.add(
                        Thread.startVirtualThread(() -> {
                            while (!ended.get()) {
                                int status = node.admin("GET", query, null).status();
                                (status == 200 ? answered : status == 503 ? rejected : failed)
                                        .incrementAndGet();
                            }
                        }));
            }
            List<String> ids = new ArrayList<>();
            List<Long> submissions = new ArrayList<>();
            for (int i = 0; i < 1_000; i++) {
                long start = System.nanoTime();
                ids.add(node.send(2, receiver.config("/ok")));
                submissions.add((System.nanoTime() - start) / 1_000_000);
            }
            for (String id : ids) {
                Waiting.until(20, () -> !receiver.of(id).isEmpty());
            }
            assertTrue(readers.stream().allMatch(Thread::isAlive), "a query has not returned");
            ended.set(true);
            for (Thread reader : readers) {
                reader.join();
            }
            assertEquals(0, failed.get());
            assertTrue(answered.get() > 0, "all queries were rejected: " + rejected);
            assertMostlyFast(submissions);
            List<Long> deliveries = new ArrayList<>();
            for (String id : ids) {
                JsonNode detail = node.get("/messages/" + id);
                long due = detail.get("message").get("deliver_at").longValue();
                JsonNode first = detail.get("attempts").get(0);
                deliveries.add(first.get("started_at").longValue() - due);
            }
            assertMostlyFast(deliveries);
            assertEquals(1_000, ids.size());
        }
    }

    /**
     * The queries read a lot. On a computer where Docker forwards the ports slowly, this alone
     * delays single requests, although they use other connections.
     */
    private static void assertMostlyFast(List<Long> millis) {
        List<Long> sorted = millis.stream().sorted().toList();
        long most = sorted.get(sorted.size() * 95 / 100);
        assertTrue(most < 1_000, "95 % have taken up to " + most + " ms");
        assertTrue(sorted.getLast() < 3_000, "the slowest has taken " + sorted.getLast() + " ms");
    }
}
