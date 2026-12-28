// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

/** Scenarios E4 and E5: a Leader that does not know that it has been replaced. */
@Execution(ExecutionMode.CONCURRENT)
class FormerLeaderTest {
    private static final String GOOD = "\"destination\": \"a\"";

    private static void delivered(Cluster cluster, List<String> messages, boolean notByTheFirst) {
        Node node = cluster.node(2);
        for (String id : messages) {
            Waiting.until(20, () -> !node.deliveries(id).isEmpty());
        }
        Waiting.sleep(2_000);
        for (String id : messages) {
            List<Delivery> deliveries = node.deliveries(id);
            assertEquals(1, deliveries.size(), deliveries::toString);
            assertEquals(1, deliveries.getFirst().attempt());
            if (notByTheFirst) {
                assertNotEquals(Cluster.id(1), deliveries.getFirst().nodeId());
            }
        }
    }

    @Test
    void e4APausedNodeChangesNothingAfterwards() {
        try (Cluster cluster = new Cluster(3)) {
            Node first = cluster.node(1);
            Node second = cluster.node(2);
            List<String> messages = new ArrayList<>();
            for (int i = 0; i < 80; i++) {
                // Due during the pause, when it ends, and later. The first node knows them all.
                messages.add(first.send(5 + i / 2, GOOD));
            }
            String cancelled = first.send(35, GOOD);
            long paused = System.currentTimeMillis();
            first.pause();
            Report.add("E4", "running", Cluster.since(paused, 12, () -> cluster.takenFrom(1)));
            assertEquals(200, second.cancel(cancelled).status());
            Waiting.sleep(paused + 30_000 - System.currentTimeMillis());
            Map<String, String> leaders = cluster.leaders();
            first.resume();
            for (int i = 0; i < 20; i++) {
                // It still believes to be the Leader. The answer has to be true nevertheless.
                Node.Reply reply = first.submit(3, GOOD, null);
                if (reply.status() == 201) {
                    messages.add(reply.text("message_id"));
                    assertEquals(200, second.find(reply.text("message_id")).status());
                } else {
                    assertEquals(503, reply.status());
                }
            }
            Waiting.until(10, () -> first.submit(3, GOOD, null).status() == 201);
            String last = first.send(60, GOOD);
            assertEquals(200, first.cancel(last).status());
            assertEquals("cancelled", second.find(last).text("status"));

            delivered(cluster, messages, true);
            assertEquals(List.of(), second.deliveries(cancelled));
            assertEquals(leaders, cluster.leaders());
        }
    }

    @Test
    void e5ANodeWithoutEtcdForwardsToTheNewLeader() {
        try (Cluster cluster = new Cluster(3)) {
            // It asks the Leader of another time wheel, so it must not lead all of them.
            cluster.spread();
            Node first = cluster.node(1);
            cluster.refuseEtcd(1, true);
            long cut = System.currentTimeMillis();
            Cluster.since(cut, 12, () -> cluster.takenFrom(1));
            // It learns the new Leader of each time wheel from the first request.
            Waiting.until(10, () -> first.submit(1, GOOD, null).status() == 201);
            List<String> messages = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                Node.Reply reply = first.submit(1, GOOD, null);
                if (reply.status() == 201) {
                    messages.add(reply.text("message_id"));
                }
            }
            assertTrue(messages.size() >= 36, () -> "only " + messages.size() + " of 40");
            delivered(cluster, messages, true);
            Map<String, String> leaders = cluster.leaders();
            cluster.refuseEtcd(1, false);
            Waiting.until(15, () -> cluster.registered(1));
            messages.clear();
            for (int i = 0; i < 10; i++) {
                messages.add(first.send(1, GOOD));
            }
            delivered(cluster, messages, true);
            assertEquals(leaders, cluster.leaders());
        }
    }
}
