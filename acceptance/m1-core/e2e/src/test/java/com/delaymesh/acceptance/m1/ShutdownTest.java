// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdStore;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Check 12 of iteration 09: a node that is stopped finishes its deliveries first. */
class ShutdownTest {
    private static boolean registered(EtcdStore etcd) {
        return etcd.readAll().entries().containsKey("nodes/node-1");
    }

    @Test
    void anotherNodeDoesNotRepeatRunningDeliveries() {
        String cluster = Node.cluster();
        try (Node first = new Node(cluster, "node-1").start().ready();
                Node second = new Node(cluster, "node-2").start().ready();
                EtcdStore etcd = Services.etcd(cluster)) {
            // The first node leads all time wheels, because it was alone when they were created.
            List<String> running = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                running.add(first.send(1, "\"destination\": \"a\", \"response_millis\": 8000"));
            }
            String next = first.send(15, "\"destination\": \"a\"");
            for (String id : running) {
                Waiting.until(8, () -> first.find(id).text("status").equals("delivering"));
            }
            first.terminate();
            Waiting.sleep(3_000);
            assertTrue(first.alive(), first::log);
            assertTrue(registered(etcd), "would be delivered again by the other node");
            first.exit(25);
            assertTrue(!registered(etcd), "is still registered");
            for (String id : running) {
                assertEquals("delivered", second.find(id).text("status"));
                List<Integer> attempts =
                        second.deliveries(id).stream().map(Delivery::attempt).toList();
                assertEquals(List.of(1), attempts);
            }
            Waiting.until(20, () -> second.deliveries(next).size() == 1);
            assertEquals("node-2", second.deliveries(next).getFirst().nodeId());
        }
    }
}
