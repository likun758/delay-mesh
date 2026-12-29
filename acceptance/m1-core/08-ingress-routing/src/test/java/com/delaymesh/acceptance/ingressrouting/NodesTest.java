// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.StoragePlugin;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 3 to 8 with real nodes, Redis and ETCD. */
class NodesTest {
    private static final String BODY =
            "{\"delay_seconds\":600,\"sink_type\":\"test\",\"sink_config\":{\"destination\":\"a\"}}";

    private static Map<String, String> leaders(String cluster) {
        try (EtcdStore etcd = Services.etcd(cluster)) {
            Map<String, String> found = new HashMap<>();
            etcd.readAll().entries().values().stream()
                    .filter(entry -> entry.key().startsWith("timewheels/"))
                    .forEach(entry ->
                            found.put(
                                    entry.key().substring("timewheels/".length()),
                                    TimeWheelRecord.parse(entry.value()).leader()));
            return found;
        }
    }

    private static String twId(String messageId) {
        return MessageRef.parse(messageId).twId();
    }

    @Test
    void everyNodeAcceptsEveryRequest() throws Exception {
        String cluster = Node.cluster();
        try (Node first = new Node(cluster, "node-1").start().ready();
                Node second = new Node(cluster, "node-2").start().ready()) {
            Map<String, String> leaders = shareTimeWheels(cluster);
            Set<String> used = new HashSet<>();
            for (int i = 0; i < 200 && used.size() < 2; i++) {
                String id = first.submit(BODY).text("message_id");
                used.add(leaders.get(twId(id)));
                assertEquals("pending", second.find(id).text("status"));
                assertEquals(200, (i % 2 == 0 ? first : second).cancel(id).status());
                assertEquals("cancelled", first.find(id).text("status"));
            }
            assertEquals(Set.of("node-1", "node-2"), used, "the Leaders are not on both nodes");
            oneMessagePerKey(first, second);
        }
    }

    /** Check 3. */
    private static void oneMessagePerKey(Node first, Node second) throws Exception {
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Node.Reply>> replies = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                Node node = i % 2 == 0 ? first : second;
                replies.add(threads.submit(() -> node.submit(BODY, "same")));
            }
            Set<Object> bodies = new HashSet<>();
            int created = 0;
            for (Future<Node.Reply> reply : replies) {
                bodies.add(reply.get().body());
                created += reply.get().status() == 201 ? 1 : 0;
            }
            assertEquals(1, bodies.size());
            assertEquals(1, created);
        }
    }

    /** Checks 4 and 5. */
    @Test
    void continuesInterruptedSubmissions() {
        String cluster = Node.cluster();
        String body =
                "{\"delay_seconds\":30,\"sink_type\":\"test\",\"payload\":\"aGVsbG8=\","
                        + "\"sink_config\":{\"destination\": \"a\", \"fail_times\": 1}}";
        String fingerprint = "a9656a080b3182e4f28877fdef6687cecbbf1eb39ff6bfbc8efdbda841cfbd5b";
        try (Node node = new Node(cluster, "node-1").start().ready();
                StoragePlugin storage = Services.storage(cluster)) {
            long recent = System.currentTimeMillis() + 60_000;
            storage.reserve(
                    new IdempotencyRecord(Fixture.sha256("recent"), "1-77", recent, fingerprint));
            Node.Reply continued = node.submit(body, "recent");
            assertEquals(201, continued.status());
            assertEquals("1-77", continued.text("message_id"));
            assertEquals(recent, continued.body().get("deliver_at").longValue());

            long now = System.currentTimeMillis();
            long old = now - Duration.ofDays(6).toMillis() - 1_000;
            storage.reserve(new IdempotencyRecord(Fixture.sha256("old"), "1-78", old, fingerprint));
            Node.Reply replaced = node.submit(body, "old");
            assertEquals(201, replaced.status());
            assertNotEquals("1-78", replaced.text("message_id"));
            long deliverAt = replaced.body().get("deliver_at").longValue();
            assertTrue(deliverAt >= now && deliverAt <= System.currentTimeMillis());
            Node.Reply repeated = node.submit(body, "old");
            assertEquals(200, repeated.status());
            // The message is due. Its status depends on how far its delivery is.
            assertEquals(replaced.text("message_id"), repeated.text("message_id"));
            assertEquals(deliverAt, repeated.body().get("deliver_at").longValue());

            node.cancel("1-77");
            Node.Reply cancelled = node.submit(body, "recent");
            assertEquals(200, cancelled.status());
            assertEquals("cancelled", cancelled.text("status"));
        }
    }

    /** Check 7: node-1 cannot see that a time wheel has moved from node-2 to node-3. */
    @Test
    void findsTheNewLeaderWithoutEtcd() throws IOException {
        String cluster = Node.cluster();
        try (TcpProxy proxy = new TcpProxy(Services.etcdPort());
                EtcdStore etcd = Services.etcd(cluster);
                Node first =
                        new Node(cluster, "node-1")
                                .with(
                                        "DELAYMESH_ETCD_ENDPOINTS",
                                        "http://127.0.0.1:" + proxy.port())
                                .start();
                Node second = new Node(cluster, "node-2").start();
                Node third = new Node(cluster, "node-3").start()) {
            first.ready();
            second.ready();
            third.ready();
            // Whichever node was ready first has taken all time wheels.
            String moved = "1";
            move(etcd, moved, "node-2");
            awaitRunning(etcd);
            List<String> ids = new ArrayList<>();
            while (ids.size() < 3) {
                String id = first.submit(BODY).text("message_id");
                if (twId(id).equals(moved)) {
                    ids.add(id);
                }
            }
            proxy.refuse(true);
            move(etcd, moved, "node-3");
            awaitRunning(etcd);
            assertEquals("node-3", leaders(cluster).get(moved));
            assertEquals(200, second.cancel(ids.get(0)).status());
            assertEquals(200, first.cancel(ids.get(1)).status());
            assertEquals(200, first.cancel(ids.get(2)).status());
        }
    }

    /** The first node has all time wheels until the Controller balances them, in iteration 11. */
    private static Map<String, String> shareTimeWheels(String cluster) {
        try (EtcdStore etcd = Services.etcd(cluster)) {
            for (String twId : List.of("1", "2", "3", "4")) {
                move(etcd, twId, Integer.parseInt(twId) % 2 == 0 ? "node-1" : "node-2");
            }
            awaitRunning(etcd);
        }
        return leaders(cluster);
    }

    private static void awaitRunning(EtcdStore etcd) {
        Waiting.until(10, () -> isRunning(etcd));
    }

    private static boolean isRunning(EtcdStore etcd) {
        try {
            return etcd.readAll().entries().values().stream()
                    .filter(entry -> entry.key().startsWith("timewheels/"))
                    .map(entry -> TimeWheelRecord.parse(entry.value()).status())
                    .allMatch(TimeWheelStatus.RUNNING::equals);
        } catch (EtcdException e) {
            return false;
        }
    }

    /**
     * Gives a time wheel to another node, as the Controller will do. An operation of ETCD may take
     * longer than its limit while several nodes start on a slow computer.
     */
    private static void move(EtcdStore etcd, String twId, String target) {
        Waiting.until(20, () -> hasMoved(etcd, twId, target));
    }

    private static boolean hasMoved(EtcdStore etcd, String twId, String target) {
        try {
            EtcdSnapshot current = etcd.readAll();
            EtcdEntry entry = current.entries().get(EtcdKeys.timeWheel(twId));
            TimeWheelRecord old = TimeWheelRecord.parse(entry.value());
            NodeRecord node =
                    NodeRecord.parse(current.entries().get(EtcdKeys.node(target)).value());
            TimeWheelRecord moved =
                    new TimeWheelRecord(
                            target,
                            node.instanceId(),
                            null,
                            old.hashTag(),
                            old.epoch() + 1,
                            TimeWheelStatus.SWITCHING,
                            SwitchReason.PLANNED,
                            old.lifecycle(),
                            old.unknown());
            return etcd.commit(
                    List.of(new Condition.Unchanged(entry.key(), entry.modRevision())),
                    List.of(new Write.Put(entry.key(), moved.toJson(), 0)));
        } catch (EtcdException e) {
            return false;
        }
    }

    /** Check 8. */
    @Test
    void cancelsAMessageWhoseResultWasLost() throws IOException {
        String cluster = Node.cluster();
        try (TcpProxy proxy = new TcpProxy(Services.redisPort());
                Node node =
                        new Node(cluster, "node-1")
                                .with("DELAYMESH_REDIS_NODES", "127.0.0.1:" + proxy.port())
                                .start()
                                .ready();
                StoragePlugin storage = Services.storage(cluster)) {
            assertEquals(0, pending(storage));
            String body = BODY.replace("}}", "},\"business_tag\":\"lost-Lm42\"}");
            proxy.marker = "lost-Lm42";
            CompletableFuture<Node.Reply> reply =
                    CompletableFuture.supplyAsync(() -> node.submit(body));
            // Meanwhile, because the message is cancelled only a second after the failure.
            Waiting.until(20, () -> pending(storage) == 1);
            Node.fails(503, "STORAGE_UNAVAILABLE", reply.join());
            Waiting.until(18, () -> pending(storage) == 0);

            // With a key, the caller repeats the request instead.
            proxy.marker = "lost-Lm42";
            Waiting.until(5, () -> node.readiness() == 200);
            Node.fails(503, "STORAGE_UNAVAILABLE", node.submit(body, "key"));
            Waiting.until(5, () -> node.submit(body, "key").status() == 200);
            Waiting.sleep(2_000);
            assertEquals(1, pending(storage));
        }
    }

    private static long pending(StoragePlugin storage) {
        return storage.loadMeta().timeWheels().stream()
                .mapToLong(wheel -> storage.stat(wheel.twId()).pending())
                .sum();
    }

    @ParameterizedTest
    @ValueSource(strings = {"DELAYMESH_TIMEWHEEL_MAX_PENDING", "DELAYMESH_TIMEWHEEL_MAX_ENTRIES"})
    void reportsThatTheClusterIsFull(String limit) {
        try (Node node =
                new Node(Node.cluster(), "node-1")
                        .with("DELAYMESH_TIMEWHEELS_PER_NODE", "1")
                        .with(limit, "3")
                        .start()
                        .ready()) {
            for (int i = 0; i < 3; i++) {
                assertEquals(201, node.submit(BODY, "key-" + i).status());
            }
            Node.fails(503, "CAPACITY_EXCEEDED", node.submit(BODY));
            assertEquals(200, node.submit(BODY, "key-1").status());
        }
    }

    /** The Leader has gone, but nobody has taken over yet. */
    @Test
    void reportsThatTheLeaderCannotBeReached() {
        String cluster = Node.cluster();
        try (Node first = new Node(cluster, "node-1").start().ready();
                Node second = new Node(cluster, "node-2").start().ready()) {
            Map<String, String> leaders = shareTimeWheels(cluster);
            String id;
            do {
                id = first.submit(BODY).text("message_id");
            } while (!leaders.get(twId(id)).equals("node-2"));
            second.kill();
            assertEquals("pending", first.find(id).text("status"));
            Node.Reply reply = first.cancel(id);
            assertEquals(503, reply.status());
            assertFalse(reply.body().toString().contains("127.0.0.1"), "shows an address");
            // New messages go to the time wheels of the other node.
            int created = 0;
            for (int i = 0; i < 20; i++) {
                created += first.submit(BODY).status() == 201 ? 1 : 0;
            }
            assertTrue(created >= 15, "created only " + created + " of 20");
            assertFalse(leaders.isEmpty());
        }
    }
}
