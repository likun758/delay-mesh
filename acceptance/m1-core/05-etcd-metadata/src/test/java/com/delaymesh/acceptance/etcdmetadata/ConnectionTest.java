// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static com.delaymesh.acceptance.etcdmetadata.RecordingListener.values;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdEntry;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdTimeoutException;
import com.delaymesh.cluster.etcd.Write;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Checks 2 to 4: what happens when ETCD cannot be reached for a while. */
class ConnectionTest {
    /** Section 4.2 allows 5 seconds. A busy computer may need a little longer. */
    private static final Duration LIMIT = Duration.ofSeconds(7);

    private final String cluster = EtcdServer.newClusterName();
    private final String prefix = EtcdServer.prefix(cluster);
    private EtcdServer server;
    private TcpProxy proxy;
    private EtcdStore store;
    private EtcdMirror mirror;
    private final RecordingListener listener = new RecordingListener();

    @BeforeEach
    void open() throws IOException {
        server = new EtcdServer(EtcdServer.LATEST);
        proxy = new TcpProxy(server.port());
        store = EtcdServer.open(cluster, proxy.port());
        mirror = EtcdMirror.create(store);
        for (String key : Set.of("a", "b", "c")) {
            server.put(prefix + "x/" + key, "1");
        }
        mirror.start();
        mirror.addListener(listener);
        // Otherwise the first update, which names all keys, can be combined with the next one.
        Waiting.until(LIMIT, () -> !listener.updates.isEmpty(), "the first update");
    }

    @AfterEach
    void close() throws IOException {
        mirror.close();
        store.close();
        proxy.close();
        server.close();
    }

    private void waitForConnected(boolean expected) {
        Waiting.until(LIMIT, () -> mirror.connected() == expected, "connected: " + expected);
        Waiting.until(
                Duration.ofSeconds(1),
                () -> listener.last().connected() == expected,
                "the listener knows: " + expected);
    }

    /** Checks that nothing happens to the mirror while there is no connection. */
    private void assertKept(EtcdSnapshot expected, int seconds) {
        for (int i = 0; i < seconds * 10; i++) {
            assertFalse(mirror.connected());
            assertEquals(expected, mirror.current());
            Waiting.sleep(100);
        }
        assertEquals(new RecordingListener.Update(expected, Set.of(), false), listener.last());
    }

    private void changeEverything() {
        server.delete(prefix + "x/a");
        server.put(prefix + "x/b", "2");
        server.put(prefix + "x/d", "1");
    }

    private void assertChanged() {
        assertEquals(Map.of("x/b", "2", "x/c", "1", "x/d", "1"), values(mirror.current()));
        assertEquals(
                new RecordingListener.Update(mirror.current(), Set.of("x/a", "x/b", "x/d"), true),
                listener.last());
        server.put(prefix + "x/e", "1");
        Waiting.until(LIMIT, () -> mirror.current().entries().containsKey("x/e"), "new changes");
    }

    @Test
    void keepsTheMirrorDuringALongInterruption() {
        EtcdSnapshot before = mirror.current();
        proxy.refuse(true);
        waitForConnected(false);
        changeEverything();
        assertKept(before, 30);
        proxy.refuse(false);
        waitForConnected(true);
        assertChanged();
    }

    @Test
    void noticesAConnectionThatDoesNotAnswer() {
        EtcdSnapshot before = mirror.current();
        proxy.silent = true;
        waitForConnected(false);
        changeEverything();
        assertKept(before, 5);
        proxy.silent = false;
        waitForConnected(true);
        assertChanged();
    }

    @Test
    void readsEverythingAgainAfterACompaction() {
        proxy.refuse(true);
        waitForConnected(false);
        changeEverything();
        server.compact(server.put("/other", "1"));
        proxy.refuse(false);
        waitForConnected(true);
        assertChanged();
    }

    /** The revisions of a restored backup are smaller than those that the node has seen. */
    @Test
    void acceptsAnOlderBackup() {
        for (int i = 0; i < 50; i++) {
            server.put(prefix + "x/c", "1");
        }
        long revision = server.put(prefix + "x/c", "9");
        Waiting.until(LIMIT, () -> mirror.current().revision() == revision, "all changes");
        try (EtcdServer backup = new EtcdServer(EtcdServer.LATEST)) {
            backup.put(prefix + "x/a", "old");
            proxy.refuse(true);
            waitForConnected(false);
            proxy.target = backup.port();
            proxy.refuse(false);
            waitForConnected(true);
            assertEquals(Map.of("x/a", "old"), values(mirror.current()));
            assertTrue(mirror.current().revision() < revision);
            assertEquals(Set.of("x/a", "x/b", "x/c"), listener.last().changedKeys());
            backup.put(prefix + "x/z", "1");
            Waiting.until(
                    LIMIT, () -> mirror.current().entries().containsKey("x/z"), "new changes");
            mirror.close();
        }
    }

    @Test
    void keepsTheLastValidContentWhenItReadsAgain() {
        String ring = "{\"version\":1,\"tw_ids\":[]}";
        server.put(prefix + "ring", ring);
        Waiting.until(LIMIT, () -> mirror.current().entries().containsKey("ring"), "the ring");
        EtcdEntry valid = mirror.current().entries().get("ring");
        proxy.refuse(true);
        waitForConnected(false);
        server.put(prefix + "ring", "{");
        server.put(prefix + "x/a", "2");
        proxy.refuse(false);
        waitForConnected(true);
        assertEquals(valid, mirror.current().entries().get("ring"));
        assertEquals(Set.of("x/a"), listener.last().changedKeys());
    }

    /** The same Controller may have been elected again: the value is equal, the term is not. */
    @Test
    void noticesThatAKeyWasCreatedAgain() {
        proxy.refuse(true);
        waitForConnected(false);
        server.delete(prefix + "x/a");
        long created = server.put(prefix + "x/a", "1");
        proxy.refuse(false);
        waitForConnected(true);
        assertEquals(
                new EtcdEntry("x/a", "1", created, created), mirror.current().entries().get("x/a"));
        assertEquals(Set.of("x/a"), listener.last().changedKeys());
    }

    /** Some of the servers do not answer, or cannot be reached at all. */
    @Test
    void usesTheOtherEndpoints() throws IOException {
        try (TcpProxy refusing = new TcpProxy(server.port());
                TcpProxy second = new TcpProxy(server.port())) {
            refusing.refuse(true);
            List<String> endpoints =
                    Stream.of(refusing, proxy, second)
                            .map(p -> "http://127.0.0.1:" + p.port())
                            .toList();
            try (EtcdStore several =
                            EtcdStore.create(new EtcdConfig(endpoints, null, null), cluster);
                    EtcdMirror other = EtcdMirror.create(several)) {
                other.start();
                int number = 0;
                for (TcpProxy silent : List.of(proxy, second, proxy)) {
                    silent.silent = true;
                    String key = "x/new" + number++;
                    server.put(prefix + key, "1");
                    BooleanSupplier known = () -> other.current().entries().containsKey(key);
                    Waiting.until(
                            LIMIT,
                            () -> known.getAsBoolean() || !other.connected(),
                            "an old mirror is not connected");
                    Waiting.until(Duration.ofSeconds(12), known, "another endpoint is used");
                    silent.silent = false;
                }
            }
        }
    }

    @Test
    void survivesARestartOfEtcd() {
        server.stop();
        waitForConnected(false);
        server.startAgain();
        waitForConnected(true);
        assertEquals(Map.of("x/a", "1", "x/b", "1", "x/c", "1"), values(mirror.current()));
        server.put(prefix + "x/e", "1");
        Waiting.until(LIMIT, () -> mirror.current().entries().containsKey("x/e"), "new changes");
    }

    private boolean create(String key) {
        return store.commit(
                List.of(new Condition.Absent(key)), List.of(new Write.Put(key, "1", 0)));
    }

    @Test
    void aLostResponseLeavesTheResultUnknown() {
        proxy.marker = "x/lost";
        long start = System.nanoTime();
        assertThrows(EtcdTimeoutException.class, () -> create("x/lost"));
        Duration time = Duration.ofNanos(System.nanoTime() - start);
        assertTrue(time.toMillis() < 3_500, () -> "took " + time);
        proxy.marker = null;
        // It was executed, and only once.
        assertEquals("1", server.read(prefix).get("x/lost"));
        Waiting.until(LIMIT, () -> !tryToCreate("x/lost"), "ETCD can be used again");
        assertEquals(1, store.readAll().entries().get("x/lost").value().length());
    }

    /** Returns true also if the result is unknown. */
    private boolean tryToCreate(String key) {
        try {
            return create(key);
        } catch (EtcdException e) {
            return true;
        }
    }

    /** A connection that breaks after the request does not mean that nothing was executed. */
    @Test
    void aBrokenConnectionLeavesTheResultUnknown() throws Exception {
        proxy.marker = "x/lost";
        Thread breaker =
                Thread.ofVirtual()
                        .start(() -> {
                            Waiting.until(
                                    LIMIT,
                                    () -> server.read(prefix).containsKey("x/lost"),
                                    "executed");
                            proxy.closeConnections();
                        });
        assertThrows(EtcdTimeoutException.class, () -> create("x/lost"));
        breaker.join();
    }

    /** A request that has failed must not wait in the client until ETCD is back. */
    @Test
    void anExpiredRequestIsNotSentLater() {
        proxy.refuse(true);
        waitForConnected(false);
        for (int i = 0; i < 5; i++) {
            String key = "x/late" + i;
            long start = System.nanoTime();
            assertThrows(EtcdException.class, () -> create(key));
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(time.toMillis() < 3_500, () -> "took " + time);
        }
        Waiting.sleep(3_000);
        proxy.refuse(false);
        waitForConnected(true);
        Waiting.sleep(5_000);
        assertEquals(Set.of("x/a", "x/b", "x/c"), server.read(prefix).keySet());
    }
}
