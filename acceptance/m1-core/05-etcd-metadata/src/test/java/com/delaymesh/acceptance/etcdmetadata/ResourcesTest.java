// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdUnavailableException;
import com.delaymesh.cluster.etcd.LeaseKeeper;
import com.delaymesh.cluster.etcd.Write;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Section 9: secrets are not shown, and no threads stay behind. */
@Isolated("looks at all logs and threads of the process")
class ResourcesTest {
    /** Threads that the JDK and Netty start when they need them. */
    private static final List<String> OTHER_THREADS =
            List.of(
                    "ForkJoinPool",
                    "VirtualThread",
                    "CompletableFuture",
                    "Common-Cleaner",
                    "-Poller",
                    "-Updater",
                    "globalEventExecutor");

    private static final Pattern RING = Pattern.compile("\\bring\\b");

    private final Queue<String> logs = new ConcurrentLinkedQueue<>();

    private static Set<Thread> threads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> OTHER_THREADS.stream().noneMatch(thread.getName()::contains))
                .collect(Collectors.toSet());
    }

    @Test
    void closingEndsAllThreads() throws Exception {
        try (EtcdServer server = new EtcdServer(EtcdServer.LATEST);
                TcpProxy proxy = new TcpProxy(server.port())) {
            String cluster = EtcdServer.newClusterName();
            Set<Thread> before = threads();
            EtcdStore store = EtcdServer.open(cluster, proxy.port());
            EtcdStore renewals = EtcdServer.open(cluster, proxy.port());
            EtcdMirror mirror = EtcdMirror.create(store);
            mirror.start();
            mirror.addListener(new RecordingListener());
            store.watch(1, new RecordingHandler());
            LeaseKeeper keeper = LeaseKeeper.create(renewals, Duration.ofSeconds(6), () -> {});
            keeper.acquire();
            proxy.closeConnections();
            Waiting.sleep(3_000);

            long start = System.nanoTime();
            keeper.close();
            mirror.close();
            store.close();
            renewals.close();
            store.close();
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(time.toMillis() < 6_000, () -> "took " + time);
            assertThrows(IllegalStateException.class, store::readAll);
            for (int i = 0; i < 60 && !left(before).isEmpty(); i++) {
                Waiting.sleep(100);
            }
            assertEquals(Set.of(), left(before));
        }
    }

    private static Set<Thread> left(Set<Thread> before) {
        Set<Thread> now = threads();
        now.removeAll(before);
        return now;
    }

    @Test
    void secretsAreNotShown() {
        Logger root = Logger.getLogger("");
        // All details of DelayMesh, and what a production system shows of the libraries.
        Logger own = Logger.getLogger("com.delaymesh");
        Handler handler =
                new Handler() {
                    private final SimpleFormatter formatter = new SimpleFormatter();

                    @Override
                    public void publish(LogRecord record) {
                        logs.add(formatter.format(record));
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        handler.setLevel(Level.ALL);
        own.setLevel(Level.ALL);
        root.addHandler(handler);
        try (EtcdServer server = new EtcdServer(EtcdServer.LATEST)) {
            String cluster = EtcdServer.newClusterName();
            server.put(EtcdServer.prefix(cluster) + "ring", "{\"value-Hs38\"");
            server.control("user", "add", "root:password-Kv93");
            server.control("user", "grant-role", "root", "root");
            server.control("auth", "enable");
            List<String> endpoints = List.of("http://127.0.0.1:" + server.port());
            Condition absent = new Condition.Absent("x/a");
            Write write = new Write.Put("x/a", "value-Hs38", 0);
            for (String password : new String[] {"wrong-Kv93", null}) {
                String user = password == null ? null : "root";
                try (EtcdStore store =
                        EtcdStore.create(new EtcdConfig(endpoints, user, password), cluster)) {
                    EtcdUnavailableException e =
                            assertThrows(
                                    EtcdUnavailableException.class,
                                    () -> store.commit(List.of(absent), List.of(write)));
                    for (Throwable t = e; t != null; t = t.getCause()) {
                        assertClean(t.toString());
                    }
                }
            }
            EtcdConfig config = new EtcdConfig(endpoints, "root", "password-Kv93");
            try (EtcdStore store = EtcdStore.create(config, cluster);
                    EtcdMirror mirror = EtcdMirror.create(store)) {
                assertTrue(store.commit(List.of(absent), List.of(write)));
                mirror.start();
                assertEquals(Set.of("x/a"), mirror.current().entries().keySet());
                mirror.addListener((current, keys, connected) -> {
                    throw new IllegalStateException("a broken listener");
                });
                assertClean(store.toString());
                assertClean(mirror.toString());
                Waiting.until(
                        Duration.ofSeconds(5),
                        () ->
                                logs.stream().anyMatch(log -> log.contains("a broken listener"))
                                        && logs.stream().anyMatch(log -> RING.matcher(log).find()),
                        "problems are logged");
                server.stop();
                Waiting.until(Duration.ofSeconds(7), () -> !mirror.connected(), "disconnected");
            }
        } finally {
            root.removeHandler(handler);
            own.setLevel(null);
        }
        logs.forEach(ResourcesTest::assertClean);
    }

    private static void assertClean(String text) {
        for (String secret : List.of("Kv93", "Hs38")) {
            assertFalse(text.contains(secret), () -> "shows " + secret + ": " + text);
        }
    }
}
