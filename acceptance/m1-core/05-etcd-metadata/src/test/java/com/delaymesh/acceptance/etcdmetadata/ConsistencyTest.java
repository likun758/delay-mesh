// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static com.delaymesh.acceptance.etcdmetadata.RecordingListener.values;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.MirrorListener;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Check 1: the mirror and what its listeners know are equal to ETCD in the end. */
class ConsistencyTest {
    private static final int INTERRUPTIONS = 20;

    /** Knows only the changed keys, like a listener that updates its own state. */
    private static final class Follower implements MirrorListener {
        private final Map<String, String> state = new TreeMap<>();
        private final AtomicInteger interruptions = new AtomicInteger();

        @Override
        public synchronized void onUpdate(
                EtcdSnapshot current, Set<String> changedKeys, boolean connected) {
            for (String key : changedKeys) {
                String value = values(current).get(key);
                if (value == null) {
                    state.remove(key);
                } else {
                    state.put(key, value);
                }
            }
            if (!connected) {
                interruptions.incrementAndGet();
            }
        }

        synchronized Map<String, String> state() {
            return new TreeMap<>(state);
        }
    }

    @Test
    void isEqualToEtcdInTheEnd() throws Exception {
        String cluster = EtcdServer.newClusterName();
        String prefix = EtcdServer.prefix(cluster);
        try (EtcdServer server = new EtcdServer(EtcdServer.LATEST);
                TcpProxy proxy = new TcpProxy(server.port());
                EtcdStore store = EtcdServer.open(cluster, proxy.port());
                EtcdMirror mirror = EtcdMirror.create(store);
                ExecutorService pool = Executors.newFixedThreadPool(10)) {
            mirror.start();
            Follower follower = new Follower();
            mirror.addListener(follower);
            long end = System.nanoTime() + Duration.ofMinutes(1).toNanos();
            List<Future<?>> writers = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                writers.add(
                        pool.submit(() -> {
                            ThreadLocalRandom random = ThreadLocalRandom.current();
                            while (System.nanoTime() < end) {
                                String key = prefix + "x/" + random.nextInt(200);
                                if (random.nextInt(3) == 0) {
                                    server.delete(key);
                                } else {
                                    server.put(key, "" + random.nextInt(1_000_000));
                                }
                                Waiting.sleep(5);
                            }
                        }));
            }
            for (int i = 0; i < INTERRUPTIONS; i++) {
                Waiting.sleep(1_500);
                proxy.refuse(true);
                Waiting.sleep(i % 2 == 0 ? 0 : 500);
                proxy.refuse(false);
                Waiting.sleep(1_000);
            }
            for (Future<?> writer : writers) {
                writer.get();
            }
            Map<String, String> expected = server.read(prefix);
            Waiting.until(
                    Duration.ofSeconds(10),
                    () ->
                            Objects.equals(expected, values(mirror.current()))
                                    && Objects.equals(expected, follower.state()),
                    "equal to ETCD");
            assertEquals(store.readAll().entries(), mirror.current().entries());
            assertTrue(
                    follower.interruptions.get() >= INTERRUPTIONS / 2,
                    () -> "only " + follower.interruptions + " interruptions");
        }
    }
}
