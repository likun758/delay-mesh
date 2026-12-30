// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.delaymesh.cluster.ClusterConfig;
import com.delaymesh.cluster.ClusterModule;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.server.RecordedLogs.Entry;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

/** What a node logs that cannot take over a time wheel, which it tries again every second. */
@Timeout(120)
class TakeoverLogIT {

    private static final class FailingListener implements LeadershipListener {
        final AtomicInteger attempts = new AtomicInteger();

        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            attempts.incrementAndGet();
            throw new StorageUnavailableException("a failure of the test", null);
        }

        @Override
        public void onLost(String twId, long epoch) {}
    }

    @Test
    void onlyTheFirstAttemptIsLoggedAtInfo() {
        Logger logger = (Logger) LoggerFactory.getLogger("com.delaymesh.cluster");
        Level before = logger.getLevel();
        logger.setLevel(Level.DEBUG);
        FailingListener listener = new FailingListener();
        InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
        storage.init(new ServerPluginContext("takeover-log", Map.of(), Clock.systemUTC()));
        try (TestServices services = new TestServices();
                RecordedLogs logs = new RecordedLogs();
                ClusterModule cluster =
                        ClusterModule.create(
                                new ClusterConfig("takeover-log", "node-1", "127.0.0.1", 9_080, 1),
                                new EtcdConfig(List.of(services.etcdEndpoint()), null, null),
                                storage,
                                List.of(listener),
                                DelayMeshMetrics.NOOP,
                                Clock.systemUTC())) {
            cluster.membership().updateStatus(NodeStatus.READY);
            cluster.membership().start();
            cluster.controller().start();
            TestNode.await(() -> listener.attempts.get() >= 3);

            List<Entry> attempts = logs.containing("becoming the Leader in epoch 1,");
            assertTrue(attempts.size() >= 3, attempts::toString);
            assertEquals(Level.INFO, attempts.getFirst().level());
            for (Entry entry : attempts.subList(1, attempts.size())) {
                assertEquals(Level.DEBUG, entry.level());
            }
        } finally {
            logger.setLevel(before);
        }
    }
}
