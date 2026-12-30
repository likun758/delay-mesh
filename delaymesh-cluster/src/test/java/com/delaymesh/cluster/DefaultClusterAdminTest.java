// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdSnapshot;
import com.delaymesh.cluster.etcd.MirrorListener;
import com.delaymesh.common.ClusterSnapshot;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DefaultClusterAdminTest {
    private final ManualClock clock = new ManualClock();
    private final BreakingMirror mirror = new BreakingMirror();
    private final DefaultClusterAdmin admin =
            new DefaultClusterAdmin(mirror, new StateReader(mirror), null, clock);

    /** The snapshot has seen the connection, but must not overwrite what is reported later. */
    @Test
    void keepsTheTimeOfADisconnectionDuringASnapshot() throws InterruptedException {
        long lost = clock.millis();
        mirror.breaksAfterTheNextLook = true;
        admin.snapshot();
        mirror.report.join();
        clock.advance(Duration.ofMinutes(1));
        ClusterSnapshot later = admin.snapshot();
        assertFalse(later.connected());
        assertEquals(lost, later.updatedAt());
    }

    /** Loses the connection right after it has said that there is one. */
    private static final class BreakingMirror implements EtcdMirror {
        private MirrorListener listener;
        private volatile boolean connected = true;
        private boolean breaksAfterTheNextLook;
        private Thread report;

        @Override
        public boolean connected() {
            boolean answer = connected;
            if (breaksAfterTheNextLook) {
                breaksAfterTheNextLook = false;
                connected = false;
                report =
                        Thread.ofPlatform()
                                .daemon()
                                .start(() -> listener.onUpdate(current(), Set.of(), false));
                Await.until(
                        "reported, or waiting for the snapshot",
                        () ->
                                report.getState() == Thread.State.TERMINATED
                                        || report.getState() == Thread.State.BLOCKED);
            }
            return answer;
        }

        @Override
        public void addListener(MirrorListener added) {
            listener = added;
        }

        @Override
        public EtcdSnapshot current() {
            return new EtcdSnapshot(1, Map.of());
        }

        @Override
        public long connections() {
            return 1;
        }

        @Override
        public void start() {}

        @Override
        public void close() {}
    }
}
