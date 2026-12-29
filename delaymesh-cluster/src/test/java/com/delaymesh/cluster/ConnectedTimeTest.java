// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.NodeStatus;
import org.junit.jupiter.api.Test;

class ConnectedTimeTest {
    private final PlannerFixture etcd = new PlannerFixture();
    private final ConnectedTime time = new ConnectedTime(new LocalIdentity("a", "a-1"));

    private boolean observe(boolean connected, long connections, long nanoTime) {
        return time.observe(etcd.state(), connected, connections, nanoTime);
    }

    @Test
    void stopsWhileThereIsNoConnection() {
        assertFalse(observe(true, 1, 1_000));
        assertFalse(observe(true, 1, 1_007));
        assertEquals(7, time.nanos());
        assertFalse(observe(false, 1, 1_010));
        assertEquals(10, time.nanos());
        assertFalse(observe(false, 1, 2_000));
        assertTrue(observe(true, 2, 3_000));
        assertEquals(10, time.nanos());
        assertFalse(observe(true, 2, 3_005));
        assertEquals(15, time.nanos());
    }

    /** The mirror has combined the notifications about the loss and the return. */
    @Test
    void noticesAnInterruptionThatIsOverAlready() {
        observe(true, 1, 0);
        assertTrue(observe(true, 2, 500));
        assertEquals(0, time.nanos());
        assertFalse(observe(true, 2, 510));
        assertEquals(10, time.nanos());
    }

    @Test
    void noticesThatThisNodeHasRegisteredAgain() {
        assertFalse(observe(true, 1, 0));
        etcd.node("a", NodeStatus.READY);
        assertFalse(observe(true, 1, 1));
        etcd.node("a", NodeStatus.NOT_READY);
        assertFalse(observe(true, 1, 2), "only another status");
        etcd.remove("a");
        assertFalse(observe(true, 1, 3));
        etcd.node("a", NodeStatus.READY);
        assertTrue(observe(true, 1, 4));
        assertFalse(observe(true, 1, 5));
    }
}
