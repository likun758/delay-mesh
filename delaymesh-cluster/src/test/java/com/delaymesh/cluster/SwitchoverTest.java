// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The first node is the Controller. Time wheel 1 belongs to the third one, the others to it. */
@Timeout(120)
class SwitchoverTest {
    private final TestCluster cluster = new TestCluster();
    private final CountDownLatch mayTakeOver = new CountDownLatch(1);
    private TestNode first;
    private TestNode second;
    private TestNode third;

    @BeforeEach
    void start() {
        first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        second = cluster.start("b");
        third = cluster.start("c");
        Await.until("registered", () -> cluster.state().readyNodes().size() == 3);
        // Takes over from c. Which node would be chosen otherwise depends on the time at which the
        // Controller has noticed the others.
        cluster.put(
                "1",
                wheel().withLeader("c", third.local().instanceId(), 2, SwitchReason.FAILOVER)
                        .withFollower("b"));
        cluster.awaitRunning();
    }

    @AfterEach
    void close() {
        mayTakeOver.countDown();
        cluster.close();
    }

    private TimeWheelRecord wheel() {
        return cluster.timeWheels().get("1");
    }

    private void waitWhileTakingOver() {
        try {
            mayTakeOver.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Lets the time pass faster, because it is not known when the nodes begin to measure. */
    private void awaitFaster(String what, BooleanSupplier condition) {
        Await.until(
                what,
                () -> {
                    cluster.skippedNanos.addAndGet(Duration.ofSeconds(1).toNanos());
                    return condition.getAsBoolean();
                });
    }

    private boolean isLedBy(String nodeId, long epoch, TimeWheelStatus status) {
        TimeWheelRecord wheel = wheel();
        return nodeId.equals(wheel.leader()) && wheel.epoch() == epoch && wheel.status() == status;
    }

    @Test
    void replacesALeaderThatDoesNotTakeOver() {
        second.takingOver =
                () -> {
                    throw new IllegalStateException("a failure of the test");
                };
        cluster.kill(third, "c");
        Await.until("chosen", () -> isLedBy("b", 3, TimeWheelStatus.SWITCHING));
        // So much time passes that the Controller may move it back at once to balance the nodes.
        awaitFaster("replaced", () -> !first.metrics.switches.isEmpty());
        TestMetrics.Switch measured = first.metrics.switches.getFirst();
        assertEquals("failover", measured.reason());
        assertTrue(measured.duration().toSeconds() >= 10, measured::toString);
        assertEquals(SwitchReason.FAILOVER, first.reasons.get("+1@4"));
    }

    /** The write was successful, but the Controller does not know it. */
    @Test
    void measuresASwitchWithoutAResponse() {
        AtomicBoolean failed = new AtomicBoolean();
        first.store.after = HookedStore.failOnce(EtcdKeys.timeWheel("1"), failed);
        cluster.kill(third, "c");
        Await.until("taken over", () -> isLedBy("b", 3, TimeWheelStatus.RUNNING));
        Await.until("failed", failed::get);
        Await.until("measured", () -> first.metrics.switches.size() == 1);
    }

    @Test
    void recoversWhenTheFormerLeaderDisappearsDuringTheHandover() {
        second.takingOver = this::waitWhileTakingOver;
        third.module.membership().updateStatus(NodeStatus.DRAINING);
        Await.until("chosen", () -> isLedBy("b", 3, TimeWheelStatus.SWITCHING));
        assertEquals(SwitchReason.PLANNED, wheel().switchReason());
        cluster.kill(third, "c");
        Await.until("chosen again", () -> isLedBy("b", 4, TimeWheelStatus.SWITCHING));
        mayTakeOver.countDown();
        Await.until("running", () -> isLedBy("b", 4, TimeWheelStatus.RUNNING));
        assertEquals(SwitchReason.FAILOVER, second.reasons.get("+1@4"));
    }

    /** The registration of another node ends while the Controller has no connection. */
    @Test
    void waitsAfterItsOwnInterruption() {
        cluster.setConnected(first, false);
        Await.until("lost", () -> !first.module.membership().connected());
        cluster.setConnected(third, false);
        cluster.etcd.expire(EtcdKeys.node("c"));
        TimeWheelRecord other = cluster.timeWheels().get("2");
        cluster.put("2", other.withoutLeader(other.epoch()));
        cluster.setConnected(first, true);
        // It is working again, and nevertheless leaves the time wheel of the third node alone.
        Await.until("assigned", () -> cluster.timeWheels().get("2").epoch() > other.epoch());
        assertTrue(isLedBy("c", 2, TimeWheelStatus.RUNNING), () -> wheel().toString());
        awaitFaster("replaced", () -> wheel().epoch() > 2);
        Await.until("running", () -> isLedBy("b", 3, TimeWheelStatus.RUNNING));
    }
}
