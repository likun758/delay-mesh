// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Without {@link #LONG} being over, a result does not depend on the speed of the computer. */
@Timeout(120)
class HandoverTest {
    private static final Duration LONG = Duration.ofMinutes(10);

    private final TestCluster cluster = new TestCluster();
    private final CountDownLatch mayTakeOver = new CountDownLatch(1);

    @AfterEach
    void close() {
        mayTakeOver.countDown();
        cluster.close();
    }

    private static CompletableFuture<Boolean> drain(TestNode node, Duration timeout) {
        return CompletableFuture.supplyAsync(() -> drainNow(node, timeout));
    }

    private static boolean drainNow(TestNode node, Duration timeout) {
        try {
            return node.module.membership().drain(timeout);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void takeOverSlowly(TestNode node) {
        node.takingOver =
                () -> {
                    try {
                        mayTakeOver.await();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                };
    }

    private void awaitTimeWheels(String what, Predicate<TimeWheelStatus> status, String leader) {
        Await.until(
                what,
                () ->
                        cluster.timeWheels().values().stream()
                                .allMatch(
                                        t -> leader.equals(t.leader()) && status.test(t.status())));
    }

    private void report(TestNode node, String id, NodeStatus status) {
        node.module.membership().updateStatus(status);
        Await.until("reported", () -> cluster.state().nodes().get(id).value().status() == status);
        cluster.awaitUpToDate();
    }

    private TestNode first() {
        TestNode first = cluster.start("a");
        cluster.awaitFirstTimeWheels();
        return first;
    }

    @Test
    void endsWhenTheOthersAreRunning() {
        TestNode first = first();
        TestNode second = cluster.start("b");
        takeOverSlowly(second);
        report(second, "b", NodeStatus.READY);
        CompletableFuture<Boolean> drained = drain(first, LONG);
        awaitTimeWheels("switching", status -> status == TimeWheelStatus.SWITCHING, "b");
        assertFalse(drained.isDone());
        assertEquals(NodeStatus.DRAINING, cluster.state().nodes().get("a").value().status());
        mayTakeOver.countDown();
        assertTrue(drained.join());
        awaitTimeWheels("running", status -> status == TimeWheelStatus.RUNNING, "b");
        assertEquals(SwitchReason.PLANNED, second.reasons.get("+1@2"));
        Await.until("told", () -> first.events.contains("-1@1"));
        Await.until("measured", () -> first.metrics.switches.size() == TestNode.TIME_WHEELS);
        assertEquals("planned", first.metrics.switches.getFirst().reason());
        assertTrue(drain(first, LONG).join(), "repeated");
    }

    /**
     * The node is held up after it has reported that it leaves, until it leads nothing any more.
     */
    @Test
    void waitsForWhatIsTakenAtOnce() {
        TestNode first = first();
        TestNode second = cluster.start("b");
        takeOverSlowly(second);
        report(second, "b", NodeStatus.READY);
        CountDownLatch waiting = new CountDownLatch(1);
        AtomicReference<Thread> draining = new AtomicReference<>();
        cluster.readingTime =
                () -> {
                    if (Thread.currentThread() == draining.get() && waiting.getCount() > 0) {
                        awaitTimeWheels(
                                "switching", status -> status == TimeWheelStatus.SWITCHING, "b");
                        cluster.awaitUpToDate();
                        waiting.countDown();
                    }
                };
        CompletableFuture<Boolean> drained =
                CompletableFuture.supplyAsync(() -> {
                    draining.set(Thread.currentThread());
                    return drainNow(first, LONG);
                });
        Await.until("held up", () -> waiting.getCount() == 0);
        assertThrows(TimeoutException.class, () -> drained.get(300, TimeUnit.MILLISECONDS));
        mayTakeOver.countDown();
        assertTrue(drained.join());
        awaitTimeWheels("running", status -> status == TimeWheelStatus.RUNNING, "b");
    }

    @Test
    void theStatusIsFinal() {
        TestNode first = first();
        report(cluster.start("b"), "b", NodeStatus.READY);
        assertTrue(drain(first, LONG).join());
        first.module.membership().updateStatus(NodeStatus.READY);
        // Registers again, which writes the latest status.
        cluster.etcd.expire(EtcdKeys.node("a"));
        Await.until("back", () -> cluster.state().nodes().containsKey("a"));
        assertEquals(NodeStatus.DRAINING, cluster.state().nodes().get("a").value().status());
    }

    @Test
    void doesNotWaitWhenNobodyCanTakeOver() {
        TestNode first = first();
        assertFalse(drain(first, LONG).join());
        // It must never be ready, or it could take over everything at once.
        TestNode second = cluster.node("b");
        second.module.membership().start();
        report(second, "b", NodeStatus.NOT_READY);
        assertFalse(drain(first, LONG).join());
    }

    @Test
    void stopsWaitingWhenNobodyIsLeft() {
        TestNode first = first();
        TestNode second = cluster.start("b");
        takeOverSlowly(second);
        report(second, "b", NodeStatus.READY);
        CompletableFuture<Boolean> drained = drain(first, LONG);
        awaitTimeWheels("switching", status -> status == TimeWheelStatus.SWITCHING, "b");
        report(second, "b", NodeStatus.NOT_READY);
        assertFalse(drained.join());
    }

    @Test
    void stopsAtTheLimit() {
        TestNode first = first();
        TestNode second = cluster.start("b");
        takeOverSlowly(second);
        report(second, "b", NodeStatus.READY);
        assertFalse(drain(first, Duration.ofMillis(300)).join());
    }

    @Test
    void givesUpWithoutEtcd() {
        TestNode first = first();
        TestNode second = cluster.start("b");
        takeOverSlowly(second);
        report(second, "b", NodeStatus.READY);
        CompletableFuture<Boolean> drained = drain(first, LONG);
        awaitTimeWheels("switching", status -> status == TimeWheelStatus.SWITCHING, "b");
        cluster.setConnected(first, false);
        assertFalse(drained.join());
    }

    /** Only the real time passes, so that the interruption is shorter than 3 seconds. */
    @Test
    void aShortInterruptionIsNoReasonToGiveUp() throws Exception {
        TestNode first = first();
        TestNode second = cluster.start("b");
        takeOverSlowly(second);
        report(second, "b", NodeStatus.READY);
        CompletableFuture<Boolean> drained = drain(first, LONG);
        awaitTimeWheels("switching", status -> status == TimeWheelStatus.SWITCHING, "b");
        long start = System.nanoTime();
        cluster.setConnected(first, false);
        Await.until("lost", () -> !first.module.membership().connected());
        cluster.setConnected(first, true);
        Await.until("connected", first.module.membership()::connected);
        long took = System.nanoTime() - start;
        // Nothing makes the interruption last, but a slow computer may exceed the limit.
        assumeTrue(took < TimeUnit.SECONDS.toNanos(3), "the interruption was too long");
        cluster.skippedNanos.addAndGet(TimeUnit.SECONDS.toNanos(3));
        mayTakeOver.countDown();
        assertTrue(drained.get(1, TimeUnit.MINUTES));
    }

    @Test
    void closingEndsTheWaiting() {
        TestNode first = first();
        TestNode second = cluster.start("b");
        takeOverSlowly(second);
        report(second, "b", NodeStatus.READY);
        CompletableFuture<Boolean> drained = drain(first, LONG);
        awaitTimeWheels("switching", status -> status == TimeWheelStatus.SWITCHING, "b");
        first.close();
        assertFalse(drained.join());
        assertEquals(List.of(), second.metrics.switches);
    }

    @Test
    void doesNotWaitBeforeTheStart() {
        assertFalse(drain(cluster.node("a"), LONG).join());
    }
}
