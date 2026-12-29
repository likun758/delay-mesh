// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Node c is the Controller. */
class ControllerMemoryTest {
    private static final TermMetadata METADATA =
            TermMetadata.EMPTY.withStored(new StoredTimeWheels(Map.of("1", "tag"), Map.of(), 1));

    private final PlannerFixture etcd = new PlannerFixture();
    private final AtomicLong nanoTime = new AtomicLong(1_000);
    private final ControllerMemory memory =
            new ControllerMemory(new LocalIdentity("c", "c-1"), nanoTime::get);

    ControllerMemoryTest() {
        etcd.node("b", NodeStatus.READY);
        etcd.node("c", NodeStatus.READY);
    }

    private void wheel(String leader, TimeWheelStatus status) {
        etcd.timeWheel(
                "1",
                new TimeWheelRecord(
                        leader,
                        leader + "-1",
                        null,
                        "tag",
                        3,
                        status,
                        SwitchReason.PLANNED,
                        TimeWheelLifecycle.ACTIVE,
                        Map.of()));
    }

    private void pass(int seconds) {
        nanoTime.addAndGet(Duration.ofSeconds(seconds).toNanos());
    }

    /** Does the same as a step of the Controller. */
    private Progress observe(boolean connected, long connections) {
        ClusterState state = etcd.state();
        memory.observe(state, connected, connections);
        if (connected) {
            memory.completed(state);
        }
        return memory.progress(state);
    }

    private static OptionalLong seconds(int seconds) {
        return OptionalLong.of(Duration.ofSeconds(seconds).toNanos());
    }

    @Test
    void aMissingNodeIsNotTimedWithoutAConnection() {
        wheel("a", TimeWheelStatus.RUNNING);
        observe(true, 1);
        pass(4);
        observe(false, 1);
        pass(20);
        assertEquals(Set.of("a"), observe(true, 2).awaited());
        assertEquals(seconds(6), memory.untilNextDeadline());
        pass(5);
        assertEquals(Set.of("a"), observe(true, 2).awaited());
        pass(1);
        assertEquals(Set.of(), observe(true, 2).awaited());
    }

    @Test
    void aNewLeaderIsNotTimedWithoutAConnection() {
        wheel("b", TimeWheelStatus.SWITCHING);
        observe(true, 1);
        pass(4);
        observe(false, 1);
        pass(20);
        assertEquals(Set.of(), observe(true, 2).overdue());
        assertEquals(seconds(6), memory.untilNextDeadline());
        pass(5);
        assertEquals(Set.of(), observe(true, 2).overdue());
        pass(1);
        assertEquals(Set.of("1"), observe(true, 2).overdue());
    }

    /** The interruption also hides the result of the handover, and ends the registration of a. */
    @Test
    void waitsForTheFormerLeaderOfAChangeWithAnUnknownResult() {
        etcd.node("a", NodeStatus.DRAINING);
        wheel("a", TimeWheelStatus.RUNNING);
        Progress before = observe(true, 1);
        ClusterState state = etcd.state();
        List<Change> handover = new LeaderPlanner(state, METADATA, before).plan();
        etcd.execute(handover);
        memory.possiblyWritten(handover.getFirst(), state);
        observe(false, 1);
        etcd.remove("a");

        Progress after = observe(true, 2);
        assertEquals("a", after.switchovers().get("1").former().nodeId());
        assertEquals(Set.of("a"), after.awaited());
        assertEquals(List.of(), new LeaderPlanner(etcd.state(), METADATA, after).plan());

        pass(10);
        etcd.execute(new LeaderPlanner(etcd.state(), METADATA, observe(true, 2)).plan());
        assertEquals(SwitchReason.FAILOVER, etcd.timeWheel("1").switchReason());
    }
}
