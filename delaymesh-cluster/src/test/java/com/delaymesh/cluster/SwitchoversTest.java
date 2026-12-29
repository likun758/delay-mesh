// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SwitchoversTest {
    private static final Leader FORMER = new Leader("a", "a-1");

    private final PlannerFixture etcd = new PlannerFixture();
    private final Switchovers switchovers = new Switchovers();

    private void wheel(String leader, long epoch, TimeWheelStatus status) {
        etcd.timeWheel(
                "1",
                new TimeWheelRecord(
                        leader,
                        leader == null ? null : leader + "-1",
                        null,
                        "tag",
                        epoch,
                        status,
                        SwitchReason.PLANNED,
                        TimeWheelLifecycle.ACTIVE,
                        Map.of()));
    }

    private static Switchover attempt(long epoch, String leader, long startedAt) {
        return new Switchover(epoch, leader, FORMER, Set.of(), OptionalLong.of(startedAt));
    }

    private List<Switchovers.Completed> observe(long now) {
        return switchovers.observe(etcd.state(), now, now);
    }

    private long revision() {
        return etcd.state().timeWheels().get("1").modRevision();
    }

    @Test
    void measuresFromTheFirstAttempt() {
        wheel("a", 1, TimeWheelStatus.RUNNING);
        switchovers.started("1", attempt(2, "b", 100));
        wheel("b", 2, TimeWheelStatus.SWITCHING);
        assertEquals(List.of(), observe(110));
        switchovers.started("1", switchovers.current().get("1").next("c", Set.of("b-1")));
        wheel("c", 3, TimeWheelStatus.SWITCHING);
        assertEquals(List.of(), observe(120));
        wheel("c", 3, TimeWheelStatus.RUNNING);
        Switchovers.Completed completed = observe(130).getFirst();
        assertEquals(OptionalLong.of(30), completed.took());
        assertEquals(FORMER, completed.former());
        assertEquals("c", completed.timeWheel().leader());
        assertEquals(List.of(), observe(140));
        assertEquals(Map.of(), switchovers.current());
    }

    /** The mirror is late, which must neither restart the time nor forget anything. */
    @Test
    void anEarlierStateChangesNothing() {
        wheel("b", 2, TimeWheelStatus.SWITCHING);
        observe(0);
        assertEquals(Set.of("1"), switchovers.overdue(Switchovers.LIMIT));
        Switchover next = attempt(3, "c", 7);
        switchovers.started("1", next);
        observe(Switchovers.LIMIT);
        assertEquals(Set.of("1"), switchovers.unseen(etcd.state()));
        assertEquals(Set.of(), switchovers.overdue(3 * Switchovers.LIMIT));
        assertEquals(Map.of("1", next), switchovers.current());
        // It was running before.
        wheel("b", 2, TimeWheelStatus.RUNNING);
        assertEquals(List.of(), observe(Switchovers.LIMIT));
        assertEquals(Map.of("1", next), switchovers.current());

        wheel("c", 3, TimeWheelStatus.SWITCHING);
        long seen = 5 * Switchovers.LIMIT;
        observe(seen);
        assertEquals(Set.of(), switchovers.unseen(etcd.state()));
        assertEquals(Set.of(), switchovers.overdue(seen + Switchovers.LIMIT - 1));
        assertEquals(OptionalLong.of(seen + Switchovers.LIMIT), switchovers.nextDeadline(seen + 1));
        assertEquals(Set.of("1"), switchovers.overdue(seen + Switchovers.LIMIT));
        assertEquals(OptionalLong.empty(), switchovers.nextDeadline(seen + Switchovers.LIMIT));
    }

    @Test
    void anUnknownResultIsRememberedUntilTheMirrorShowsIt() {
        wheel("a", 1, TimeWheelStatus.RUNNING);
        switchovers.possiblyStarted("1", attempt(2, "b", 100), revision());
        assertEquals(List.of(), observe(110));
        assertEquals(Map.of(), switchovers.current());
        // The second attempt is based on the same state. Only one of them can succeed.
        switchovers.possiblyStarted("1", attempt(2, "b", 120), revision());
        wheel("b", 2, TimeWheelStatus.RUNNING);
        assertEquals(OptionalLong.of(30), observe(130).getFirst().took());
    }

    @Test
    void anUnknownResultIsForgottenWhenSomethingElseWasWritten() {
        wheel("a", 1, TimeWheelStatus.RUNNING);
        switchovers.possiblyStarted("1", attempt(2, "b", 100), revision());
        wheel("a", 1, TimeWheelStatus.RUNNING);
        observe(110);
        wheel("b", 2, TimeWheelStatus.SWITCHING);
        observe(120);
        assertEquals(Map.of("1", Switchover.found(2, "b")), switchovers.current());
    }

    @Test
    void anUnknownResultDoesNotRestartTheTimeOfTheCurrentAttempt() {
        wheel("b", 2, TimeWheelStatus.SWITCHING);
        observe(0);
        switchovers.possiblyStarted("1", attempt(3, "c", 1), revision());
        observe(5);
        assertEquals(Set.of("1"), switchovers.overdue(Switchovers.LIMIT));
    }

    @Test
    void doesNotKnowWhenAnotherControllerHasBegun() {
        wheel("b", 2, TimeWheelStatus.SWITCHING);
        observe(10);
        wheel("b", 2, TimeWheelStatus.RUNNING);
        Switchovers.Completed completed = observe(20).getFirst();
        assertEquals(OptionalLong.empty(), completed.took());
        assertEquals(null, completed.former());
    }

    @Test
    void theFirstLeaderOfATimeWheelIsNoSwitch() {
        wheel("b", 1, TimeWheelStatus.SWITCHING);
        observe(10);
        wheel("b", 1, TimeWheelStatus.RUNNING);
        assertEquals(List.of(), observe(20));
    }

    @Test
    void goesOnAfterTheTimeWheelHadNoLeader() {
        wheel("a", 1, TimeWheelStatus.RUNNING);
        switchovers.started("1", attempt(2, "b", 100));
        wheel(null, 2, TimeWheelStatus.UNASSIGNED);
        observe(110);
        assertEquals(Set.of(), switchovers.overdue(2 * Switchovers.LIMIT));
        assertEquals(OptionalLong.of(100), switchovers.current().get("1").startedAt());
    }
}
