// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static com.delaymesh.cluster.PlannerFixture.timeWheel;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.NodeStatus;
import com.delaymesh.cluster.etcd.RingRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * What the Controller does with a mirror that is controlled by the test: it shows exactly the state
 * that is passed to {@link #plan}. Node c is the Controller and has a stable cluster at first.
 */
class DistributionTest {
    private final PlannerFixture etcd = new PlannerFixture();
    private final AtomicLong nanoTime = new AtomicLong(1_000);
    private final ControllerMemory memory =
            new ControllerMemory(new LocalIdentity("c", "c-1"), nanoTime::get);
    private final Distribution distribution = new Distribution(3, new ControllerPlanner(3));
    private TermMetadata metadata;

    DistributionTest() {
        for (String node : List.of("a", "b", "c")) {
            etcd.node(node, NodeStatus.READY);
        }
        stored(9);
        memory.observe(etcd.state(), true, 1);
        memory.beginTerm();
    }

    private void stored(int timeWheels) {
        Map<String, String> tags =
                IntStream.rangeClosed(1, timeWheels)
                        .mapToObj(Integer::toString)
                        .collect(Collectors.toMap(Function.identity(), twId -> "tag"));
        metadata =
                TermMetadata.EMPTY.withStored(new StoredTimeWheels(tags, Map.of(), timeWheels + 1));
        etcd.nextNumber(timeWheels + 1);
    }

    private void wheels(int count, String leader) {
        for (int i = 0; i < count; i++) {
            int number = etcd.state().timeWheels().size() + 1;
            String follower = List.of("a", "b", "c").get(("abc".indexOf(leader) + 1 + i % 2) % 3);
            etcd.timeWheel(
                    Integer.toString(number),
                    timeWheel(leader, leader + "-1", 1, TimeWheelLifecycle.ACTIVE)
                            .withFollower(follower));
        }
    }

    private void pass(int seconds) {
        nanoTime.addAndGet(Duration.ofSeconds(seconds).toNanos());
    }

    private List<Change> plan(ClusterState mirrored) {
        memory.observe(mirrored, true, 1);
        memory.completed(mirrored);
        return distribution.plan(mirrored, metadata, memory.pace(mirrored), nanoTime.get());
    }

    private void write(List<Change> changes, ClusterState state) {
        etcd.execute(changes);
        changes.forEach(change -> memory.written(change, state));
    }

    /** The new Leader is running, and has written this over the change of the Controller. */
    private void takenOver(String twId) {
        etcd.timeWheel(twId, etcd.timeWheel(twId).running());
    }

    /** Chooses Followers until something else is planned, or nothing. */
    private List<Change> planAfterFollowers() {
        ClusterState state = etcd.state();
        List<Change> changes = plan(state);
        while (!changes.isEmpty() && isAboutFollowers(changes.getFirst())) {
            write(changes, state);
            state = etcd.state();
            changes = plan(state);
        }
        return changes;
    }

    private static boolean isAboutFollowers(Change change) {
        return change.descriptions().getFirst().contains("its Follower is now");
    }

    private static Set<String> movedIn(List<Change> changes) {
        return changes.stream()
                .flatMap(change -> change.handovers().stream())
                .collect(Collectors.toSet());
    }

    @Test
    void handsOverToANewNode() {
        wheels(5, "a");
        wheels(4, "b");
        ClusterState before = etcd.state();
        assertEquals(List.of(), plan(before));
        pass(30);
        List<Change> changes = plan(before);
        assertEquals(2, changes.size());
        write(changes, before);
        String twId = movedIn(changes).iterator().next();
        TimeWheelRecord moved = etcd.timeWheel(twId);
        assertEquals("c", moved.leader());
        assertEquals("c-1", moved.leaderInstance());
        assertEquals(2, moved.epoch());
        assertEquals(SwitchReason.PLANNED, moved.switchReason());
        assertTrue(changes.getFirst().descriptions().getFirst().contains("to balance the nodes"));
    }

    /** With the old state, it would look as if two more were possible. */
    @Test
    void waitsUntilTheMirrorShowsTheHandovers() {
        wheels(9, "a");
        ClusterState before = etcd.state();
        pass(30);
        plan(before);
        List<Change> first = plan(before);
        write(first, before);
        assertEquals(2, movedIn(first).size());
        assertEquals(List.of(), plan(before));
        pass(9);
        assertEquals(List.of(), plan(before));

        movedIn(first).forEach(this::takenOver);
        // The mirror never shows what the Controller has written, only what came after it.
        List<Change> second = planAfterFollowers();
        assertEquals(2, movedIn(second).size());
        assertTrue(movedIn(second).stream().noneMatch(movedIn(first)::contains));
    }

    @Test
    void waitsForAllOfTheHandovers() {
        wheels(9, "a");
        pass(30);
        ClusterState before = etcd.state();
        plan(before);
        List<Change> first = plan(before);
        etcd.execute(List.of(first.get(0)));
        ClusterState half = etcd.state();
        etcd.execute(List.of(first.get(1)));
        first.forEach(change -> memory.written(change, before));
        assertEquals(Set.of(), movedIn(plan(half)));
    }

    @Test
    void goesOnTenSecondsAfterAnUnknownResult() {
        wheels(9, "a");
        ClusterState state = etcd.state();
        plan(state);
        pass(30);
        List<Change> first = plan(state);
        // It is never executed.
        first.forEach(change -> memory.possiblyWritten(change, state));
        pass(9);
        assertEquals(List.of(), plan(state));
        pass(1);
        // The same ones: they have not been moved, so there is no reason to wait for a minute.
        assertEquals(movedIn(first), movedIn(plan(state)));
    }

    /** Without a connection, the mirror cannot show the result. */
    @Test
    void onlyConnectedTimeCountsForAnUnknownResult() {
        wheels(9, "a");
        ClusterState state = etcd.state();
        plan(state);
        pass(30);
        plan(state).forEach(change -> memory.possiblyWritten(change, state));
        pass(5);
        memory.observe(state, false, 1);
        pass(60);
        memory.observe(state, true, 2);
        pass(4);
        assertEquals(List.of(), plan(state));
        pass(1);
        assertEquals(2, movedIn(plan(state)).size());
    }

    /** It takes effect later, and then it counts. */
    @Test
    void anUnknownResultMayBeASuccess() {
        wheels(9, "a");
        ClusterState before = etcd.state();
        plan(before);
        pass(30);
        List<Change> first = plan(before);
        etcd.execute(first);
        first.forEach(change -> memory.possiblyWritten(change, before));
        assertEquals(List.of(), plan(before));
        movedIn(first).forEach(this::takenOver);
        Set<String> second = movedIn(planAfterFollowers());
        assertEquals(2, second.size());
        assertTrue(second.stream().noneMatch(movedIn(first)::contains));
    }

    /** Only the time wheels that have not been written may get another Follower meanwhile. */
    @Test
    void repairsFollowersWithoutWaiting() {
        wheels(9, "a");
        ClusterState before = etcd.state();
        plan(before);
        pass(30);
        List<Change> first = plan(before);
        write(first, before);
        String other =
                before.timeWheels().keySet().stream()
                        .filter(twId -> !movedIn(first).contains(twId))
                        .findFirst()
                        .orElseThrow();
        etcd.timeWheel(other, etcd.timeWheel(other).withFollower(null));
        ClusterState shown = etcd.state();
        memory.observe(shown, true, 1);
        Pace pace = memory.pace(shown);
        Pace unseen =
                new Pace(
                        false,
                        movedIn(first).stream()
                                .map(EtcdKeys::timeWheel)
                                .collect(Collectors.toSet()),
                        pace.now(),
                        pace.stableSince(),
                        pace.lastMovedAt());
        List<Change> changes = distribution.plan(shown, metadata, unseen, 0);
        assertEquals(1, changes.size());
        etcd.execute(changes);
        assertNotEquals(null, etcd.timeWheel(other).follower());
        assertEquals(1, etcd.timeWheel(other).epoch());
    }

    @Test
    void doesNothingWhileNodesAreExpectedToComeBack() {
        wheels(9, "a");
        etcd.timeWheel("1", etcd.timeWheel("1").withFollower(null));
        Pace waiting = new Pace(true, Set.of(), 100_000, 0, Map.of());
        assertEquals(List.of(), distribution.plan(etcd.state(), metadata, waiting, 0));
        Pace pace = new Pace(false, Set.of(), 100_000, 0, Map.of());
        assertEquals(1, distribution.plan(etcd.state(), metadata, pace, 0).size());
    }

    @Test
    void addsAndPublishesTimeWheels() {
        wheels(2, "a");
        wheels(2, "b");
        wheels(2, "c");
        stored(6);
        etcd.ring(1, "1", "2", "3", "4", "5", "6");
        plan(etcd.state());
        pass(30);
        write(plan(etcd.state()), etcd.state());
        assertEquals(10, etcd.state().nextNumber().value());
        assertEquals(TimeWheelLifecycle.CREATING, etcd.timeWheel("9").lifecycle());
        assertEquals(1, etcd.state().ring().value().version());
        stored(9);
        for (String twId : List.of("7", "8", "9")) {
            assertEquals(List.of(), planAfterFollowers());
            String node = List.of("a", "b", "c").get(Integer.parseInt(twId) - 7);
            etcd.timeWheel(
                    twId,
                    etcd.timeWheel(twId)
                            .withLeader(node, node + "-1", 1, SwitchReason.PLANNED)
                            .running());
        }
        List<Change> published = planAfterFollowers();
        assertEquals(1, published.size());
        etcd.execute(published);
        assertEquals(
                new RingRecord(2, List.of("1", "2", "3", "4", "5", "6", "7", "8", "9")),
                etcd.state().ring().value());
    }

    @Test
    void reactivatesTogetherWithTheRing() {
        wheels(3, "a");
        wheels(3, "b");
        wheels(3, "c");
        etcd.timeWheel("9", etcd.timeWheel("9").withLifecycle(TimeWheelLifecycle.RETIRING));
        etcd.ring(4, "1", "2", "3", "4", "5", "6", "7", "8");
        plan(etcd.state());
        pass(30);
        List<Change> changes = plan(etcd.state());
        assertEquals(1, changes.size());
        etcd.execute(changes);
        assertEquals(TimeWheelLifecycle.ACTIVE, etcd.timeWheel("9").lifecycle());
        assertEquals(5, etcd.state().ring().value().version());
        assertEquals(9, etcd.state().ring().value().twIds().size());
    }

    /** They are still there, so nothing takes their place. */
    @Test
    void addsNothingWhileTimeWheelsAreNotVisible() {
        wheels(2, "a");
        wheels(2, "b");
        wheels(2, "c");
        plan(etcd.state());
        pass(30);
        // The storage has nine.
        assertEquals(List.of(), plan(etcd.state()));
        ClusterState mirrored = etcd.state();
        stored(6);
        metadata = metadata.skippingUnreadable(etcd.unreadable(EtcdKeys.timeWheel("1")));
        assertEquals(List.of(), plan(mirrored));
    }

    @Test
    void ignoresClosedTimeWheels() {
        wheels(3, "a");
        wheels(3, "b");
        wheels(3, "c");
        wheels(3, "a");
        stored(12);
        StoredTimeWheels stored = metadata.stored();
        for (String twId : List.of("10", "11", "12")) {
            stored = stored.withClosed(twId);
        }
        metadata = metadata.withStored(stored);
        assertEquals(StoragePlugin.CLOSED_EPOCH, stored.epoch("12"));
        plan(etcd.state());
        pass(30);
        assertEquals(List.of(), plan(etcd.state()));
    }

    /** Hands a time wheel over, and lets this fail. */
    private Set<String> failToTakeOver() {
        plan(etcd.state());
        pass(30);
        List<Change> handovers = planAfterFollowers();
        Set<String> moved = movedIn(handovers);
        assertEquals(2, moved.size());
        write(handovers, etcd.state());
        plan(etcd.state());
        pass(10);
        ClusterState late = etcd.state();
        plan(late);
        List<Change> back = new LeaderPlanner(late, metadata, memory.progress(late)).plan();
        assertEquals(moved.size(), back.size());
        write(back, late);
        moved.forEach(twId -> assertEquals("a", etcd.timeWheel(twId).leader()));
        moved.forEach(this::takenOver);
        return moved;
    }

    @Test
    void pausesWhenANodeCannotTakeOver() {
        wheels(5, "a");
        wheels(2, "b");
        wheels(2, "c");
        failToTakeOver();
        pass(599);
        assertEquals(Set.of(), movedIn(planAfterFollowers()));
        pass(1);
        assertTrue(!movedIn(planAfterFollowers()).isEmpty());
    }

    @Test
    void aRestartEndsThePause() {
        wheels(5, "a");
        wheels(2, "b");
        wheels(2, "c");
        failToTakeOver();
        pass(60);
        assertEquals(Set.of(), movedIn(planAfterFollowers()));
        etcd.restart("b");
        planAfterFollowers();
        pass(30);
        // The other one has failed as well.
        assertEquals(Set.of(), movedIn(planAfterFollowers()));
        etcd.restart("c");
        // The pause is over, but the nodes have only just changed.
        assertEquals(List.of(), planAfterFollowers());
        pass(29);
        assertEquals(List.of(), planAfterFollowers());
        pass(1);
        assertTrue(!movedIn(planAfterFollowers()).isEmpty());
    }

    @Test
    void aNewTermForgetsThePause() {
        wheels(5, "a");
        wheels(2, "b");
        wheels(2, "c");
        failToTakeOver();
        memory.beginTerm();
        assertEquals(Set.of(), movedIn(planAfterFollowers()));
        pass(30);
        assertTrue(!movedIn(planAfterFollowers()).isEmpty());
    }

    /** The mirror may never show that the node was away. */
    @Test
    void aRestartStartsTheStablePeriodAgain() {
        wheels(9, "a");
        plan(etcd.state());
        pass(29);
        etcd.restart("b");
        plan(etcd.state());
        pass(29);
        assertEquals(List.of(), plan(etcd.state()));
        pass(1);
        assertEquals(2, movedIn(plan(etcd.state())).size());
    }

    /** A node that becomes not ready may recover. */
    @Test
    void everyChangeOfTheNodesStartsTheStablePeriodAgain() {
        wheels(9, "a");
        plan(etcd.state());
        pass(29);
        etcd.node("b", NodeStatus.NOT_READY);
        plan(etcd.state());
        pass(29);
        etcd.node("b", NodeStatus.READY);
        plan(etcd.state());
        pass(29);
        assertEquals(Set.of(), movedIn(plan(etcd.state())));
        pass(1);
        assertEquals(2, movedIn(plan(etcd.state())).size());
    }
}
