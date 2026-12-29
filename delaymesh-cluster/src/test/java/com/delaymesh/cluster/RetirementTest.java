// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static com.delaymesh.cluster.PlannerFixture.timeWheel;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class RetirementTest {
    private final PlannerFixture etcd = new PlannerFixture();
    private final TestStorage storage = new TestStorage();
    private final ManualClock clock = new ManualClock();
    private final AtomicLong nanoTime = new AtomicLong(1_000);
    private final Retirement retirement = new Retirement(storage.plugin(), clock, nanoTime::get);

    /** The operations on the storage since the last step. */
    private final List<String> calls = new ArrayList<>();

    private TermMetadata metadata = TermMetadata.EMPTY;

    RetirementTest() {
        storage.before = calls::add;
    }

    private void wheels(int count, TimeWheelLifecycle lifecycle) {
        for (int i = 1; i <= count; i++) {
            etcd.timeWheel(Integer.toString(i), timeWheel("a", "a-1", 3, lifecycle));
            storage.save(Integer.toString(i), "tag", count + 1);
        }
        metadata =
                metadata.withStored(
                        new StoredTimeWheels(
                                IntStream.rangeClosed(1, count)
                                        .mapToObj(Integer::toString)
                                        .collect(Collectors.toMap(id -> id, id -> "tag")),
                                Map.of(),
                                count + 1));
    }

    private void pass(Duration duration) {
        nanoTime.addAndGet(duration.toNanos());
    }

    /** Does the same as a step of the Controller. Returns the time wheels that are deleted now. */
    private Set<String> step(Set<String> unseen) {
        calls.clear();
        Set<String> changed = new HashSet<>();
        ClusterState state = etcd.state();
        retirement.begin(state, metadata);
        Optional<Retirement.Finding> next = retirement.next(state, metadata, unseen);
        while (next.isPresent()) {
            metadata = next.get().metadata();
            next.get()
                    .change()
                    .ifPresent(change -> {
                        etcd.execute(List.of(change));
                        change.writes().forEach(write -> changed.add(write.key()));
                    });
            next = retirement.next(state, metadata, unseen);
        }
        return changed;
    }

    private Set<String> step() {
        return step(Set.of());
    }

    private OptionalLong left() {
        return retirement.untilNextDeadline(Set.of());
    }

    @Test
    void deletesATimeWheelWhenNothingDependsOnIt() {
        wheels(4, TimeWheelLifecycle.RETIRING);
        storage.setStat("1", new TimeWheelStat(1, 0, 0));
        storage.setStat("2", new TimeWheelStat(0, 1, 0));
        storage.setStat("3", new TimeWheelStat(0, 0, clock.millis()));
        storage.setStat("4", new TimeWheelStat(0, 0, clock.millis() - 1));
        assertEquals(Set.of(EtcdKeys.timeWheel("4")), step());
        assertEquals(TimeWheelLifecycle.DELETING, etcd.timeWheel("4").lifecycle());
        assertEquals(3, etcd.timeWheel("4").epoch());
        // The new stage begins at once, the others wait.
        step();
        assertEquals(List.of("currentEpoch"), calls);
        step();
        assertEquals(List.of(), calls);
        assertEquals(OptionalLong.of(Retirement.INTERVAL), left());
        clock.advance(Duration.ofMillis(1));
        pass(Duration.ofMinutes(1));
        assertEquals(Set.of(EtcdKeys.timeWheel("3")), step());
    }

    @Test
    void leavesTheOthersAlone() {
        wheels(1, TimeWheelLifecycle.ACTIVE);
        step();
        assertEquals(List.of(), calls);
        assertEquals(OptionalLong.empty(), left());
    }

    @Test
    void endsAfterTheFirstFailure() {
        wheels(4, TimeWheelLifecycle.RETIRING);
        for (int i = 1; i <= 4; i++) {
            storage.setStat("" + i, new TimeWheelStat(1, 0, 0));
        }
        storage.failures.set(1);
        step();
        assertEquals(1, calls.size());
        step();
        assertEquals(List.of(), calls);
        assertEquals(OptionalLong.of(Retirement.LIMIT), left());
        pass(Duration.ofSeconds(1));
        // Goes on with the next one. The first one waits for the next round.
        step();
        assertEquals(3, calls.size());
        pass(Duration.ofSeconds(59));
        step();
        assertEquals(1, calls.size());
        pass(Duration.ofSeconds(1));
        step();
        assertEquals(3, calls.size());
    }

    @Test
    void endsAfterASecondInAll() {
        wheels(5, TimeWheelLifecycle.RETIRING);
        for (int i = 1; i <= 5; i++) {
            storage.setStat("" + i, new TimeWheelStat(1, 0, 0));
        }
        storage.before =
                operation -> {
                    calls.add(operation);
                    pass(Duration.ofMillis(400));
                };
        step();
        assertEquals(3, calls.size());
        step();
        assertEquals(List.of(), calls);
        pass(Duration.ofSeconds(1));
        step();
        assertEquals(2, calls.size());
    }

    @Test
    void waitsForItsOwnWrites() {
        wheels(2, TimeWheelLifecycle.RETIRING);
        Set<String> unseen = Set.of(EtcdKeys.timeWheel("1"));
        assertEquals(Set.of(EtcdKeys.timeWheel("2")), step(unseen));
        // There is no deadline for it, which would have passed already.
        assertEquals(OptionalLong.of(Retirement.INTERVAL), retirement.untilNextDeadline(unseen));
        assertEquals(OptionalLong.of(0), left());
        assertEquals(Set.of(EtcdKeys.timeWheel("1")), step());
    }

    @Test
    void deletesWhatIsClosedInTheRightOrder() {
        wheels(1, TimeWheelLifecycle.DELETING);
        step();
        assertTrue(!metadata.stored().isClosed("1"));
        storage.setEpoch("1", StoragePlugin.CLOSED_EPOCH);
        pass(Duration.ofMinutes(1));
        step();
        assertTrue(metadata.stored().isClosed("1"));
        // As long as it is in ETCD, it stays in the storage.
        step();
        assertEquals(List.of(), calls);
        etcd.execute(MetadataPlanner.repair(etcd.state(), metadata).stream().toList());
        assertEquals(Map.of(), etcd.state().timeWheels());
        storage.failures.set(1);
        step();
        assertEquals(1, storage.loadMeta().timeWheels().size());
        pass(Duration.ofMinutes(1));
        step();
        assertEquals(List.of("deleteTimeWheel"), calls);
        assertEquals(List.of(), storage.loadMeta().timeWheels());
        assertTrue(!metadata.stored().contains("1"));
        pass(Duration.ofMinutes(1));
        step();
        assertEquals(List.of(), calls);
    }

    @Test
    void tellsWhetherATimeWheelIsClosed() {
        wheels(3, TimeWheelLifecycle.DELETING);
        storage.setEpoch("2", StoragePlugin.CLOSED_EPOCH);
        retirement.begin(etcd.state(), metadata);
        assertEquals(Retirement.Answer.OPEN, retirement.ask("1"));
        assertEquals(Retirement.Answer.CLOSED, retirement.ask("2"));
        storage.failures.set(1);
        assertEquals(Retirement.Answer.UNKNOWN, retirement.ask("3"));
        calls.clear();
        // Not even asked during the pause. After it, only those that have not failed.
        assertEquals(Retirement.Answer.UNKNOWN, retirement.ask("1"));
        assertEquals(List.of(), calls);
        pass(Duration.ofSeconds(1));
        assertEquals(Retirement.Answer.UNKNOWN, retirement.ask("3"));
        assertEquals(List.of(), calls);
        assertEquals(Retirement.Answer.OPEN, retirement.ask("1"));
        pass(Duration.ofMinutes(1));
        step();
        assertEquals(Retirement.Answer.OPEN, retirement.ask("3"));
    }

    @Test
    void anotherTermBeginsAgain() {
        wheels(1, TimeWheelLifecycle.RETIRING);
        storage.failures.set(1);
        step();
        retirement.beginTerm(2);
        assertEquals(Set.of(EtcdKeys.timeWheel("1")), step());
    }
}
