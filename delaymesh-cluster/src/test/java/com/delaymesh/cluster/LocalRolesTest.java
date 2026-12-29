// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static com.delaymesh.cluster.PlannerFixture.timeWheel;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.InMemoryEtcd;
import com.delaymesh.cluster.etcd.InMemoryEtcdStore;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class LocalRolesTest {
    private static final LocalIdentity OWN = new LocalIdentity("a", "a-1");

    private final InMemoryEtcd etcd = new InMemoryEtcd();
    private final InMemoryEtcdStore connection = etcd.open();
    private final HookedStore store = new HookedStore(connection);
    private final EtcdMirror mirror = EtcdMirror.create(store);
    private final StateReader reader = new StateReader(mirror);
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final TestStorage storage = new TestStorage();
    private final ManualClock clock = new ManualClock();
    private final AtomicLong skippedNanos = new AtomicLong();
    private LocalRoles roles;

    @AfterEach
    void close() {
        roles.close();
        mirror.close();
        store.close();
    }

    private class Recorder implements LeadershipListener {
        private final String name;

        Recorder(String name) {
            this.name = name;
        }

        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            calls.add(name + "+" + leadership.twId() + "@" + leadership.epoch());
        }

        @Override
        public void onLost(String twId, long epoch) {
            calls.add(name + "-" + twId + "@" + epoch);
        }
    }

    private void start(LeadershipListener... listeners) {
        roles =
                new LocalRoles(
                        OWN,
                        new NodeEndpoint("a", "host", 1),
                        reader,
                        store,
                        List.of(listeners),
                        new TimeWheelCloser(storage.plugin(), clock),
                        () -> System.nanoTime() + skippedNanos.get());
        mirror.start();
        roles.start(mirror);
    }

    private void assign(String twId, String node, String instance, long epoch) {
        TimeWheelRecord timeWheel = timeWheel(null, null, 0, TimeWheelLifecycle.ACTIVE);
        etcd.put(
                EtcdKeys.timeWheel(twId),
                timeWheel.withLeader(node, instance, epoch, SwitchReason.PLANNED).toJson());
    }

    private void assign(String twId, long epoch) {
        assign(twId, "a", "a-1", epoch);
    }

    private void awaitRunning(String twId, long epoch) {
        Await.until(
                "time wheel " + twId + " is running in epoch " + epoch,
                () -> {
                    Versioned<TimeWheelRecord> known = reader.current().timeWheels().get(twId);
                    return known != null
                            && known.value().epoch() == epoch
                            && known.value().status() == TimeWheelStatus.RUNNING;
                });
    }

    private void awaitCall(String call) {
        Await.until(call, () -> calls.contains(call));
    }

    @Test
    void followsTheRecords() {
        start(new Recorder("x"), new Recorder("y"));
        assign("1", 1);
        awaitRunning("1", 1);
        assign("1", 3);
        awaitRunning("1", 3);
        // The same node, but another process.
        assign("1", "a", "a-2", 4);
        awaitCall("y-1@3");
        assertEquals(List.of("x+1@1", "y+1@1", "x+1@3", "y+1@3", "x-1@3", "y-1@3"), calls);
        assertEquals(1, reader.current().timeWheels().get("1").value().unknown().get("later"));
    }

    @Test
    void undoesAFailedTakeoverAndTriesAgain() {
        AtomicInteger failures = new AtomicInteger(2);
        start(
                new Recorder("x"),
                new Recorder("y") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        super.onAcquired(leadership, reason);
                        if (failures.getAndDecrement() > 0) {
                            throw new IllegalStateException("a failure of the test");
                        }
                    }
                });
        long begin = System.nanoTime();
        assign("1", 1);
        // Further changes do not shorten the pause.
        for (int i = 0; i < 20; i++) {
            assign("1", 1);
        }
        awaitRunning("1", 1);
        assertTrue(System.nanoTime() - begin >= Duration.ofSeconds(2).toNanos());
        assertEquals(
                List.of(
                        "x+1@1", "y+1@1", "x-1@1", "y-1@1", "x+1@1", "y+1@1", "x-1@1", "y-1@1",
                        "x+1@1", "y+1@1"),
                calls);
    }

    /** The pause of an earlier epoch ends in the middle of the pause of a later one. */
    @Test
    void eachEpochHasItsOwnPause() {
        long half = SerialTask.RETRY_DELAY.dividedBy(2).toNanos();
        List<Long> attempts = new CopyOnWriteArrayList<>();
        start(
                new Recorder("x") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        super.onAcquired(leadership, reason);
                        attempts.add(System.nanoTime());
                        if (attempts.size() <= 2) {
                            throw new IllegalStateException("a failure of the test");
                        }
                    }
                });
        assign("1", 1);
        awaitCall("x-1@1");
        Await.until("half a pause", () -> System.nanoTime() - attempts.getFirst() >= half);
        assign("1", 2);
        awaitRunning("1", 2);
        assertEquals(List.of("x+1@1", "x-1@1", "x+1@2", "x-1@2", "x+1@2"), calls);
        assertTrue(attempts.get(2) - attempts.get(1) >= 2 * half);
    }

    /** Assigns a time wheel to this node that is being deleted. */
    private void delete(String twId, long epoch) {
        TimeWheelRecord timeWheel = timeWheel(null, null, 0, TimeWheelLifecycle.DELETING);
        etcd.put(
                EtcdKeys.timeWheel(twId),
                timeWheel.withLeader("a", "a-1", epoch, SwitchReason.PLANNED).running().toJson());
    }

    /**
     * Waits until the role has finished what it is doing: it confirms this record in its next
     * check. Before that, the test must change neither the time nor what the role reads.
     */
    private void awaitEndOfCheck(String twId, long epoch) {
        TimeWheelRecord timeWheel = timeWheel(null, null, 0, TimeWheelLifecycle.DELETING);
        long revision =
                etcd.put(
                        EtcdKeys.timeWheel(twId),
                        timeWheel.withLeader("a", "a-1", epoch, SwitchReason.PLANNED).toJson());
        Await.until(
                "the end of the check",
                () -> {
                    Versioned<TimeWheelRecord> known = reader.current().timeWheels().get(twId);
                    return known.modRevision() > revision
                            && known.value().status() == TimeWheelStatus.RUNNING;
                });
    }

    /** Lets time pass, and another change arrive. */
    private void pass(Duration duration, String twId, long epoch) {
        skippedNanos.addAndGet(duration.toNanos());
        delete(twId, epoch);
    }

    private void startWithStorage(String... twIds) {
        for (String twId : twIds) {
            storage.save(twId, "tag", 9);
        }
        start(
                new Recorder("x") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        super.onAcquired(leadership, reason);
                        storage.takeOver(leadership.twId(), leadership.epoch());
                    }
                });
    }

    private void awaitOperations(List<String> operations, String operation, int count) {
        Await.until(
                count + " times " + operation,
                () -> operations.stream().filter(operation::equals).count() == count);
        awaitEndOfCheck("1", 1);
    }

    @Test
    void closesAnUnusedTimeWheelAfterTenSeconds() {
        List<String> operations = new CopyOnWriteArrayList<>();
        storage.before = operations::add;
        startWithStorage("1", "2");
        delete("1", 1);
        awaitCall("x+1@1");
        awaitEndOfCheck("1", 1);
        pass(Duration.ofSeconds(9), "1", 1);
        // Time wheel 2 shows that the change of the first one has been noticed.
        assign("2", 1);
        awaitRunning("2", 1);
        assertEquals(List.of(), List.copyOf(operations));
        pass(Duration.ofSeconds(1), "1", 1);
        awaitCall("x-1@1");
        assertEquals(StoragePlugin.CLOSED_EPOCH, storage.epoch("1"));
        assertEquals(List.of("currentEpoch", "recount", "stat", "takeOver"), operations);
        // Never again, not even in a later epoch.
        delete("1", 2);
        assign("2", 2);
        awaitRunning("2", 2);
        assertEquals(List.of("x+1@1", "x+2@1", "x-1@1", "x+2@2"), calls);
    }

    @Test
    void aTimeWheelThatIsStillUsedIsExaminedEveryMinute() {
        List<String> operations = new CopyOnWriteArrayList<>();
        storage.before = operations::add;
        startWithStorage("1");
        storage.setStat("1", new TimeWheelStat(1, 0, 0));
        delete("1", 1);
        awaitCall("x+1@1");
        awaitEndOfCheck("1", 1);
        pass(Duration.ofSeconds(10), "1", 1);
        awaitOperations(operations, "recount", 1);
        storage.setStat("1", new TimeWheelStat(0, 1, 0));
        pass(Duration.ofSeconds(61), "1", 1);
        awaitOperations(operations, "stat", 1);
        storage.setStat("1", new TimeWheelStat(0, 0, clock.millis()));
        pass(Duration.ofSeconds(61), "1", 1);
        awaitOperations(operations, "stat", 2);
        // The result of a failed attempt is not known, so it is asked for first.
        storage.failures.set(1);
        pass(Duration.ofSeconds(61), "1", 1);
        awaitOperations(operations, "currentEpoch", 4);
        assertEquals(List.of("x+1@1"), calls);
        clock.advance(Duration.ofMillis(1));
        pass(Duration.ofSeconds(61), "1", 1);
        awaitCall("x-1@1");
        assertEquals(StoragePlugin.CLOSED_EPOCH, storage.epoch("1"));
    }

    /** Its former Leader has closed it before it failed. */
    @Test
    void doesNotTryAgainToTakeOverAClosedTimeWheel() {
        storage.setEpoch("1", StoragePlugin.CLOSED_EPOCH);
        startWithStorage("1", "2");
        delete("1", 5);
        awaitCall("x-1@5");
        long failed = System.nanoTime();
        Await.until(
                "longer than the pause",
                () ->
                        System.nanoTime() - failed
                                > SerialTask.RETRY_DELAY.multipliedBy(2).toNanos());
        assign("2", 1);
        awaitRunning("2", 1);
        assertEquals(List.of("x+1@5", "x-1@5", "x+2@1"), calls);
    }

    @Test
    void stopsTryingWhenThereIsAnotherLeader() {
        AtomicBoolean failed = new AtomicBoolean();
        start(
                new Recorder("x") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        super.onAcquired(leadership, reason);
                        if (leadership.twId().equals("1") || failed.compareAndSet(false, true)) {
                            throw new IllegalStateException("a failure of the test");
                        }
                    }
                });
        assign("1", 1);
        awaitCall("x-1@1");
        assign("1", "b", "b-1", 2);
        calls.clear();
        // Fails later than the first one, so that its second attempt would come later as well.
        assign("2", 1);
        awaitRunning("2", 1);
        roles.close();
        assertEquals(List.of("x+2@1", "x-2@1", "x+2@1", "x-2@1"), calls);
    }

    @Test
    void tellsTheOthersWhenAListenerCannotStop() {
        start(
                new Recorder("x") {
                    @Override
                    public void onLost(String twId, long epoch) {
                        super.onLost(twId, epoch);
                        throw new IllegalStateException("a failure of the test");
                    }
                },
                new Recorder("y"));
        assign("1", 1);
        awaitRunning("1", 1);
        assign("1", "b", "b-1", 2);
        awaitCall("y-1@1");
        assertEquals(List.of("x+1@1", "y+1@1", "x-1@1", "y-1@1"), calls);
    }

    /** What happened during a slow takeover is skipped, and other time wheels do not wait. */
    @Test
    void neverAppliesAnOldState() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        start(
                new Recorder("x") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        if (leadership.twId().equals("1") && leadership.epoch() == 1) {
                            waiting.countDown();
                            awaitUninterrupted(release);
                        }
                        super.onAcquired(leadership, reason);
                    }
                });
        assign("1", 1);
        assertTrue(waiting.await(10, TimeUnit.SECONDS));
        assign("1", "b", "b-1", 2);
        assign("1", 3);
        assign("2", 1);
        awaitRunning("2", 1);
        assertEquals(List.of("x+2@1"), calls);
        release.countDown();
        awaitRunning("1", 3);
        assertEquals(List.of("x+2@1", "x+1@1", "x+1@3"), calls);
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        boolean ended = false;
        while (!ended) {
            try {
                latch.await();
                ended = true;
            } catch (InterruptedException e) {
                // Goes on, like something that cannot be interrupted.
            }
        }
    }

    @Test
    void reportsAgainThatATimeWheelIsRunning() {
        AtomicBoolean failed = new AtomicBoolean();
        store.before = HookedStore.failOnce("timewheels/", failed);
        start(new Recorder("x"));
        assign("1", 1);
        awaitRunning("1", 1);
        assertTrue(failed.get());
        assertEquals(List.of("x+1@1"), calls);
    }

    @Test
    void doesNotStopWithoutAConnection() {
        start(new Recorder("x"));
        assign("1", 1);
        awaitRunning("1", 1);
        connection.setConnected(false);
        Await.until("disconnected", () -> !mirror.connected());
        assign("2", 1);
        connection.setConnected(true);
        awaitRunning("2", 1);
        assertEquals(List.of("x+1@1", "x+2@1"), calls);
    }

    @Test
    void closingWaitsForARunningTakeover() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        start(
                new Recorder("x") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        waiting.countDown();
                        awaitUninterrupted(release);
                        super.onAcquired(leadership, reason);
                    }
                });
        assign("1", 1);
        assertTrue(waiting.await(10, TimeUnit.SECONDS));
        Thread closing = Thread.ofPlatform().daemon().start(roles::close);
        Await.until("close waits", () -> closing.getState() == Thread.State.TIMED_WAITING);
        assertEquals(List.of(), calls);
        release.countDown();
        assertTrue(closing.join(Duration.ofSeconds(10)));
        assertEquals(List.of("x+1@1", "x-1@1"), calls);
    }

    /** All time wheels share one limit, and nobody is told anything after it. */
    @Test
    void closingDoesNotWaitForEver() {
        CountDownLatch end = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(3);
        start(
                new Recorder("x") {
                    @Override
                    public void onLost(String twId, long epoch) {
                        awaitUninterrupted(end);
                        returned.countDown();
                    }
                },
                new Recorder("y"));
        for (String twId : List.of("1", "2", "3")) {
            assign(twId, 1);
            awaitRunning(twId, 1);
        }
        calls.clear();
        long begin = System.nanoTime();
        roles.close();
        long seconds = Duration.ofNanos(System.nanoTime() - begin).toSeconds();
        end.countDown();
        assertTrue(seconds >= 4 && seconds < 10, "took " + seconds + " seconds");
        Await.until("the calls have returned", () -> returned.getCount() == 0);
        assertEquals(List.of(), calls);
    }
}
