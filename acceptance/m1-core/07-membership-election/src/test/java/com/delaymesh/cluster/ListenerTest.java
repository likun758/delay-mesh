// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.Cluster.Node;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Check 7: how the other modules learn what this node is responsible for. */
class ListenerTest {
    private final Cluster cluster = new Cluster();
    private final List<String> calls = new CopyOnWriteArrayList<>();

    @AfterEach
    void close() {
        cluster.close();
    }

    private class Recorder implements LeadershipListener {
        private final String name;

        Recorder(String name) {
            this.name = name;
        }

        @Override
        public void onAcquired(Leadership leadership, SwitchReason reason) {
            calls.add(name + "+" + leadership.twId() + "@" + leadership.epoch() + " " + reason);
        }

        @Override
        public void onLost(String twId, long epoch) {
            calls.add(name + "-" + twId + "@" + epoch);
        }
    }

    private void assign(String twId, String leader, String instance, long epoch) {
        TimeWheelRecord wheel = cluster.wheels().get(twId);
        Etcd.put(
                cluster.prefix + "timewheels/" + twId,
                new TimeWheelRecord(
                                leader,
                                instance,
                                null,
                                wheel.hashTag(),
                                epoch,
                                TimeWheelStatus.SWITCHING,
                                SwitchReason.PLANNED,
                                wheel.lifecycle(),
                                Map.of())
                        .toJson());
    }

    @Test
    void callsAllListenersInOrder() {
        cluster.timeWheels = 1;
        Node node = cluster.start("a", new Recorder("x"), new Recorder("y"));
        cluster.waitUntilRunning();
        assertEquals(List.of("x+1@1 FAILOVER", "y+1@1 FAILOVER"), calls);

        calls.clear();
        assign("1", "a", node.instance(), 5);
        cluster.waitUntilRunning();
        assertEquals(List.of("x+1@5 PLANNED", "y+1@5 PLANNED"), calls);

        calls.clear();
        node.close();
        assertEquals(List.of("x-1@5", "y-1@5"), calls);
    }

    @Test
    void repeatsAFailedTakeover() {
        cluster.timeWheels = 1;
        AtomicInteger failures = new AtomicInteger(2);
        long start = System.nanoTime();
        cluster.start(
                "a",
                new Recorder("x"),
                new Recorder("y") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        super.onAcquired(leadership, reason);
                        if (failures.getAndDecrement() > 0) {
                            throw new IllegalStateException("cannot take over");
                        }
                    }
                });
        cluster.waitUntilRunning();
        assertTrue(System.nanoTime() - start > 1_900_000_000L, "repeated too early");
        List<String> failed = List.of("x+1@1 FAILOVER", "y+1@1 FAILOVER", "x-1@1", "y-1@1");
        assertEquals(failed, calls.subList(0, 4));
        assertEquals(failed, calls.subList(4, 8));
        assertEquals(failed.subList(0, 2), calls.subList(8, calls.size()));
    }

    /** One that throws in {@code onLost} must not keep the others from stopping. */
    @Test
    void tellsAllListenersThatItIsNoLongerTheLeader() {
        cluster.timeWheels = 1;
        Node node =
                cluster.start(
                        "a",
                        new Recorder("x") {
                            @Override
                            public void onLost(String twId, long epoch) {
                                super.onLost(twId, epoch);
                                throw new IllegalStateException("cannot stop");
                            }
                        },
                        new Recorder("y"));
        cluster.waitUntilRunning();
        Node other = cluster.start("b");
        calls.clear();
        assign("1", "b", other.instance(), 2);
        Waiting.until(Cluster.LIMIT, () -> calls.contains("y-1@1"), "stopped");
        assertEquals(List.of("x-1@1", "y-1@1"), calls);
        assertTrue(node.events.contains("-1@1"));
    }

    /** One slow time wheel holds up neither the others nor the order of its own calls. */
    @Test
    void timeWheelsAreIndependent() {
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean waiting = new AtomicBoolean();
        Recorder slow =
                new Recorder("x") {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {
                        if (leadership.twId().equals("1") && leadership.epoch() == 5) {
                            waiting.set(true);
                            try {
                                release.await();
                            } catch (InterruptedException e) {
                                throw new IllegalStateException(e);
                            }
                        }
                        super.onAcquired(leadership, reason);
                    }
                };
        Node node = cluster.start("a", slow);
        cluster.waitUntilRunning();
        calls.clear();
        assign("1", "a", node.instance(), 5);
        Waiting.until(Cluster.LIMIT, waiting::get, "time wheel 1 is waiting");
        assign("2", "a", node.instance(), 5);
        Waiting.until(Duration.ofSeconds(5), () -> calls.contains("x+2@5 PLANNED"), "time wheel 2");
        // The Controller gives it back to this node, because the other one does not exist.
        assign("1", "other", "0123456789abcdef", 6);
        Waiting.sleep(1_000);
        assertEquals(List.of("x+2@5 PLANNED"), calls);
        release.countDown();
        cluster.waitUntilRunning();
        List<String> first = calls.stream().filter(call -> call.contains("1@")).toList();
        assertEquals("x+1@5 PLANNED", first.getFirst());
        assertEquals("x+1@7 FAILOVER", first.getLast());
    }

    /** It would otherwise work for a time wheel that this node has given up. */
    @Test
    void waitsForARunningTakeoverWhenItCloses() throws InterruptedException {
        cluster.timeWheels = 1;
        CountDownLatch started = new CountDownLatch(1);
        Node node =
                cluster.start(
                        "a",
                        new Recorder("x") {
                            @Override
                            public void onAcquired(Leadership leadership, SwitchReason reason) {
                                started.countDown();
                                Waiting.sleep(1_500);
                                super.onAcquired(leadership, reason);
                            }
                        });
        assertTrue(started.await(20, TimeUnit.SECONDS));
        node.close();
        Waiting.sleep(2_000);
        assertEquals(List.of("x+1@1 FAILOVER", "x-1@1"), calls);
    }

    /** The record changes between taking over and reporting it. */
    @Test
    void reportsTheTakeoverInSpiteOfAConflict() {
        cluster.timeWheels = 1;
        Node node = cluster.node("a");
        AtomicBoolean once = new AtomicBoolean();
        node.store.before =
                commit -> {
                    TimeWheelRecord wheel = cluster.wheels().get("1");
                    if (commit.changes("timewheels/1")
                            && wheel != null
                            && wheel.status() == TimeWheelStatus.SWITCHING
                            && once.compareAndSet(false, true)) {
                        Etcd.put(cluster.prefix + "timewheels/1", wheel.toJson());
                    }
                };
        node.start();
        cluster.waitUntilRunning();
        assertTrue(once.get());
        assertEquals(List.of("+1@1"), node.events);
    }

    /** Section 9, in the worst case: nothing that closing waits for ever happens. */
    @Test
    void closesInTimeWithAHangingListener() {
        CountDownLatch end = new CountDownLatch(1);
        LeadershipListener hanging =
                new LeadershipListener() {
                    @Override
                    public void onAcquired(Leadership leadership, SwitchReason reason) {}

                    @Override
                    public void onLost(String twId, long epoch) {
                        boolean ended = false;
                        while (!ended) {
                            try {
                                end.await();
                                ended = true;
                            } catch (InterruptedException e) {
                                // Goes on, like something that cannot be interrupted.
                            }
                        }
                    }
                };
        Node node = cluster.start("a", hanging);
        cluster.waitUntilRunning();
        node.proxy.refuse(true);
        long start = System.nanoTime();
        try {
            node.close();
            Duration time = Duration.ofNanos(System.nanoTime() - start);
            // The specification allows 15 seconds, and a computer that is busy needs a little more.
            assertTrue(time.toMillis() < 17_000, "took " + time);
        } finally {
            end.countDown();
        }
    }
}
