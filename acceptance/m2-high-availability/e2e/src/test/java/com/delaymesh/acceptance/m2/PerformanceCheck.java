// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.storage.redis.RedisStoragePlugin;
import com.delaymesh.timewheel.TimeWheelConfig;
import com.delaymesh.timewheel.TimeWheelManager;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntConsumer;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.extension.TestWatcher;

/**
 * The thresholds and the assumptions of docs/specs/m2-high-availability/README.md, sections 5 and
 * 6. It is started by performance.sh only, because its name does not end in Test.
 */
@Timeout(3_600)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PerformanceCheck {
    /** Less than 100 is a trial of this program, whose result says nothing. */
    private static final int PERCENT = Integer.getInteger("performance.percent", 100);

    private static final int ENTRIES = scaled(250_000);
    private static final int ROUNDS = scaled(50);

    /** Each node leads one time wheel, so that few messages are enough to fill them. */
    private static final Map<String, String> SETTINGS =
            Map.of(
                    "DELAYMESH_TIMEWHEELS_PER_NODE", "1",
                    "DELAYMESH_TIMEWHEEL_MAX_PENDING", "1000000");

    /** Two time wheels change their Leader together, as after the failure of a node before. */
    private static final List<String> MOVED = List.of("1", "2");

    private static final int CONNECTIONS = 32;
    private static final List<String> ROWS = Collections.synchronizedList(new ArrayList<>());

    /** When something succeeded in a time wheel. */
    private record Success(String wheel, long at) {}

    private static int scaled(int amount) {
        return Math.max(1, (int) ((long) amount * PERCENT / 100));
    }

    @BeforeEach
    void startWithAnEmptyRedis() {
        Services.emptyRedisWithFollower();
    }

    @AfterAll
    static void writeReport() throws IOException {
        Runtime runtime = Runtime.getRuntime();
        List<String> lines = new ArrayList<>();
        lines.add("# Performance of M2");
        lines.add("");
        if (PERCENT != 100) {
            lines.add("**A trial with " + PERCENT + "% of the load. This is not a result.**");
            lines.add("");
        }
        lines.add(
                "%s %s, %d cores, Java %s, three nodes, Redis with AOF and a replica"
                        .formatted(
                                System.getProperty("os.name"),
                                System.getProperty("os.arch"),
                                runtime.availableProcessors(),
                                Runtime.version()));
        lines.add("");
        lines.add("| Check | Measured | Required | Result |");
        lines.add("|---|---|---|---|");
        lines.addAll(ROWS);
        Path report = Path.of(System.getProperty("performance.report"));
        Files.createDirectories(report.getParent());
        Files.write(report, lines);
    }

    /** Adds a line to the report, whether or not the value is good enough. */
    private static void record(String check, String measured, String required, boolean good) {
        row(check, measured, required, good ? "passed" : "**failed**");
    }

    /** Adds a value that has no threshold. */
    private static void inform(String what, String measured) {
        row(what, measured, "", "information");
    }

    private static void row(String check, String measured, String required, String result) {
        ROWS.add("| %s | %s | %s | %s |".formatted(check, measured, required, result));
    }

    /** A check that ends early has not recorded its values, and must not be missing. */
    @RegisterExtension
    static final TestWatcher WATCHER =
            new TestWatcher() {
                @Override
                public void testFailed(ExtensionContext context, Throwable cause) {
                    String reason =
                            String.valueOf(cause.getMessage()).lines().findFirst().orElse("");
                    row(context.getDisplayName(), "failed: " + reason, "", "**failed**");
                }
            };

    private static String summary(Collection<Long> values) {
        List<Long> sorted = values.stream().sorted().toList();
        return "%d times, half within %d ms, at most %d ms"
                .formatted(sorted.size(), sorted.get(sorted.size() / 2), sorted.getLast());
    }

    /** Runs the task for 0 to count - 1, a limited number of them at the same time. */
    private static void inParallel(int count, IntConsumer task) {
        AtomicInteger next = new AtomicInteger();
        Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < CONNECTIONS; i++) {
                executor.execute(() -> {
                    for (int n = next.getAndIncrement(); n < count; n = next.getAndIncrement()) {
                        try {
                            task.accept(n);
                        } catch (RuntimeException | AssertionError e) {
                            failures.add(e);
                        }
                    }
                });
            }
        }
        assertTrue(failures.isEmpty(), () -> failures.size() + " failed: " + failures.peek());
    }

    private static Node.Reply submit(Node node, long deliverAt) {
        return node.submit(
                """
                {"deliver_at": %d, "sink_type": "test", "sink_config": {"destination": "a"}, \
                "payload": "aGk="}
                """
                        .formatted(deliverAt));
    }

    private static String send(Node node, long deliverAt) {
        Node.Reply reply = submit(node, deliverAt);
        assertEquals(201, reply.status(), () -> reply.body().toString());
        return reply.text("message_id");
    }

    private static String wheel(String messageId) {
        return MessageRef.parse(messageId).twId();
    }

    private static Cluster cluster() {
        Cluster cluster = new Cluster(3, SETTINGS, "1g");
        try {
            Waiting.until(300, () -> cluster.balanced(3, 1, 2, 3));
            return cluster;
        } catch (AssertionError e) {
            cluster.close();
            throw e;
        }
    }

    /**
     * Fills each time wheel. The messages are due soon enough to be loaded by a new Leader at any
     * time of an hour, which covers at least the next 60 minutes.
     *
     * @return when the first of them is due, which must not happen during the measurement
     */
    private static long fill(Cluster cluster) {
        long due = System.currentTimeMillis() + Duration.ofMinutes(55).toMillis();
        Map<String, AtomicInteger> counts = new ConcurrentHashMap<>();
        MOVED.forEach(id -> counts.put(id, new AtomicInteger()));
        while (counts.entrySet().stream()
                .anyMatch(e -> MOVED.contains(e.getKey()) && e.getValue().get() < ENTRIES)) {
            inParallel(
                    Math.max(100, ENTRIES / 10),
                    i -> {
                        String id = send(cluster.node(i % 3 + 1), due + i % 60_000);
                        counts.computeIfAbsent(wheel(id), w -> new AtomicInteger())
                                .incrementAndGet();
                    });
        }
        return due;
    }

    /** Waits for the deliveries of these messages, and returns the first one of each. */
    private static Map<String, Delivery> deliveries(Cluster cluster, Set<String> messages) {
        long end = System.currentTimeMillis() + 90_000;
        while (true) {
            Map<String, Delivery> first = new HashMap<>();
            for (Delivery delivery : cluster.node(1).deliveries()) {
                if (messages.contains(delivery.messageId())) {
                    first.putIfAbsent(delivery.messageId(), delivery);
                }
            }
            if (first.size() == messages.size()) {
                return first;
            }
            assertTrue(
                    System.currentTimeMillis() < end,
                    () -> first.size() + " of " + messages.size() + " delivered");
            Waiting.sleep(500);
        }
    }

    /** The thresholds of the failover. */
    @Test
    @Order(1)
    void p1TakesOverAfterAKill() {
        List<Long> leases = new ArrayList<>();
        List<Long> scheduling = new ArrayList<>();
        List<Long> takeovers = new ArrayList<>();
        try (Cluster cluster = cluster()) {
            long due = fill(cluster);
            for (int round = 0; round < ROUNDS; round++) {
                // Every other time it is the Controller as well.
                int controller = cluster.controller();
                int victim = round % 2 == 0 ? controller : controller % 3 + 1;
                int other = victim % 3 + 1;
                cluster.lead(victim, MOVED);
                Set<String> messages = ConcurrentHashMap.newKeySet();
                long first = System.currentTimeMillis() + 2_000;
                inParallel(600, i -> messages.add(send(cluster.node(other), first + i * 20L)));
                long killed = System.currentTimeMillis();
                cluster.node(victim).kill();
                // The Controller may just have given one of them back, to balance the nodes.
                Set<String> led = ledBy(cluster, victim);
                Map<String, Long> assigned = assigned(cluster, victim, led, killed, leases);
                Map<String, Long> caughtUp = new TreeMap<>();
                for (Delivery d : deliveries(cluster, messages).values()) {
                    String id = wheel(d.messageId());
                    // What was due before the new Leader was known had to wait for it.
                    if (assigned.containsKey(id)
                            && d.startedAt() > killed + 1_000
                            && d.deliverAt() <= assigned.get(id)) {
                        caughtUp.merge(id, d.startedAt(), Math::max);
                    }
                }
                assertEquals(led, caughtUp.keySet());
                assertTrue(!led.isEmpty(), "the node led nothing");
                caughtUp.forEach((id, at) -> {
                    scheduling.add(at - killed);
                    takeovers.add(at - assigned.get(id));
                });
                cluster.node(victim).start().ready();
                assertTrue(System.currentTimeMillis() < due, "the measurement took too long");
            }
        }
        boolean passed = Collections.max(scheduling) <= 10_000;
        record(
                "From kill -9 until everything overdue was started",
                summary(scheduling) + ", for the time wheels of " + ROUNDS + " nodes",
                "each within 10 s",
                passed);
        inform("The part until the lease has expired", summary(leases));
        inform(
                "The part after a new Leader was chosen, with "
                        + ENTRIES
                        + " messages in each time wheel",
                summary(takeovers));
        assertTrue(passed, "failover");
    }

    /** Returns when each time wheel of the node got another Leader. */
    private static Map<String, Long> assigned(
            Cluster cluster, int victim, Set<String> led, long killed, List<Long> leases) {
        Map<String, Long> assigned = new TreeMap<>();
        boolean expired = false;
        while (assigned.size() < led.size()) {
            if (!expired && !cluster.registered(victim)) {
                expired = true;
                leases.add(System.currentTimeMillis() - killed);
            }
            Map<String, TimeWheelRecord> wheels = cluster.wheels();
            long now = System.currentTimeMillis();
            for (String id : led) {
                if (!Cluster.id(victim).equals(wheels.get(id).leader())) {
                    assigned.putIfAbsent(id, now);
                }
            }
            assertTrue(now < killed + 30_000, "no other Leader");
            Waiting.sleep(10);
        }
        if (!expired) {
            // It has expired just before the last time wheel got its new Leader.
            leases.add(System.currentTimeMillis() - killed);
        }
        return assigned;
    }

    /** The part of a takeover that loads the index. */
    @Test
    @Order(2)
    void p2Loads() {
        List<Long> times = Collections.synchronizedList(new ArrayList<>());
        try (StoragePlugin storage = storage(Node.cluster())) {
            storage.saveTimeWheel(new TimeWheelMeta("1", "tw1-0"), 2);
            storage.takeOver("1", 1);
            long due = System.currentTimeMillis() + 1_800_000;
            inParallel(ENTRIES, i -> storage.create(command(1 + i, due + i), 1));
            for (int epoch = 2; epoch < 12; epoch++) {
                int loads = times.size();
                AtomicReference<LongSupplier> entries = new AtomicReference<>(() -> 0);
                DelayMeshMetrics metrics =
                        new DelayMeshMetrics() {
                            @Override
                            public void takeoverLoaded(Duration duration) {
                                times.add(duration.toMillis());
                            }

                            @Override
                            public Registration gauge(
                                    Gauge gauge, String label, LongSupplier value) {
                                if (gauge == Gauge.TIMEWHEEL_ENTRIES) {
                                    entries.set(value);
                                }
                                return () -> {};
                            }
                        };
                try (TimeWheelManager manager =
                        TimeWheelManager.create(
                                storage,
                                entry -> true,
                                metrics,
                                Clock.systemUTC(),
                                new TimeWheelConfig(2_000_000, 1_000_000))) {
                    NodeEndpoint self = new NodeEndpoint("node-1", "localhost", 1);
                    manager.onAcquired(
                            new Leadership("1", self, epoch, TimeWheelLifecycle.ACTIVE),
                            SwitchReason.FAILOVER);
                    Waiting.until(30, () -> times.size() > loads);
                    assertEquals(ENTRIES, entries.get().getAsLong(), "not everything is loaded");
                }
            }
        }
        boolean passed = Collections.max(times) <= 1_000;
        record("Loading " + ENTRIES + " messages", summary(times), "within 1 s", passed);
        assertTrue(passed, "loading");
    }

    private static StoragePlugin storage(String cluster) {
        StoragePlugin storage = new RedisStoragePlugin();
        Map<String, String> config =
                Map.of("mode", "standalone", "nodes", "127.0.0.1:" + Services.redisPort());
        storage.init(
                new PluginContext() {
                    @Override
                    public String clusterName() {
                        return cluster;
                    }

                    @Override
                    public Map<String, String> config() {
                        return config;
                    }

                    @Override
                    public Clock clock() {
                        return Clock.systemUTC();
                    }
                });
        return storage;
    }

    private static CreateCommand command(long number, long deliverAt) {
        return new CreateCommand(
                MessageRef.parse("1-" + number),
                "test",
                "{}",
                "a",
                new byte[2],
                null,
                System.currentTimeMillis(),
                deliverAt,
                null,
                null);
    }

    /** The interruptions of a planned handover. */
    @Test
    @Order(3)
    void p3HandsOver() throws InterruptedException {
        List<Long> submissions = new ArrayList<>();
        List<Long> cancellations = new ArrayList<>();
        List<Long> deliveries = new ArrayList<>();
        AtomicInteger refused = new AtomicInteger();
        try (Cluster cluster = cluster()) {
            long due = fill(cluster);
            for (int round = 0; round < ROUNDS; round++) {
                int victim = round % 3 + 1;
                cluster.lead(victim, MOVED);
                List<String> waiting = Collections.synchronizedList(new ArrayList<>());
                inParallel(1_600, i -> waiting.add(send(cluster.node(i % 3 + 1), due)));
                Set<String> accepted = ConcurrentHashMap.newKeySet();
                Queue<Success> submitted = new ConcurrentLinkedQueue<>();
                Queue<Success> cancelled = new ConcurrentLinkedQueue<>();
                // Always one of the nodes that stay.
                IntFunction<Node> node = i -> cluster.node((victim + i % 2) % 3 + 1);
                Set<String> led = ConcurrentHashMap.newKeySet();
                Thread stop =
                        Thread.ofVirtual()
                                .start(() -> {
                                    Waiting.sleep(1_500);
                                    led.addAll(ledBy(cluster, victim));
                                    cluster.node(victim).terminate();
                                });
                long start = System.currentTimeMillis();
                long end =
                        atRate(
                                1_600,
                                i -> {
                                    Node.Reply submission =
                                            submit(
                                                    node.apply(i),
                                                    System.currentTimeMillis() + 2_000);
                                    if (submission.status() == 201) {
                                        String id = submission.text("message_id");
                                        accepted.add(id);
                                        submitted.add(
                                                new Success(wheel(id), System.currentTimeMillis()));
                                    } else {
                                        assertEquals(503, submission.status());
                                        refused.incrementAndGet();
                                    }
                                },
                                i -> {
                                    String id = waiting.get(i);
                                    int status = node.apply(i).cancel(id).status();
                                    if (status == 200) {
                                        cancelled.add(
                                                new Success(wheel(id), System.currentTimeMillis()));
                                    } else {
                                        assertEquals(503, status);
                                        refused.incrementAndGet();
                                    }
                                });
                stop.join();
                cluster.node(victim).exit(45);
                Collection<Delivery> delivered = deliveries(cluster, accepted).values();
                assertTrue(!led.isEmpty(), "the node led nothing");
                for (String id : led) {
                    submissions.add(longestGap(submitted, id, start, end));
                    cancellations.add(longestGap(cancelled, id, start, end));
                    deliveries.add(
                            delivered.stream()
                                    .filter(d -> wheel(d.messageId()).equals(id))
                                    .mapToLong(Delivery::delay)
                                    .max()
                                    .orElseThrow());
                }
                assertOnce(cluster, accepted);
                cluster.untilRunning();
                cluster.node(victim).start().ready();
                assertTrue(System.currentTimeMillis() < due, "the measurement took too long");
            }
        }
        boolean passed =
                interruptions("submissions", submissions)
                        & interruptions("cancellations", cancellations)
                        & interruptions("deliveries", deliveries);
        inform("Refused with 503 during the handovers", refused + " requests");
        assertTrue(passed, "handover");
    }

    private static boolean interruptions(String what, List<Long> times) {
        long late = times.stream().filter(time -> time > 1_000).count();
        boolean passed = late * 100 <= times.size();
        record(
                "Interruption of " + what + " by a handover",
                summary(times) + ", " + late + " longer than 1 s",
                "99% within 1 s",
                passed);
        return passed;
    }

    /**
     * Starts both tasks every 5 ms, whether or not the earlier ones have ended.
     *
     * @return when the last ones were started
     */
    private static long atRate(int count, IntConsumer first, IntConsumer second) {
        Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        long start = System.nanoTime();
        long end;
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                int number = i;
                long planned = start + i * 5_000_000L;
                while (System.nanoTime() - planned < 0) {
                    LockSupport.parkNanos(planned - System.nanoTime());
                }
                for (IntConsumer task : List.of(first, second)) {
                    executor.execute(() -> {
                        try {
                            task.accept(number);
                        } catch (RuntimeException | AssertionError e) {
                            failures.add(e);
                        }
                    });
                }
            }
            end = System.currentTimeMillis();
        }
        assertTrue(failures.isEmpty(), () -> failures.size() + " failed: " + failures.peek());
        return end;
    }

    /** Also counts the time before the first and after the last success. */
    private static long longestGap(Queue<Success> successes, String wheel, long start, long end) {
        List<Long> times =
                successes.stream()
                        .filter(s -> s.wheel().equals(wheel))
                        .map(Success::at)
                        .sorted()
                        .toList();
        long longest = 0;
        long last = start;
        for (long time : times) {
            longest = Math.max(longest, time - last);
            last = time;
        }
        return Math.max(longest, end - last);
    }

    private static void assertOnce(Cluster cluster, Set<String> messages) {
        Set<String> seen = new HashSet<>();
        for (Delivery delivery : cluster.node(1).deliveries()) {
            if (messages.contains(delivery.messageId())) {
                assertTrue(seen.add(delivery.messageId()), () -> "twice: " + delivery);
            }
        }
    }

    @Test
    @Order(4)
    void p4StopsInTime() {
        List<Long> times = new ArrayList<>();
        for (int round = 0; round < scaled(5); round++) {
            try (Cluster cluster = new Cluster(3)) {
                Node node = cluster.node(1);
                List<String> messages = new ArrayList<>();
                String slow = "\"destination\": \"a\", \"response_millis\": 20000";
                for (int i = 0; i < 50; i++) {
                    messages.add(node.send(1, slow));
                }
                for (String id : messages) {
                    Waiting.until(8, () -> node.find(id).text("status").equals("delivering"));
                }
                long stopped = System.currentTimeMillis();
                node.terminate();
                node.exit(60);
                times.add(System.currentTimeMillis() - stopped);
                assertOnce(cluster, Set.copyOf(messages));
                assertEquals(50, deliveries(cluster, Set.copyOf(messages)).size());
            }
        }
        boolean passed = Collections.max(times) <= 45_000;
        record(
                "From SIGTERM to the end, with deliveries of 20 s",
                summary(times),
                "within 45 s",
                passed);
        assertTrue(passed, "stop");
    }

    /**
     * The assumptions that a node can lead twice as many time wheels, and that a busy node keeps
     * its lease.
     */
    @Test
    @Order(5)
    void aNodeCanLeadTwiceAsMany() {
        try (Cluster cluster = cluster()) {
            long due = fill(cluster);
            cluster.node(3).kill();
            Waiting.until(15, () -> cluster.takenFrom(3));
            String doubled =
                    cluster.wheels().values().stream()
                            .map(TimeWheelRecord::leader)
                            .filter(id -> wheelsOf(cluster, id).size() == 2)
                            .findAny()
                            .orElseThrow();
            Map<String, String> leaders = cluster.leaders();
            List<Long> registrations = List.of(cluster.registration(1), cluster.registration(2));
            int seconds = scaled(300);
            int count = 1_000 * seconds;
            long first = System.currentTimeMillis() + Math.max(15_000, count);
            Set<String> messages = ConcurrentHashMap.newKeySet();
            inParallel(count, i -> messages.add(send(cluster.node(i % 2 + 1), first + i)));
            assertTrue(System.currentTimeMillis() < first, "the submission took too long");
            Waiting.sleep(first + count - System.currentTimeMillis());
            List<Long> delays =
                    deliveries(cluster, messages).values().stream()
                            .filter(d -> d.nodeId().equals(doubled))
                            .map(Delivery::delay)
                            .toList();
            assertTrue(System.currentTimeMillis() < due, "the measurement took too long");
            long late = delays.stream().filter(delay -> delay > 1_000).count();
            boolean same = leaders.equals(cluster.leaders());
            boolean kept =
                    registrations.equals(List.of(cluster.registration(1), cluster.registration(2)));
            boolean passed = late * 100 <= delays.size() && same && kept;
            record(
                    "Punctuality of a node with twice as many time wheels, 1,000/s in the cluster",
                    summary(delays) + ", " + late + " later than 1 s",
                    "99% within 1 s",
                    late * 100 <= delays.size());
            record(
                    "Changes of a Leader meanwhile",
                    same ? "none" : leaders + " became " + cluster.leaders(),
                    "none",
                    same);
            record("Leases that expired meanwhile", kept ? "none" : "at least one", "none", kept);
            assertTrue(passed, "twice as many");
        }
    }

    private static Set<String> ledBy(Cluster cluster, int node) {
        return wheelsOf(cluster, Cluster.id(node));
    }

    private static Set<String> wheelsOf(Cluster cluster, String node) {
        return cluster.wheels().entrySet().stream()
                .filter(e -> node.equals(e.getValue().leader()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }
}
