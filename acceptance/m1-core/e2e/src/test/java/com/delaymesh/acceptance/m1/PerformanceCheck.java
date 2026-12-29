// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.TimeWheelStatus;
import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.storage.redis.RedisStoragePlugin;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.timewheel.TimeWheelConfig;
import com.delaymesh.timewheel.TimeWheelManager;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;

/**
 * The thresholds and the assumptions of docs/specs/m1-core/README.md, sections 5 and 6. It is
 * started by performance.sh only, because its name does not end in Test.
 */
@Timeout(3_600)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PerformanceCheck {
    /** Less than 100 is a trial of this program, whose result says nothing. */
    private static final int PERCENT = Integer.getInteger("performance.percent", 100);

    /** A little more than required, so that the start and the end do not decide. */
    private static final int RATE = 1_010;

    /**
     * A client with a pool uses a limited number of connections again and again. Without a limit,
     * each short pause of the node would open hundreds of them at once, more than the queue of some
     * operating systems can hold. That many clients connect at the same time is not checked here.
     */
    private static final int CONNECTIONS = 64;

    private static final String PAYLOAD = "QUJD".repeat(341) + "QQ==";
    private static final List<String> ROWS = Collections.synchronizedList(new ArrayList<>());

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
        lines.add("# Performance of M1");
        lines.add("");
        if (PERCENT != 100) {
            lines.add("**A trial with " + PERCENT + "% of the load. This is not a result.**");
            lines.add("");
        }
        lines.add(
                "%s %s, %d cores, Java %s, one node, Redis with AOF and a replica, payload 1 KB"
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
        ROWS.add(
                "| %s | %s | %s | %s |"
                        .formatted(check, measured, required, good ? "passed" : "**failed**"));
    }

    private static long percentile(long[] values, double part) {
        long[] sorted = values.clone();
        Arrays.sort(sorted);
        return sorted[(int) Math.min(sorted.length - 1, (long) (sorted.length * part))];
    }

    private static String body(long deliverAt) {
        return """
        {"deliver_at": %d, "sink_type": "test", "sink_config": {"destination": "good"}, \
        "payload": "%s"}
        """
                .formatted(deliverAt, PAYLOAD);
    }

    private static Node node() {
        return new Node(Node.cluster(), "node-1").heap("2g");
    }

    /** Runs the task for 0 to count - 1, a limited number of them at the same time. */
    private static void inParallel(int count, int parallel, IntConsumer task) {
        AtomicInteger next = new AtomicInteger();
        Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < parallel; i++) {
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

    private static void submitAll(Node node, int count, java.util.function.IntToLongFunction due) {
        inParallel(
                count,
                CONNECTIONS,
                i -> assertEquals(201, node.submit(body(due.applyAsLong(i))).status()));
    }

    /** P1. The time counts from when a request should have been sent, not from when it was. */
    @Test
    @Order(1)
    void p1Submits() {
        try (Node node = node().start().ready();
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            // Opens the connections. Soon enough to be registered in the index, and not due before
            // the end.
            submitAll(node, 2_000, i -> System.currentTimeMillis() + 1_800_000);
            int count = RATE * scaled(300);
            long[] latency = new long[count];
            Semaphore connections = new Semaphore(CONNECTIONS, true);
            Map<String, Integer> failures = new ConcurrentHashMap<>();
            AtomicInteger good = new AtomicInteger();
            AtomicLong last = new AtomicLong();
            long due = System.currentTimeMillis() + 1_800_000;
            long start = System.nanoTime();
            for (int i = 0; i < count; i++) {
                int number = i;
                long planned = start + i * 1_000_000_000L / RATE;
                while (System.nanoTime() - planned < 0) {
                    LockSupport.parkNanos(planned - System.nanoTime());
                }
                executor.execute(() -> {
                    String failure;
                    try {
                        Node.Reply reply = submit(node, connections, due);
                        failure = reply.status() == 201 ? null : reply.text("code");
                    } catch (RuntimeException e) {
                        failure = e.toString();
                    }
                    long end = System.nanoTime();
                    // Includes the time in which the request has waited for a connection.
                    latency[number] = end - planned;
                    last.accumulateAndGet(end - start, Math::max);
                    if (failure == null) {
                        good.incrementAndGet();
                    } else {
                        failures.merge(failure, 1, Integer::sum);
                    }
                });
            }
            executor.shutdown();
            Waiting.until(60, () -> last.get() > 0 && executor.isTerminated());
            double rate = good.get() * 1e9 / last.get();
            double p99 = percentile(latency, 0.99) / 1e6;
            boolean passed = good.get() == count && rate >= 1_000 && p99 <= 100;
            record(
                    "P1 submission",
                    String.format(
                            Locale.ROOT,
                            "%.0f/s, P50 %.1f ms, P99 %.1f ms, P99.9 %.1f ms, at most %.1f ms,"
                                    + " %d of %d failed",
                            rate,
                            percentile(latency, 0.5) / 1e6,
                            p99,
                            percentile(latency, 0.999) / 1e6,
                            // Shows a short pause of the node, which P99 does not.
                            percentile(latency, 1) / 1e6,
                            count - good.get(),
                            count),
                    "1,000/s for 5 minutes, P99 100 ms, none fails",
                    passed);
            assertTrue(passed, () -> "P1, failures: " + failures);
        }
    }

    /** Submits a message as soon as one of the connections is free. */
    private static Node.Reply submit(Node node, Semaphore connections, long due) {
        connections.acquireUninterruptibly();
        try {
            return node.submit(body(due));
        } finally {
            connections.release();
        }
    }

    /** P2 */
    @Test
    @Order(2)
    void p2Delivers() {
        try (Node node = node().start().ready()) {
            int seconds = scaled(300);
            int count = RATE * seconds;
            // Everything is submitted before the first message is due.
            long first = System.currentTimeMillis() + Math.max(15_000, count);
            submitAll(node, count, i -> first + i * 1_000L / RATE);
            assertTrue(System.currentTimeMillis() < first, "the submission took too long");
            Waiting.sleep(first + seconds * 1_000L - System.currentTimeMillis());
            long deadline = System.currentTimeMillis() + 60_000;
            List<Delivery> deliveries = node.deliveries();
            while (deliveries.size() < count && System.currentTimeMillis() < deadline) {
                Waiting.sleep(1_000);
                deliveries = node.deliveries();
            }
            long different = deliveries.stream().map(Delivery::messageId).distinct().count();
            long end = deliveries.stream().mapToLong(Delivery::startedAt).max().orElse(first);
            double rate = different * 1_000.0 / Math.max(1, end - first);
            long[] delays = deliveries.stream().mapToLong(Delivery::delay).toArray();
            boolean punctual = delays.length > 0 && percentile(delays, 0.99) <= 1_000;
            boolean passed = different == count && rate >= 1_000 && punctual;
            record(
                    "P2 delivery",
                    String.format(
                            Locale.ROOT,
                            "%.0f/s, %d of %d delivered, 99%% within %d ms",
                            rate,
                            different,
                            count,
                            delays.length == 0 ? -1 : percentile(delays, 0.99)),
                    "1,000/s for 5 minutes, 99% within 1 s",
                    passed);
            assertTrue(passed, "P2");
        }
    }

    /** P3, and the assumption that a count which is read once a second is good enough. */
    @Test
    @Order(3)
    void p3IsPunctualWithManyMessages() {
        String cluster = Node.cluster();
        int many = scaled(500_000);
        int measured = scaled(10_000);
        int window = scaled(300) * 1_000;
        try (Node node =
                new Node(cluster, "node-1")
                        .heap("2g")
                        .with("DELAYMESH_TIMEWHEELS_PER_NODE", "1")
                        .with("DELAYMESH_TIMEWHEEL_MAX_PENDING", "1000000")
                        .start()
                        .ready()) {
            // Not due before the end, and soon enough to be in the index at any time of an hour.
            long later = System.currentTimeMillis() + 1_800_000;
            submitAll(node, many, i -> later + i % 600_000);
            long first = System.currentTimeMillis() + 15_000;
            submitAll(node, measured, i -> first + (long) i * window / measured);
            Waiting.until(window / 1_000 + 90, () -> node.deliveries().size() >= measured);
            long[] delays = node.deliveries().stream().mapToLong(Delivery::delay).toArray();
            long late = Arrays.stream(delays).filter(delay -> delay > 1_000).count();
            boolean passed = late * 100 <= delays.length;
            record(
                    "P3 punctuality with " + many + " waiting messages",
                    "99% within "
                            + percentile(delays, 0.99)
                            + " ms, "
                            + late
                            + " of "
                            + delays.length
                            + " later than 1 s",
                    "99% within 1 s",
                    passed);
            assertTrue(System.currentTimeMillis() < later, "the submission took too long");
            node.terminate();
            node.exit(60);
            assertTrue(passed, "P3");
        }
        capacity(cluster, many);
    }

    /** Continues with what P3 has left: a limit that is reached after about 10 seconds. */
    private static void capacity(String cluster, int existing) {
        int limit = existing + 10_000;
        try (Node node =
                        new Node(cluster, "node-1")
                                .heap("2g")
                                .with("DELAYMESH_TIMEWHEELS_PER_NODE", "1")
                                .with("DELAYMESH_TIMEWHEEL_MAX_PENDING", Integer.toString(limit))
                                .start()
                                .ready();
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            AtomicInteger accepted = new AtomicInteger();
            AtomicInteger rejected = new AtomicInteger();
            Semaphore connections = new Semaphore(CONNECTIONS, true);
            Map<String, Integer> others = new ConcurrentHashMap<>();
            long due = System.currentTimeMillis() + 6_000_000;
            long start = System.nanoTime();
            for (int i = 0; i < 20_000 && rejected.get() < 1_000; i++) {
                LockSupport.parkNanos(start + i * 1_000_000L - System.nanoTime());
                executor.execute(() -> {
                    try {
                        Node.Reply reply = submit(node, connections, due);
                        if (reply.status() == 201) {
                            accepted.incrementAndGet();
                        } else if (reply.text("code").equals("CAPACITY_EXCEEDED")) {
                            rejected.incrementAndGet();
                        } else {
                            others.merge(reply.text("code"), 1, Integer::sum);
                        }
                    } catch (RuntimeException e) {
                        others.merge(e.toString(), 1, Integer::sum);
                    }
                });
            }
            executor.shutdown();
            Waiting.until(30, executor::isTerminated);
            double rate = (accepted.get() + rejected.get()) * 1e9 / (System.nanoTime() - start);
            int excess = accepted.get() - 10_000;
            // One percent of the default limit. In a trial there is less to exceed.
            int allowed = 5_000;
            // What is created while the messages are counted can be counted twice.
            // At a lower rate, there would also be less to exceed.
            boolean passed =
                    rejected.get() > 0
                            && excess >= -100
                            && excess <= allowed
                            && rate >= 950
                            && others.isEmpty();
            record(
                    "Capacity at 1,000/s",
                    String.format(
                            Locale.ROOT,
                            "%d more than the limit of %d, at %.0f/s, %d other failures",
                            excess,
                            limit,
                            rate,
                            others.values().stream().mapToInt(Integer::intValue).sum()),
                    "at most 1%, which is " + allowed + ", at 950/s or more, no other failure",
                    passed);
            assertTrue(passed, () -> "capacity, other failures: " + others);
        }
    }

    private static StoragePlugin storage(String cluster) {
        StoragePlugin storage = new RedisStoragePlugin();
        open(
                storage,
                cluster,
                Map.of("mode", "standalone", "nodes", "127.0.0.1:" + Services.redisPort()));
        return storage;
    }

    private static void open(StoragePlugin storage, String cluster, Map<String, String> config) {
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
    }

    private static CreateCommand command(long number, long deliverAt) {
        MessageRef ref = MessageRef.parse("1-" + number);
        byte[] payload = new byte[1_024];
        return new CreateCommand(
                ref,
                "test",
                "{}",
                "good",
                payload,
                null,
                System.currentTimeMillis(),
                deliverAt,
                null,
                null);
    }

    private static Leadership leadership() {
        NodeEndpoint self = new NodeEndpoint("node-1", "localhost", 1);
        return new Leadership("1", self, 1, TimeWheelLifecycle.ACTIVE);
    }

    /** P4, and the assumption that a load does not delay what is due meanwhile. */
    @Test
    @Order(4)
    void p4Loads() throws Exception {
        int count = scaled(250_000);
        int soon = 2_000;
        try (StoragePlugin storage = storage(Node.cluster())) {
            storage.saveTimeWheel(new TimeWheelMeta("1", "tw1-0"), 2);
            storage.takeOver("1", 1);
            long later = System.currentTimeMillis() + 1_800_000;
            Semaphore limit = new Semaphore(64);
            inParallel(count - soon, 64, i -> create(storage, limit, 1_000_000L + i, later + i));
            // They become due while the rest is loaded.
            long first = System.currentTimeMillis() + 2_000;
            inParallel(soon, 64, i -> create(storage, limit, 1L + i, first + i));
            Map<String, Long> triggered = new ConcurrentHashMap<>();
            DueMessageHandler handler =
                    entry -> {
                        long now = System.currentTimeMillis();
                        return triggered.putIfAbsent(entry.messageId(), now - entry.nextAttemptAt())
                                == null;
                    };
            AtomicLong loaded = new AtomicLong(-1);
            AtomicReference<LongSupplier> entries = new AtomicReference<>(() -> 0);
            DelayMeshMetrics metrics =
                    new DelayMeshMetrics() {
                        @Override
                        public void takeoverLoaded(Duration duration) {
                            loaded.set(duration.toMillis());
                        }

                        @Override
                        public Registration gauge(Gauge gauge, String label, LongSupplier value) {
                            if (gauge == Gauge.TIMEWHEEL_ENTRIES) {
                                entries.set(value);
                            }
                            return () -> {};
                        }
                    };
            Waiting.sleep(Math.max(0, first - System.currentTimeMillis()));
            try (TimeWheelManager manager =
                    TimeWheelManager.create(
                            storage,
                            handler,
                            metrics,
                            Clock.systemUTC(),
                            new TimeWheelConfig(2_000_000, 1_000_000))) {
                manager.onAcquired(leadership(), SwitchReason.FAILOVER);
                Waiting.until(60, () -> loaded.get() >= 0 && triggered.size() >= soon);
                assertEquals(count - soon, entries.get().getAsLong(), "not everything is loaded");
            }
            long[] delays = triggered.values().stream().mapToLong(Long::longValue).toArray();
            boolean fast = loaded.get() <= 2_000;
            record("P4 loading " + count + " entries", loaded.get() + " ms", "2,000 ms", fast);
            boolean punctual = percentile(delays, 0.99) <= 1_000;
            record(
                    "Punctuality during a load",
                    "99% within " + percentile(delays, 0.99) + " ms",
                    "99% within 1 s",
                    punctual);
            assertTrue(fast && punctual, "P4");
        }
    }

    private static void create(StoragePlugin storage, Semaphore limit, long number, long due) {
        limit.acquireUninterruptibly();
        try {
            storage.create(command(number, due), 1);
        } finally {
            limit.release();
        }
    }

    /** P5 */
    @Test
    @Order(5)
    void p5KeepsTwoMillionEntries() throws Exception {
        int count = scaled(2_000_000);
        StoragePlugin storage = new InMemoryStoragePlugin();
        open(storage, "memory", Map.of());
        storage.saveTimeWheel(new TimeWheelMeta("1", "tw1-0"), 2);
        long before = usedMemory();
        try (TimeWheelManager manager =
                TimeWheelManager.create(
                        storage,
                        entry -> true,
                        DelayMeshMetrics.NOOP,
                        Clock.systemUTC(),
                        new TimeWheelConfig(3_000_000, 3_000_000))) {
            manager.onAcquired(leadership(), SwitchReason.FAILOVER);
            TimeWheel wheel = manager.find("1").orElseThrow();
            long due = System.currentTimeMillis() + 1_800_000;
            for (int i = 0; i < count; i++) {
                String id = "1-" + (7_312_094_817_263_616L + i);
                assertTrue(wheel.add(new ScheduleEntry(id, due + i / 4)), "is not registered");
            }
            // The timer sorts new entries into its slots.
            Waiting.sleep(5_000);
            long used = usedMemory() - before;
            assertTrue(wheel.hasCapacity());
            boolean passed = used <= 1L << 30;
            record(
                    "P5 memory of " + count + " entries",
                    (used >> 20) + " MB, " + used / count + " bytes each",
                    "1,024 MB",
                    passed);
            assertTrue(passed, "P5");
        }
    }

    private static long usedMemory() throws InterruptedException {
        for (int i = 0; i < 3; i++) {
            System.gc();
            Thread.sleep(200);
        }
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    /** The assumption that one thread for each time wheel costs little. */
    @Test
    @Order(6)
    void idleTimeWheelsCostLittle() throws IOException {
        String cluster = Node.cluster();
        try (EtcdStore etcd = Services.etcd(cluster);
                Node node =
                        new Node(cluster, "node-1")
                                .heap("2g")
                                .with("DELAYMESH_TIMEWHEELS_PER_NODE", "64")
                                .start()
                                .ready()) {
            Waiting.until(60, () -> running(etcd) == 64);
            assertTrue(
                    OutageTest.leaders(etcd).values().stream()
                            .allMatch(l -> l.startsWith("node-1/")));
            Waiting.sleep(10_000);
            int seconds = Math.max(10, scaled(60));
            long before = cpu(node);
            Waiting.sleep(seconds * 1_000L);
            double percent = (cpu(node) - before) / 10.0 / seconds;
            boolean passed = percent <= 10;
            record(
                    "CPU of 64 idle time wheels",
                    String.format(Locale.ROOT, "%.1f%% of a core", percent),
                    "10%",
                    passed);
            assertTrue(passed, "CPU");
        }
    }

    private static long running(EtcdStore etcd) {
        return etcd.readAll().entries().entrySet().stream()
                .filter(e -> e.getKey().startsWith("timewheels/"))
                .map(e -> TimeWheelRecord.parse(e.getValue().value()))
                .filter(w -> w.status() == TimeWheelStatus.RUNNING)
                .count();
    }

    /** The CPU time of the node in milliseconds. Java cannot read it for others everywhere. */
    private static long cpu(Node node) throws IOException {
        Process ps =
                new ProcessBuilder("ps", "-o", "time=", "-p", Long.toString(node.pid())).start();
        String time = new String(ps.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        double seconds = 0;
        // [hours:]minutes:seconds, with hundredths on macOS
        for (String part : time.strip().split(":")) {
            seconds = seconds * 60 + Double.parseDouble(part);
        }
        return (long) (seconds * 1_000);
    }
}
