// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntConsumer;
import java.util.stream.LongStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.extension.TestWatcher;
import tools.jackson.databind.JsonNode;

/**
 * The thresholds and the assumptions of docs/specs/m3-delivery-and-operations/README.md, sections 5
 * and 6. It is started by performance.sh only, because its name does not end in Test.
 */
@Timeout(3_600)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PerformanceCheck {
    /** Less than 100 is a trial of this program, whose result says nothing. */
    private static final int PERCENT = Integer.getInteger("performance.percent", 100);

    private static final String PAYLOAD = Base64.getEncoder().encodeToString(new byte[1_024]);
    private static final int CONNECTIONS = 64;
    private static final List<String> ROWS = Collections.synchronizedList(new ArrayList<>());

    static {
        // With its default of 200, it closes connections that three nodes want to use again.
        System.setProperty("sun.net.httpserver.maxIdleConnections", "1000");
    }

    /** When each message has arrived first. */
    private final Map<String, Long> arrived = new ConcurrentHashMap<>();

    private HttpServer receiver;

    private static int scaled(int amount) {
        return Math.max(1, (int) ((long) amount * PERCENT / 100));
    }

    @BeforeEach
    void start() throws IOException {
        Node.keepsAnswers = false;
        Services.emptyRedisWithFollower();
        receiver =
                HttpServer.create(
                        new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 4_096);
        receiver.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        receiver.createContext(
                "/",
                exchange -> {
                    long now = System.currentTimeMillis();
                    exchange.getRequestBody().readAllBytes();
                    arrived.putIfAbsent(
                            exchange.getRequestHeaders().getFirst("X-DelayMesh-Message-Id"), now);
                    exchange.sendResponseHeaders(200, -1);
                    exchange.close();
                });
        receiver.start();
    }

    @AfterEach
    void stop() {
        receiver.stop(0);
    }

    @AfterAll
    static void writeReport() throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add("# Performance of M3");
        lines.add("");
        if (PERCENT != 100) {
            lines.add("**A trial with " + PERCENT + "% of the load. This is not a result.**");
            lines.add("");
        }
        lines.add(
                "%s %s, %d cores, Java %s, payloads of 1 KB, Redis with AOF and a replica, logs in %s"
                        .formatted(
                                System.getProperty("os.name"),
                                System.getProperty("os.arch"),
                                Runtime.getRuntime().availableProcessors(),
                                Runtime.version(),
                                Node.logs()));
        lines.add("");
        lines.add("| Check | Measured | Required | Result |");
        lines.add("|---|---|---|---|");
        lines.addAll(ROWS);
        Path report = Path.of(System.getProperty("performance.report"));
        Files.createDirectories(report.getParent());
        Files.write(report, lines);
    }

    private static void row(String check, String measured, String required, String result) {
        ROWS.add("| %s | %s | %s | %s |".formatted(check, measured, required, result));
    }

    /** Adds a line to the report, and fails if the value is not good enough. */
    private static void require(String check, String measured, String required, boolean good) {
        row(check, measured, required, good ? "passed" : "**failed**");
        assertTrue(good, () -> check + ": " + measured);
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

    private static long percentile(List<Long> values, double part) {
        List<Long> sorted = values.stream().sorted().toList();
        return sorted.get((int) Math.min(sorted.size() - 1, sorted.size() * part));
    }

    private Node node(String cluster, String id) {
        return new Node(cluster, id)
                .heap("1g")
                .with("DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK", "true")
                .with("OTEL_EXPORTER_OTLP_ENDPOINT", Collector.endpoint())
                .with("OTEL_TRACES_SAMPLER_ARG", "0.1");
    }

    private String http() {
        return "\"http\", \"sink_config\": {\"url\": \"http://127.0.0.1:"
                + receiver.getAddress().getPort()
                + "/\"}";
    }

    private static String kafka() {
        return "\"kafka\", \"sink_config\": {\"bootstrap_servers\": \""
                + Broker.address()
                + "\", \"topic\": \"performance\"}";
    }

    private static String submit(Node node, String sink, long due, String tag) {
        return node.submit(
                        """
                        {"deliver_at": %d, "sink_type": %s, "business_tag": "%s", "payload": "%s"}
                        """
                                .formatted(due, sink, tag, PAYLOAD))
                .id();
    }

    /** Runs the task for 0 to count - 1 as fast as possible. */
    private static void inParallel(int count, IntConsumer task) {
        AtomicInteger next = new AtomicInteger();
        Map<String, Integer> failures = new ConcurrentHashMap<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < CONNECTIONS; i++) {
                executor.execute(() -> {
                    for (int n = next.getAndIncrement();
                            n < count && !Thread.currentThread().isInterrupted();
                            n = next.getAndIncrement()) {
                        attempt(task, n, failures);
                    }
                });
            }
        }
        assertEquals(Map.of(), failures);
    }

    private static void attempt(IntConsumer task, int number, Map<String, Integer> failures) {
        try {
            task.accept(number);
        } catch (RuntimeException | AssertionError e) {
            String reason =
                    String.valueOf(e.getMessage()).replaceAll("\"request_id\":\"[^\"]*\"", "");
            failures.merge(reason, 1, Integer::sum);
        }
    }

    /**
     * Runs the task for 0 to count - 1 at a fixed rate, whether or not the others have ended.
     * Returns the rate that was reached.
     */
    private static long atRate(int rate, int count, IntConsumer task) {
        Map<String, Integer> failures = new ConcurrentHashMap<>();
        Semaphore connections = new Semaphore(3 * CONNECTIONS, true);
        long start = System.nanoTime();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                int number = i;
                long planned = start + i * 1_000_000_000L / rate;
                while (System.nanoTime() - planned < 0) {
                    LockSupport.parkNanos(planned - System.nanoTime());
                }
                executor.execute(() -> {
                    connections.acquireUninterruptibly();
                    try {
                        attempt(task, number, failures);
                    } finally {
                        connections.release();
                    }
                });
            }
        }
        assertEquals(Map.of(), failures);
        return count * 1_000_000_000L / (System.nanoTime() - start);
    }

    /** P1. Submission and delivery run at the same time. */
    @Test
    @Order(1)
    void p1DeliversOverHttp() {
        throughput("HTTP", http());
    }

    /** P1 with one configuration of a producer, which is also an assumption of 12. */
    @Test
    @Order(2)
    void p1DeliversOverKafka() {
        Broker.topic("performance");
        Thread consumer = Thread.ofPlatform().daemon().start(this::consume);
        try {
            throughput("Kafka", kafka());
        } finally {
            consumer.interrupt();
        }
    }

    /** The producer sets the time of a record when it is sent. */
    private void consume() {
        Properties settings = new Properties();
        settings.put("bootstrap.servers", Broker.address());
        settings.put("group.id", "performance");
        settings.put("auto.offset.reset", "earliest");
        settings.put("key.deserializer", ByteArrayDeserializer.class);
        settings.put("value.deserializer", ByteArrayDeserializer.class);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(settings)) {
            consumer.subscribe(List.of("performance"));
            while (!Thread.currentThread().isInterrupted()) {
                for (ConsumerRecord<byte[], byte[]> record :
                        consumer.poll(Duration.ofMillis(200))) {
                    byte[] id = record.headers().lastHeader("delaymesh-message-id").value();
                    arrived.putIfAbsent(new String(id), record.timestamp());
                }
            }
        } catch (org.apache.kafka.common.errors.InterruptException e) {
            // The measurement has ended.
        }
    }

    private void throughput(String name, String sink) {
        int rate = 3_000;
        int count = rate * scaled(300);
        String cluster = Node.cluster();
        List<Node> nodes = new ArrayList<>();
        try {
            for (String id : List.of("a", "b", "c")) {
                Node node = node(cluster, id);
                node.with("DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP", Broker.address());
                nodes.add(node.start());
                node.ready();
            }
            Waiting.until(
                    300,
                    () ->
                            nodes.getFirst()
                                    .get("/cluster")
                                    .get("nodes")
                                    .valueStream()
                                    .allMatch(node -> node.get("leaders").intValue() == 4));
            // The JVMs have to compile their code first.
            atRate(
                    1_000,
                    20_000,
                    i ->
                            submit(
                                    nodes.get(i % 3),
                                    sink,
                                    System.currentTimeMillis() + 2_000,
                                    "warm"));
            Waiting.until(60, () -> arrived.size() == 20_000);
            arrived.clear();

            Map<String, Long> due = new ConcurrentHashMap<>();
            long first = System.currentTimeMillis() + 10_000;
            long reached =
                    atRate(
                            rate,
                            count,
                            i -> {
                                long time = first + i * 1_000L / rate;
                                due.put(submit(nodes.get(i % 3), sink, time, "p1"), time);
                            });
            assertEquals(count, due.size());
            long deadline = System.currentTimeMillis() + 90_000;
            while (arrived.size() < count && System.currentTimeMillis() < deadline) {
                Waiting.sleep(500);
            }
            List<Long> late = new ArrayList<>();
            due.forEach((id, time) -> {
                Long at = arrived.get(id);
                if (at != null) {
                    late.add(at - time);
                }
            });
            require(
                    "P1 submission and delivery, " + name,
                    "%d/s submitted for %d s, %d of %d delivered, 99%% within %d ms, at most %d ms"
                            .formatted(
                                    reached,
                                    count / rate,
                                    late.size(),
                                    count,
                                    percentile(late, 0.99),
                                    percentile(late, 1)),
                    "1,000/s for each of three nodes, 5 minutes, none lost, 99% within 1 s",
                    reached >= rate * 0.98
                            && late.size() == count
                            && percentile(late, 0.99) <= 1_000);
        } finally {
            nodes.forEach(Node::close);
        }
    }

    /** P2 */
    @Test
    @Order(3)
    @Timeout(7_200)
    void p2ObservationCostsLittle() {
        List<Long> with = new ArrayList<>();
        List<Long> without = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            // What comes second may profit from the first.
            boolean first = i % 2 == 0;
            (first ? with : without).add(greatestRate(first));
            (first ? without : with).add(greatestRate(!first));
        }
        double loss = 100 - 100.0 * percentile(with, 0.5) / percentile(without, 0.5);
        require(
                "P2 metrics, logs and 10% of the traces",
                String.format(
                        Locale.ROOT,
                        "%.1f%% less: %s/s with them, %s/s without",
                        loss,
                        with,
                        without),
                "at most 5% less, medians of 6",
                loss <= 5);
    }

    /** Lets many messages become due at once, and leaves out the first and the last tenth. */
    private long greatestRate(boolean observed) {
        Services.emptyRedisWithFollower();
        arrived.clear();
        int count = scaled(400_000);
        try (Node node =
                node(Node.cluster(), "a")
                        .heap("2g")
                        .with("DELAYMESH_TIMEWHEEL_MAX_PENDING", "1000000")) {
            if (!observed) {
                node.with("OTEL_TRACES_SAMPLER_ARG", "0")
                        .with("LOGGING_LEVEL_ROOT", "OFF")
                        .with("MANAGEMENT_METRICS_ENABLE_ALL", "false");
            }
            node.start().ready();
            inParallel(
                    20_000, i -> submit(node, http(), System.currentTimeMillis() + 2_000, "usual"));
            Waiting.until(120, () -> arrived.size() == 20_000);
            arrived.clear();
            long due = System.currentTimeMillis() + Math.max(20_000, count / 2);
            inParallel(count, i -> submit(node, http(), due, "usual"));
            assertTrue(System.currentTimeMillis() < due, "the submission took too long");
            Waiting.sleep(due - System.currentTimeMillis());
            Waiting.until(300, () -> arrived.size() >= count);
            assertEquals(
                    observed, node.management("/metrics").body().contains("delaymesh_"), "metrics");
            assertEquals(observed, node.writes("message.submitted"), "logs");
            long[] times = arrived.values().stream().mapToLong(Long::longValue).sorted().toArray();
            long millis = times[count / 10 * 9] - times[count / 10];
            return count / 10 * 8 * 1_000L / Math.max(1, millis);
        }
    }

    /** P3, and the assumption that a rare tag is found soon. */
    @Test
    @Order(4)
    void p3ListsAMillionMessages() {
        int count = scaled(1_000_000);
        long hour = 3_600_000;
        try (Node node =
                node(Node.cluster(), "a")
                        .heap("2g")
                        .with("DELAYMESH_TIMEWHEEL_MAX_PENDING", "1000000")
                        .start()
                        .ready()) {
            long first = System.currentTimeMillis() + hour;
            // Three times what a node must accept. The index leaves out what comes much faster.
            atRate(
                    3_000,
                    count,
                    i ->
                            submit(
                                    node,
                                    http(),
                                    first + i * (21 * hour) / count,
                                    i % 100 == 0 ? "rare" : "usual"));
            // What is still in the queue of the index.
            Waiting.sleep(15_000);
            int listed = 0;
            String middle = "";
            String cursor = "";
            JsonNode page;
            do {
                page = node.get("/messages?limit=100" + cursor);
                listed += page.get("items").size();
                cursor = "&cursor=" + Node.text(page, "next_cursor");
                if (middle.isEmpty() && listed >= count / 2) {
                    middle = cursor;
                }
            } while (page.get("has_more").booleanValue());
            require(
                    "Messages in the list",
                    listed + " of " + count,
                    "at least 99%",
                    listed >= count / 100 * 99);
            for (Map.Entry<String, String> query :
                    Map.of(
                                    "the first page", "",
                                    "a page in the middle", middle,
                                    "a filter without a match", "&business_tag=nobody")
                            .entrySet()) {
                List<Long> times = new ArrayList<>();
                for (int i = 0; i < 100; i++) {
                    long start = System.nanoTime();
                    node.get("/messages?limit=100" + query.getValue());
                    times.add((System.nanoTime() - start) / 1_000_000);
                }
                require(
                        "P3 " + query.getKey(),
                        "half within "
                                + percentile(times, 0.5)
                                + " ms, at most "
                                + percentile(times, 1)
                                + " ms",
                        "each of 100 within 1 s",
                        percentile(times, 1) <= 1_000);
            }
            String filter = "/messages?limit=20&business_tag=rare";
            page = node.get(filter);
            int found = page.get("items").size();
            if (found < 20) {
                page = node.get(filter + "&cursor=" + Node.text(page, "next_cursor"));
                found += page.get("items").size();
            }
            require(
                    "The first 20 of a tag that 1% have",
                    found + " after two requests", "20", found >= 20);
        }
    }

    /** The number of messages in the time wheels that a node leads. */
    private static long pending(Node asked, String leader) {
        return timeWheels(asked, leader).stream()
                .mapToLong(wheel -> wheel.get("pending").longValue())
                .sum();
    }

    private static List<JsonNode> timeWheels(Node asked, String leader) {
        return asked.get("/timewheels")
                .get("items")
                .valueStream()
                .filter(wheel -> leader.equals(Node.text(wheel, "leader")))
                .toList();
    }

    /**
     * Counts what the index of the list contains for the next ten minutes after a time.
     *
     * @param action "count", "delete" to delete it as well, or the start of the message IDs to
     *     count only these, which takes Redis longer
     */
    private static long index(String cluster, long from, String action) {
        String script =
                """
                local found = 0
                for i = 3, #ARGV do
                  for shard = 0, 15 do
                    local part = 0
                    while true do
                      local key = 'delaymesh:' .. ARGV[1] .. ':adm:{' .. ARGV[i] .. ':' .. shard .. '}:' .. part
                      if redis.call('EXISTS', key) == 0 then break end
                      if ARGV[2] == 'count' or ARGV[2] == 'delete' then
                        found = found + redis.call('ZCARD', key)
                      else
                        for _, id in ipairs(redis.call('ZRANGE', key, 0, -1)) do
                          if string.sub(id, 1, #ARGV[2]) == ARGV[2] then found = found + 1 end
                        end
                      end
                      if ARGV[2] == 'delete' then redis.call('UNLINK', key) end
                      part = part + 1
                    end
                  end
                end
                return found
                """;
        List<String> command = new ArrayList<>(List.of("EVAL", script, "0", cluster, action));
        DateTimeFormatter hour = DateTimeFormatter.ofPattern("yyyyMMddHH").withZone(ZoneOffset.UTC);
        LongStream.of(from, from + 600_000)
                .mapToObj(time -> hour.format(Instant.ofEpochMilli(time)))
                .distinct()
                .forEach(command::add);
        return Long.parseLong(Services.redis(command.toArray(String[]::new)).strip());
    }

    /** The assumption about writing the index again, which a new Leader does as well. */
    @Test
    @Order(5)
    void writingTheIndexAgainDelaysNothing() throws Exception {
        int entries = scaled(250_000);
        String cluster = Node.cluster();
        Map<String, String> settings =
                Map.of(
                        "DELAYMESH_TIMEWHEELS_PER_NODE", "1",
                        "DELAYMESH_TIMEWHEEL_MAX_PENDING", "1000000");
        try (Node a = node(cluster, "a").heap("2g");
                Node b = node(cluster, "b").heap("2g")) {
            settings.forEach(a::with);
            settings.forEach(b::with);
            a.start().ready();
            b.start().ready();
            Waiting.until(
                    300,
                    () ->
                            a.get("/cluster")
                                    .get("nodes")
                                    .valueStream()
                                    .allMatch(node -> node.get("leaders").intValue() == 1));
            long later = System.currentTimeMillis() + 90 * 60_000;
            // The index leaves out what comes much faster, and would then be repaired anyway.
            atRate(3_000, 2 * entries, i -> submit(a, http(), later + i % 600_000, "usual"));
            long missing = pending(a, "b");
            String moved = timeWheels(a, "b").getFirst().get("tw_id").asString() + "-";
            assertTrue(missing > entries * 0.8, () -> "b has only " + missing);
            int rate = 1_000;
            int count = rate * 90;
            Map<String, Long> due = new ConcurrentHashMap<>();
            FutureTask<Long> repair =
                    new FutureTask<>(() -> {
                        Waiting.sleep(15_000);
                        index(cluster, later, "delete");
                        long start = System.nanoTime();
                        b.stop();
                        Waiting.until(70, () -> index(cluster, later, "count") >= missing);
                        return (System.nanoTime() - start) / 1_000_000_000;
                    });
            Thread.ofPlatform().daemon().start(repair);
            atRate(
                    rate,
                    count,
                    i -> {
                        long time = System.currentTimeMillis() + 3_000;
                        due.put(submit(a, http(), time, "usual"), time);
                    });
            assertTrue(repair.isDone(), "the index was not written during the load");
            long seconds = repair.get();
            assertEquals(List.of(), timeWheels(a, "b"), "a does not lead all time wheels");
            assertTrue(index(cluster, later, moved) >= missing, "other messages were indexed");
            Waiting.until(60, () -> arrived.size() >= count);
            List<Long> late = new ArrayList<>();
            due.forEach((id, time) -> late.add(arrived.get(id) - time));
            require(
                    "1,000/s while the index of " + missing + " messages is written again",
                    "99% within "
                            + percentile(late, 0.99)
                            + " ms, at most "
                            + percentile(late, 1)
                            + " ms; the index was complete "
                            + seconds
                            + " s after the Leader began to stop",
                    "99% within 1 s",
                    percentile(late, 0.99) <= 1_000);
        }
    }
}
