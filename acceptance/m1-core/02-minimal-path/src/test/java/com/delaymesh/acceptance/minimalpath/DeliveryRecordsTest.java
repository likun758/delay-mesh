// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.Sink;
import com.delaymesh.testsupport.MutableClock;
import com.delaymesh.testsupport.RecordingSink;
import com.delaymesh.testsupport.RecordingSinkConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Check 4: the file with the delivery records, and how the server finds the sink. */
class DeliveryRecordsTest {
    private static final String FILE = "delaymesh.test.sink.file";
    private static final String NODE = "delaymesh.test.node";
    private static final Instant NOW = Instant.ofEpochMilli(1_767_600_000_123L);
    private static final Set<String> FIELDS =
            new TreeSet<>(
                    Set.of(
                            "message_id",
                            "attempt",
                            "destination",
                            "deliver_at",
                            "started_at",
                            "node_id",
                            "result"));

    @TempDir Path directory;
    private Path file;
    private final RecordingSink sink = new RecordingSink();

    @BeforeEach
    void setFile() {
        file = directory.resolve("deliveries.jsonl");
        System.setProperty(FILE, file.toString());
        sink.init(new Fixture.Context(new MutableClock(NOW)));
    }

    @AfterEach
    void clearProperties() {
        System.clearProperty(FILE);
        System.clearProperty(NODE);
    }

    private static DeliveryRequest request(int attempt) {
        return new DeliveryRequest(
                "1-7",
                attempt,
                1_767_600_000_000L,
                "secret".getBytes(StandardCharsets.UTF_8),
                null);
    }

    private List<Map<String, Object>> records() throws IOException {
        String content = Files.readString(file);
        assertTrue(content.endsWith("\n"), "the last line is not complete");
        assertFalse(content.contains("secret"), "the payload was written");
        return content.lines().map(DeliveryRecord::parse).toList();
    }

    @Test
    void theServerFindsTheSink() {
        List<String> sinks = new ArrayList<>();
        for (Sink<?> found : ServiceLoader.load(Sink.class)) {
            sinks.add(found.type() + " " + found.getClass().getName());
        }
        assertEquals(List.of("test " + RecordingSink.class.getName()), sinks);
    }

    @Test
    void writesOneLineForEachDelivery() throws IOException {
        sink.deliver(request(1), new RecordingSinkConfig("d", 1, null, null));
        System.setProperty(NODE, "node-1");
        sink.deliver(request(2), new RecordingSinkConfig("d", 1, null, null));
        sink.deliver(request(3), new RecordingSinkConfig("d", null, true, null));

        List<Map<String, Object>> records = records();
        assertEquals(3, records.size());
        Map<String, Object> expected = new HashMap<>();
        expected.put("message_id", "1-7");
        expected.put("attempt", 1L);
        expected.put("destination", "d");
        expected.put("deliver_at", 1_767_600_000_000L);
        expected.put("started_at", NOW.toEpochMilli());
        expected.put("node_id", null);
        expected.put("result", "retryable_failure");
        assertEquals(expected, records.get(0));
        expected.put("attempt", 2L);
        expected.put("node_id", "node-1");
        expected.put("result", "success");
        assertEquals(expected, records.get(1));
        expected.put("attempt", 3L);
        expected.put("result", "permanent_failure");
        assertEquals(expected, records.get(2));
        assertEquals(3, sink.requests().size());
    }

    @Test
    void escapesSpecialCharacters() throws IOException {
        String destination = "a\"b\\c\nd\te\u0001 \u4f60 \ud83d\ude00";
        System.setProperty(NODE, destination);
        sink.deliver(request(1), new RecordingSinkConfig(destination, null, null, null));
        Map<String, Object> written = records().getFirst();
        assertEquals(destination, written.get("destination"));
        assertEquals(destination, written.get("node_id"));
    }

    @Test
    void appendsToAnExistingFile() throws IOException {
        sink.deliver(request(1), new RecordingSinkConfig("d", null, null, null));
        new RecordingSink().deliver(request(2), new RecordingSinkConfig("d", null, null, null));
        assertEquals(List.of(1L, 2L), records().stream().map(line -> line.get("attempt")).toList());
        long startedAt = (Long) records().getLast().get("started_at");
        assertTrue(
                Math.abs(System.currentTimeMillis() - startedAt) < 60_000,
                "without init, the time is not the current one");
    }

    @Test
    void writesNoFileUnlessItIsAskedTo() throws IOException {
        System.clearProperty(FILE);
        sink.deliver(request(1), new RecordingSinkConfig("d", null, null, null));
        try (var files = Files.list(directory)) {
            assertEquals(0, files.count());
        }
        assertEquals(1, sink.requests().size());
    }

    @Test
    void reportsThatItCannotWrite() {
        System.setProperty(FILE, directory.resolve("missing").resolve("file").toString());
        assertThrows(
                UncheckedIOException.class,
                () -> sink.deliver(request(1), new RecordingSinkConfig("d", null, null, null)));
    }

    @Test
    void twoProcessesWithSeveralThreadsWriteTheSameFile() throws Exception {
        int lines = 1000;
        List<Process> processes = new ArrayList<>();
        for (String node : List.of("node-1", "node-2")) {
            processes.add(
                    new ProcessBuilder(
                                    Path.of(System.getProperty("java.home"), "bin", "java")
                                            .toString(),
                                    "-cp",
                                    System.getProperty("java.class.path"),
                                    "-D" + FILE + "=" + file,
                                    "-D" + NODE + "=" + node,
                                    Writer.class.getName(),
                                    Integer.toString(lines))
                            .redirectErrorStream(true)
                            .redirectOutput(directory.resolve(node + ".log").toFile())
                            .start());
        }
        for (Process process : processes) {
            try {
                assertTrue(process.waitFor(60, TimeUnit.SECONDS), "a writer did not finish");
            } finally {
                process.destroyForcibly();
            }
            assertEquals(0, process.exitValue(), "a writer failed, see " + directory);
        }

        Set<String> written = new TreeSet<>();
        for (Map<String, Object> line : records()) {
            assertEquals(FIELDS, new TreeSet<>(line.keySet()));
            assertTrue(written.add(line.get("node_id") + " " + line.get("attempt")), "twice");
        }
        assertEquals(2 * lines, written.size());
    }

    /** Runs in a process of its own. */
    static final class Writer {
        private Writer() {}

        public static void main(String[] arguments) throws InterruptedException {
            int lines = Integer.parseInt(arguments[0]);
            int threads = 4;
            RecordingSink sink = new RecordingSink();
            // Long lines, so that two writes would be likely to get mixed up.
            RecordingSinkConfig config =
                    new RecordingSinkConfig("d".repeat(5000), null, null, null);
            List<Thread> started = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int first = t;
                started.add(
                        Thread.ofPlatform()
                                .start(() -> {
                                    for (int i = first; i < lines; i += threads) {
                                        sink.deliver(request(i + 1), config);
                                    }
                                }));
            }
            for (Thread thread : started) {
                thread.join();
            }
        }
    }
}
