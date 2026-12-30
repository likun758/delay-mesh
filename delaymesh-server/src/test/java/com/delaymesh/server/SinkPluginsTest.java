// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.server.example.ExampleConfig;
import com.delaymesh.server.example.ExampleSink;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.SinkConfig;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SinkPluginsTest {
    private record Config(String target) implements SinkConfig {}

    /** Records when it is started and closed. */
    private final class TestSink implements Sink<Config> {
        private final String type;
        private final boolean fails;
        private Runnable onClose = () -> {};

        TestSink(String type, boolean fails) {
            this.type = type;
            this.fails = fails;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public Class<Config> configType() {
            return Config.class;
        }

        @Override
        public void init(PluginContext context) {
            if (fails) {
                throw new IllegalArgumentException("size is missing");
            }
            events.add(type + context.config());
        }

        @Override
        public void validate(Config config) throws InvalidConfigException {
            if (config.target() == null) {
                throw new InvalidConfigException("target is missing");
            }
        }

        @Override
        public String destination(Config config) {
            return "to " + config.target();
        }

        @Override
        public DeliveryResult deliver(DeliveryRequest request, Config config) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            onClose.run();
            events.add(type + " closed");
        }
    }

    @TempDir private Path directory;

    private final List<String> events = new CopyOnWriteArrayList<>();
    private final SinkPlugins sinks = new SinkPlugins();

    private static <C extends SinkConfig> LoadedSink<C> loaded(Sink<C> sink) {
        return new LoadedSink<>(sink, SinkPluginsTest.class.getClassLoader(), "the test");
    }

    private void load() {
        sinks.load(directory, TestSettings.source(Map.of()), "cluster", Clock.systemUTC());
    }

    private void start(Sink<?>... found) {
        sinks.start(
                Arrays.stream(found).<LoadedSink<?>>map(SinkPluginsTest::loaded).toList(),
                TestSettings.source(Map.of("DELAYMESH_SINK_A_SIZE", "5")),
                "cluster",
                Clock.systemUTC());
    }

    @Test
    void preparesConfigurations() throws InvalidConfigException {
        start(new TestSink("a", false));
        assertEquals("to x", sinks.prepare("a", "{\"target\":\"x\"}").destination());
        assertFalse(sinks.prepare("a", "{\"target\":\"s3cret\"}").toString().contains("s3cret"));
        assertThrows(InvalidConfigException.class, () -> sinks.prepare("a", "{}"));
        assertThrows(UnsupportedSinkException.class, () -> sinks.prepare("b", "{}"));
    }

    @Test
    void startsAndClosesTheSinks() {
        start(new TestSink("a", false), new TestSink("b", false));
        assertEquals(List.of("a{size=5}", "b{}"), events);
        sinks.close();
        sinks.close();
        assertEquals(4, events.size());
        assertTrue(events.containsAll(List.of("a closed", "b closed")));
    }

    @Test
    void worksWithoutSinks() {
        start();
        assertThrows(UnsupportedSinkException.class, () -> sinks.prepare("a", "{}"));
    }

    /** Also the one that has failed, because it may have opened something before. */
    @Test
    void closesWhatWasInitialized() {
        IllegalStateException e =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                start(
                                        new TestSink("a", false),
                                        new TestSink("b", true),
                                        new TestSink("c", false)));
        assertEquals("size is missing", e.getCause().getMessage());
        assertThrows(UnsupportedSinkException.class, () -> sinks.prepare("a", "{}"));
        sinks.close();
        assertEquals(3, events.size());
        assertEquals("a{size=5}", events.getFirst());
        assertTrue(events.containsAll(List.of("a closed", "b closed")));
    }

    @Test
    void closesAllAtTheSameTime() {
        TestSink a = new TestSink("a", false);
        TestSink b = new TestSink("b", false);
        CountDownLatch both = new CountDownLatch(2);
        a.onClose = () -> meet(both);
        b.onClose = a.onClose;
        start(a, b);
        sinks.close();
        assertTrue(events.containsAll(List.of("a closed", "b closed")));
    }

    /** Only returns when all others have come, too. */
    private static void meet(CountDownLatch all) {
        all.countDown();
        await(all);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void neitherAFailureNorAHangingSinkKeepsTheOthersOpen() {
        TestSink failing = new TestSink("a", false);
        failing.onClose =
                () -> {
                    throw new NoClassDefFoundError("missing");
                };
        TestSink hanging = new TestSink("b", false);
        CountDownLatch end = new CountDownLatch(1);
        hanging.onClose = () -> await(end);
        start(failing, hanging, new TestSink("c", false));
        long start = System.nanoTime();
        sinks.close();
        Duration taken = Duration.ofNanos(System.nanoTime() - start);
        end.countDown();
        assertTrue(taken.compareTo(Duration.ofMillis(4_900)) > 0, taken::toString);
        assertTrue(taken.compareTo(Duration.ofSeconds(30)) < 0, taken::toString);
        assertTrue(events.contains("c closed"));
        assertFalse(events.contains("a closed"));
    }

    @Test
    void rejectsAmbiguousAndMalformedTypes() {
        assertThrows(
                IllegalStateException.class,
                () -> start(new TestSink("a", false), new TestSink("a", false)));
        assertThrows(IllegalStateException.class, () -> start(new TestSink("A", false)));
        assertThrows(IllegalStateException.class, () -> start(new TestSink(null, false)));
        assertEquals(List.of(), events);
    }

    private static PluginJar exampleJar() throws IOException {
        return new PluginJar()
                .add(ExampleSink.class)
                .add(ExampleConfig.class)
                .declare(ExampleSink.class.getName());
    }

    @Test
    void loadsPlugins() throws Exception {
        exampleJar().write(directory.resolve("my-plugin/example.jar"));
        Files.writeString(directory.resolve("README.txt"), "not a plugin");
        Files.writeString(directory.resolve("my-plugin/README.txt"), "not a JAR");
        Thread thread = Thread.currentThread();
        ClassLoader before = thread.getContextClassLoader();
        load();
        PreparedSink prepared = sinks.prepare("example", "{\"target_name\":\"x\"}");
        assertEquals("x", prepared.destination());
        DeliveryRequest request = new DeliveryRequest("3-7", 1, 1, new byte[0], null);
        assertEquals(DeliveryResult.success(), prepared.deliver(request));
        assertSame(before, thread.getContextClassLoader());
        sinks.close();
        assertSame(before, thread.getContextClassLoader());
        assertEquals(
                "new,type,init,configType,validate,destination,deliver,close in plugin my-plugin",
                System.getProperty(ExampleSink.CALLS));
    }

    @Test
    void theContextIsRestoredAfterAnException() throws Exception {
        exampleJar().write(directory.resolve("example/example.jar"));
        load();
        ClassLoader before = Thread.currentThread().getContextClassLoader();
        assertThrows(InvalidConfigException.class, () -> sinks.prepare("example", "[]"));
        assertSame(before, Thread.currentThread().getContextClassLoader());
        sinks.close();
    }

    @Test
    void theBuiltInSinksAreAlwaysThere() throws InvalidConfigException {
        directory = directory.resolve("missing");
        load();
        assertEquals(
                "a:1",
                sinks.prepare("kafka", "{\"bootstrap_servers\":\"a:1\",\"topic\":\"t\"}")
                        .destination());
        assertEquals("http://a:80", sinks.prepare("http", "{\"url\":\"http://a/\"}").destination());
        sinks.close();
    }

    private void assertWrongPlugin(String name) {
        IllegalStateException e = assertThrows(IllegalStateException.class, this::load);
        assertTrue(e.getMessage().contains(directory.resolve(name).toString()), e.getMessage());
        sinks.close();
    }

    @Test
    void aPluginMustContainASink() throws IOException {
        Files.createDirectories(directory.resolve("empty"));
        assertWrongPlugin("empty");
    }

    @Test
    void theSinkMustExist() throws IOException {
        new PluginJar().declare("com.example.Missing").write(directory.resolve("wrong/a.jar"));
        assertWrongPlugin("wrong");
    }

    @Test
    void theJarMustBeReadable() throws IOException {
        Files.createDirectories(directory.resolve("broken"));
        Files.writeString(directory.resolve("broken/a.jar"), "not a JAR");
        assertWrongPlugin("broken");
    }

    @Test
    void twoPluginsWithTheSameTypeAreBothNamed() throws IOException {
        exampleJar().write(directory.resolve("one/a.jar"));
        exampleJar().write(directory.resolve("two/a.jar"));
        IllegalStateException e = assertThrows(IllegalStateException.class, this::load);
        assertTrue(e.getMessage().contains(directory.resolve("one").toString()), e.getMessage());
        assertTrue(e.getMessage().contains(directory.resolve("two").toString()), e.getMessage());
        assertTrue(System.getProperty(ExampleSink.CALLS).startsWith("new,type in "));
        sinks.close();
    }
}
