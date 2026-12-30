// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryResult;
import java.net.InetAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ProducerPoolTest {
    private static final Duration LONG = Duration.ofSeconds(60);

    /** Answers as the test wants, and also blocks if it wants. */
    private final class TestProducer extends MockProducer<byte[], byte[]> {
        TestProducer() {
            super(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        }

        @Override
        public Future<RecordMetadata> send(
                ProducerRecord<byte[], byte[]> record, Callback callback) {
            started.incrementAndGet();
            if (record.topic().equals("blocked")) {
                awaitRelease();
            }
            if (record.topic().equals("until closed")) {
                until(this::closed);
                throw new IllegalStateException("the producer was closed");
            }
            if (failure != null) {
                callback.onCompletion(null, failure);
                return null;
            }
            if (thrown != null) {
                throw thrown;
            }
            return super.send(record, callback);
        }
    }

    private final AtomicLong now = new AtomicLong(1_000_000_000);
    private final AtomicLong started = new AtomicLong();
    private final List<TestProducer> created = new CopyOnWriteArrayList<>();
    private final CountDownLatch released = new CountDownLatch(1);
    private final ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor();
    private volatile Exception failure;
    private volatile RuntimeException thrown;
    private ProducerPool pool = pool(LONG);

    private ProducerPool pool(Duration sendLimit) {
        Clock clock =
                new Clock() {
                    @Override
                    public ZoneId getZone() {
                        return ZoneOffset.UTC;
                    }

                    @Override
                    public Clock withZone(ZoneId zone) {
                        return this;
                    }

                    @Override
                    public Instant instant() {
                        return Instant.ofEpochMilli(now.get());
                    }
                };
        ProducerFactory factory =
                new ProducerFactory(
                        Map.of(),
                        new ServerPolicy(null),
                        name -> {
                            if (name.equals("slow")) {
                                started.incrementAndGet();
                                awaitRelease();
                            }
                            return new InetAddress[] {Addresses.parse("10.0.0.1")};
                        },
                        settings -> {
                            TestProducer producer = new TestProducer();
                            created.add(producer);
                            return producer;
                        });
        return new ProducerPool(factory, clock, sendLimit);
    }

    private void awaitRelease() {
        try {
            released.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @AfterEach
    void close() {
        released.countDown();
        callers.close();
        pool.close();
        until(() -> created.stream().allMatch(MockProducer::closed));
    }

    private DeliveryResult send(String server, String topic) {
        return pool.send(
                BootstrapServers.parse(server + ":1"), new ProducerRecord<>(topic, new byte[1]));
    }

    private Future<DeliveryResult> sendLater(String server, String topic) {
        return callers.submit(() -> send(server, topic));
    }

    private static DeliveryResult get(Future<DeliveryResult> result) throws Exception {
        return result.get(60, TimeUnit.SECONDS);
    }

    private static void until(BooleanSupplier condition) {
        long end = System.nanoTime() + LONG.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "not in time");
            LockSupport.parkNanos(1_000_000);
        }
    }

    @Test
    void producersAreUsedAgain() {
        for (int i = 0; i < 1_000; i++) {
            assertEquals(DeliveryResult.success(), send("a", "t"));
        }
        assertEquals(1, created.size());
        send("b", "t");
        assertEquals(2, created.size());
    }

    @Test
    void concurrentRecordsShareTheFirstProducer() throws Exception {
        List<Future<DeliveryResult>> results = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            results.add(sendLater("slow", "t"));
        }
        until(() -> started.get() == 1);
        // Creating it does not hold up others.
        assertEquals(DeliveryResult.success(), send("a", "t"));
        released.countDown();
        for (Future<DeliveryResult> result : results) {
            assertEquals(DeliveryResult.success(), get(result));
        }
        assertEquals(2, created.size());
    }

    @Test
    void theQueueIsLimited() throws Exception {
        int limit = PooledProducer.THREADS + PooledProducer.MAX_WAITING;
        List<Future<DeliveryResult>> results = new ArrayList<>();
        for (int i = 0; i < limit + 10; i++) {
            results.add(sendLater("a", "blocked"));
        }
        // Those that find no place are the only ones that can end.
        until(() -> results.stream().filter(Future::isDone).count() == 10);
        assertEquals(DeliveryResult.success(), send("b", "t"));
        released.countDown();
        int busy = 0;
        for (Future<DeliveryResult> result : results) {
            if (get(result) == KafkaResults.BUSY) {
                busy++;
            } else {
                assertEquals(DeliveryResult.success(), result.get());
            }
        }
        assertEquals(10, busy);
    }

    @Test
    void whatIsTooLateIsNotSent() throws Exception {
        pool.close();
        pool = pool(Duration.ofSeconds(5));
        List<Future<DeliveryResult>> results = new ArrayList<>();
        for (int i = 0; i < PooledProducer.THREADS; i++) {
            results.add(sendLater("a", "blocked"));
        }
        until(() -> started.get() == PooledProducer.THREADS);
        results.add(sendLater("a", "waiting"));
        // This one has a thread, but no producer in time.
        results.add(sendLater("slow", "late"));
        until(() -> started.get() == PooledProducer.THREADS + 1);
        for (Future<DeliveryResult> result : results) {
            assertSame(KafkaResults.TIMEOUT, get(result));
        }
        released.countDown();
        assertEquals(DeliveryResult.success(), send("a", "last"));
        assertEquals(DeliveryResult.success(), send("slow", "last"));
        until(() -> created.getFirst().history().size() == PooledProducer.THREADS + 1);
        for (TestProducer producer : created) {
            assertTrue(
                    producer.history().stream()
                            .noneMatch(r -> List.of("waiting", "late").contains(r.topic())));
        }
    }

    @Test
    void idleProducersAreClosed() {
        send("a", "t");
        now.addAndGet(ProducerPool.IDLE_LIMIT.toMillis() - 1);
        pool.closeIdle();
        send("b", "t");
        assertEquals(2, created.size());
        now.addAndGet(1);
        pool.closeIdle();
        until(created.getFirst()::closed);
        assertFalse(created.get(1).closed());
        assertEquals(DeliveryResult.success(), send("a", "t"));
        assertEquals(3, created.size());
    }

    @Test
    void aProducerThatIsSendingIsNotIdle() throws Exception {
        Future<DeliveryResult> result = sendLater("a", "blocked");
        until(() -> started.get() == 1);
        now.addAndGet(2 * ProducerPool.IDLE_LIMIT.toMillis());
        pool.closeIdle();
        released.countDown();
        assertEquals(DeliveryResult.success(), get(result));
        // The time counts from the end of the last use.
        pool.closeIdle();
        send("a", "t");
        assertEquals(1, created.size());
    }

    @Test
    void theLongestUnusedProducerIsReplaced() throws Exception {
        Future<DeliveryResult> sending = sendLater("s0", "blocked");
        until(() -> started.get() == 1);
        for (int i = 1; i < ProducerPool.MAX_PRODUCERS; i++) {
            now.incrementAndGet();
            send("s" + i, "t");
        }
        now.incrementAndGet();
        send("s1", "t");
        assertEquals(DeliveryResult.success(), send("another", "t"));
        until(created.get(2)::closed);
        assertEquals(1, created.stream().filter(MockProducer::closed).count());
        released.countDown();
        assertEquals(DeliveryResult.success(), get(sending));
    }

    @Test
    void noProducerIsReplacedThatIsSending() throws Exception {
        List<Future<DeliveryResult>> sending = new ArrayList<>();
        for (int i = 0; i < ProducerPool.MAX_PRODUCERS; i++) {
            sending.add(sendLater("s" + i, "blocked"));
        }
        until(() -> started.get() == ProducerPool.MAX_PRODUCERS);
        assertSame(KafkaResults.BUSY, send("another", "t"));
        released.countDown();
        for (Future<DeliveryResult> result : sending) {
            assertEquals(DeliveryResult.success(), get(result));
        }
        assertEquals(DeliveryResult.success(), send("another", "t"));
    }

    @Test
    void aProducerIsReplacedAfterItsLoginHasFailed() {
        failure = new SaslAuthenticationException("refused");
        assertSame(KafkaResults.AUTH_FAILED, send("a", "t"));
        until(created.getFirst()::closed);
        failure = null;
        assertEquals(DeliveryResult.success(), send("a", "t"));
        failure = new TopicAuthorizationException("t");
        assertSame(KafkaResults.AUTH_FAILED, send("a", "t"));
        failure = null;
        assertEquals(DeliveryResult.success(), send("a", "t"));
        assertEquals(2, created.size());
    }

    /** They already have the producer, and only learn that somebody has closed it. */
    @Test
    void othersGetTheReasonForWhichTheProducerWasClosed() throws Exception {
        List<Future<DeliveryResult>> others = new ArrayList<>();
        for (int i = 1; i < PooledProducer.THREADS; i++) {
            others.add(sendLater("a", "until closed"));
        }
        until(() -> started.get() == others.size());
        failure = new SaslAuthenticationException("refused");
        assertSame(KafkaResults.AUTH_FAILED, send("a", "t"));
        for (Future<DeliveryResult> other : others) {
            assertSame(KafkaResults.AUTH_FAILED, get(other));
        }
        assertEquals(1, created.size());
    }

    @Test
    void aProducerIsKeptAfterAnErrorOfOneRecord() {
        failure = new UnknownServerException("refused");
        assertSame(KafkaResults.ERROR, send("a", "t"));
        failure = null;
        assertEquals(DeliveryResult.success(), send("a", "t"));
        assertEquals(1, created.size());
    }

    @Test
    void aProducerIsReplacedAfterAnUnknownFailure() {
        thrown = new IllegalStateException("unexpected");
        assertSame(KafkaResults.ERROR, send("a", "t"));
        thrown = null;
        assertEquals(DeliveryResult.success(), send("a", "t"));
        assertEquals(2, created.size());
    }

    @Test
    void nothingIsSentAfterTheEnd() {
        send("a", "t");
        pool.close();
        until(created.getFirst()::closed);
        assertSame(KafkaResults.BUSY, send("a", "t"));
        assertEquals(1, created.size());
    }
}
