// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import com.delaymesh.spi.DeliveryResult;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.ProducerRecord;

/** One producer for each cluster. Thread-safe. */
final class ProducerPool implements AutoCloseable {
    static final int MAX_PRODUCERS = 32;
    static final Duration IDLE_LIMIT = Duration.ofMinutes(10);

    private static final Duration SEND_LIMIT = Duration.ofSeconds(10);
    private static final Duration IDLE_CHECK_INTERVAL = Duration.ofSeconds(5);

    /** Less than the 5 seconds that the server waits for a sink. */
    private static final Duration CLOSE_LIMIT = Duration.ofSeconds(4);

    private final ProducerFactory factory;
    private final Clock clock;
    private final Duration sendLimit;
    private final ScheduledExecutorService idleCheck =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("dm-kafka-idle").factory());

    // Guarded by this, together with the use of each producer.
    private final Map<String, PooledProducer> producers = new HashMap<>();
    private boolean isClosed;

    ProducerPool(ProducerFactory factory, Clock clock) {
        this(factory, clock, SEND_LIMIT);
        long interval = IDLE_CHECK_INTERVAL.toMillis();
        idleCheck.scheduleWithFixedDelay(
                this::closeIdle, interval, interval, TimeUnit.MILLISECONDS);
    }

    /** Creates a pool that only looks for idle producers when it is told to. */
    ProducerPool(ProducerFactory factory, Clock clock, Duration sendLimit) {
        this.factory = factory;
        this.clock = clock;
        this.sendLimit = sendLimit;
    }

    /** Sends a record and waits until it is confirmed, but not longer than the limit. */
    DeliveryResult send(BootstrapServers servers, ProducerRecord<byte[], byte[]> record) {
        PooledProducer producer = beginUse(servers);
        if (producer == null) {
            return KafkaResults.BUSY;
        }
        Sending sending = new Sending(producer, record);
        try {
            producer.execute(sending);
        } catch (RejectedExecutionException e) {
            sending.end(KafkaResults.BUSY);
        }
        return sending.await();
    }

    /** Returns null if there are too many producers, and all of them are in use. */
    private PooledProducer beginUse(BootstrapServers servers) {
        PooledProducer replaced = null;
        PooledProducer producer;
        synchronized (this) {
            if (isClosed) {
                return null;
            }
            producer = producers.get(servers.id());
            if (producer == null) {
                if (producers.size() >= MAX_PRODUCERS) {
                    replaced = longestUnused();
                    if (replaced == null) {
                        return null;
                    }
                    producers.remove(replaced.id());
                }
                producer = new PooledProducer(servers, factory);
                producers.put(servers.id(), producer);
            }
            producer.beginUse(clock.millis());
        }
        if (replaced != null) {
            replaced.close();
        }
        return producer;
    }

    private PooledProducer longestUnused() {
        return producers.values().stream()
                .filter(producer -> !producer.isUsed())
                .min(Comparator.comparingLong(PooledProducer::lastUsed))
                .orElse(null);
    }

    private synchronized void endUse(PooledProducer producer) {
        producer.endUse(clock.millis());
    }

    void closeIdle() {
        long limit = clock.millis() - IDLE_LIMIT.toMillis();
        List<PooledProducer> idle = new ArrayList<>();
        synchronized (this) {
            for (PooledProducer producer : producers.values()) {
                if (!producer.isUsed() && producer.lastUsed() <= limit) {
                    idle.add(producer);
                }
            }
            idle.forEach(producer -> producers.remove(producer.id()));
        }
        idle.forEach(PooledProducer::close);
    }

    @Override
    public void close() {
        idleCheck.shutdown();
        List<PooledProducer> all;
        synchronized (this) {
            if (isClosed) {
                return;
            }
            isClosed = true;
            all = List.copyOf(producers.values());
            producers.clear();
        }
        all.forEach(PooledProducer::close);
        factory.awaitClosed(CLOSE_LIMIT);
    }

    /** A record on its way. It uses the producer until its result is known. */
    private final class Sending implements Runnable {
        private final PooledProducer producer;
        private final ProducerRecord<byte[], byte[]> record;
        private final long deadline = System.nanoTime() + sendLimit.toNanos();
        private final AtomicBoolean isEnded = new AtomicBoolean();
        private final CompletableFuture<DeliveryResult> result = new CompletableFuture<>();

        Sending(PooledProducer producer, ProducerRecord<byte[], byte[]> record) {
            this.producer = producer;
            this.record = record;
        }

        @Override
        public void run() {
            producer.send(record, () -> System.nanoTime() - deadline >= 0, this::end);
        }

        /** Only the first call counts. */
        void end(DeliveryResult outcome) {
            if (isEnded.compareAndSet(false, true)) {
                // First, so that the producer can be replaced as soon as somebody has the result.
                endUse(producer);
                result.complete(outcome);
            }
        }

        DeliveryResult await() {
            try {
                return result.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                withdraw();
            } catch (InterruptedException e) {
                withdraw();
                Thread.currentThread().interrupt();
            } catch (ExecutionException e) {
                throw new IllegalStateException("the result is never an exception", e);
            }
            // If the record is being sent already, it may still be written.
            return KafkaResults.TIMEOUT;
        }

        private void withdraw() {
            if (producer.withdraw(this)) {
                end(KafkaResults.TIMEOUT);
            }
        }
    }
}
