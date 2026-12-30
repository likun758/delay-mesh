// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import com.delaymesh.spi.DeliveryResult;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The producer of one cluster, with threads of its own.
 *
 * <p>{@code Producer.send} blocks until it knows the topic, and creating a producer looks up names.
 * With common threads, a cluster that does not respond would hold up all others.
 */
final class PooledProducer {
    static final int THREADS = 4;
    static final int MAX_WAITING = 200;

    private static final Logger LOG = LoggerFactory.getLogger(PooledProducer.class);

    private final BootstrapServers servers;
    private final ProducerFactory factory;
    private final ThreadPoolExecutor threads =
            new ThreadPoolExecutor(
                    THREADS,
                    THREADS,
                    0,
                    TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(MAX_WAITING),
                    Thread.ofPlatform().daemon().name("dm-kafka-send-", 0).factory());

    /**
     * The producer, which may still be being created. Null if the next record has to create one.
     * The other threads wait for it without a lock.
     */
    private final AtomicReference<CompletableFuture<Producer<byte[], byte[]>>> current =
            new AtomicReference<>();

    // Guarded by the pool.
    private int uses;
    private long lastUsed;

    PooledProducer(BootstrapServers servers, ProducerFactory factory) {
        this.servers = servers;
        this.factory = factory;
    }

    String id() {
        return servers.id();
    }

    void beginUse(long now) {
        uses++;
        lastUsed = now;
    }

    void endUse(long now) {
        uses--;
        lastUsed = now;
    }

    boolean isUsed() {
        return uses > 0;
    }

    long lastUsed() {
        return lastUsed;
    }

    /**
     * Runs a task in one of the threads.
     *
     * @throws java.util.concurrent.RejectedExecutionException if too many tasks are waiting
     */
    void execute(Runnable task) {
        threads.execute(task);
    }

    /** Removes a task that was not started. Returns false if it was. */
    boolean withdraw(Runnable task) {
        return threads.remove(task);
    }

    /**
     * Sends a record. Must be called by a thread of this producer.
     *
     * @param isTooLate whether nobody waits for the result any more, so that nothing is sent
     * @param done gets the result, also in a thread of the producer. May be called twice
     */
    void send(
            ProducerRecord<byte[], byte[]> record,
            BooleanSupplier isTooLate,
            Consumer<DeliveryResult> done) {
        CompletableFuture<Producer<byte[], byte[]>> used = obtain();
        try {
            Producer<byte[], byte[]> producer = used.join();
            if (isTooLate.getAsBoolean()) {
                done.accept(KafkaResults.TIMEOUT);
                return;
            }
            producer.send(record, (metadata, failure) -> done.accept(resultOf(used, failure)));
        } catch (CompletionException e) {
            done.accept(resultOf(used, e.getCause()));
        } catch (RuntimeException | Error e) {
            done.accept(resultOf(used, e));
        }
    }

    /** Returns the current producer, and creates it in this thread if there is none. */
    private CompletableFuture<Producer<byte[], byte[]>> obtain() {
        CompletableFuture<Producer<byte[], byte[]>> created = new CompletableFuture<>();
        CompletableFuture<Producer<byte[], byte[]>> other =
                current.compareAndExchange(null, created);
        if (other != null) {
            return other;
        }
        try {
            created.complete(factory.create(servers));
        } catch (RuntimeException | Error e) {
            // Removed first, so that the next record tries it again.
            current.compareAndSet(created, null);
            created.completeExceptionally(e);
        }
        return created;
    }

    private DeliveryResult resultOf(
            CompletableFuture<Producer<byte[], byte[]>> used, Throwable failure) {
        if (failure == null) {
            return DeliveryResult.success();
        }
        DeliveryResult result = KafkaResults.of(failure);
        if (result == KafkaResults.ERROR) {
            LOG.warn("Writing to Kafka has failed: {}", KafkaResults.typesOf(failure));
        }
        if (KafkaResults.breaksProducer(failure) && current.compareAndSet(used, null)) {
            closeWhenCreated(used);
        }
        return result;
    }

    private void closeWhenCreated(CompletableFuture<Producer<byte[], byte[]>> producer) {
        producer.thenAccept(factory::close);
    }

    /** Closes the producer in the background. No other can be created afterwards. */
    void close() {
        CompletableFuture<Producer<byte[], byte[]>> last =
                current.getAndSet(
                        CompletableFuture.failedFuture(new SendFailedException(KafkaResults.BUSY)));
        threads.shutdown();
        if (last != null) {
            closeWhenCreated(last);
        }
    }
}
