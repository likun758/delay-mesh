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
    /** A producer that is created by the first thread that needs it. The others wait for it. */
    private static final class Shared {
        final CompletableFuture<Producer<byte[], byte[]>> producer = new CompletableFuture<>();

        /**
         * Why it was closed, or null. Set before it is closed, because threads that already have it
         * then get an exception that does not tell.
         */
        final AtomicReference<DeliveryResult> closedBecause = new AtomicReference<>();
    }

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

    /** Null if the next record has to create a producer. */
    private final AtomicReference<Shared> current = new AtomicReference<>();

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
        Shared used = obtain();
        try {
            Producer<byte[], byte[]> producer = used.producer.join();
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
    private Shared obtain() {
        Shared created = new Shared();
        Shared other = current.compareAndExchange(null, created);
        if (other != null) {
            return other;
        }
        try {
            created.producer.complete(factory.create(servers));
        } catch (RuntimeException | Error e) {
            // Removed first, so that the next record tries it again.
            current.compareAndSet(created, null);
            created.producer.completeExceptionally(e);
        }
        return created;
    }

    private DeliveryResult resultOf(Shared used, Throwable failure) {
        if (failure == null) {
            return DeliveryResult.success();
        }
        DeliveryResult result = KafkaResults.of(failure);
        if (result == KafkaResults.ERROR) {
            DeliveryResult reason = used.closedBecause.get();
            if (reason != null) {
                return reason;
            }
            LOG.warn("Writing to Kafka has failed: {}", KafkaResults.typesOf(failure));
        }
        if (KafkaResults.breaksProducer(failure) && current.compareAndSet(used, null)) {
            close(used, result);
        }
        return result;
    }

    /** Closes the producer in the background, as soon as it is created. */
    private void close(Shared shared, DeliveryResult reason) {
        shared.closedBecause.set(reason);
        shared.producer.thenAccept(factory::close);
    }

    /** Closes the producer. No other can be created afterwards. */
    void close() {
        Shared none = new Shared();
        none.producer.completeExceptionally(new SendFailedException(KafkaResults.BUSY));
        Shared last = current.getAndSet(none);
        threads.shutdown();
        if (last != null) {
            close(last, KafkaResults.BUSY);
        }
    }
}
