// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import com.delaymesh.spi.TargetNotAllowedException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Creates and closes producers. Thread-safe. */
class ProducerFactory {
    /** Asks the system for the addresses of a name. */
    interface Lookup {
        InetAddress[] find(String name) throws UnknownHostException;
    }

    /**
     * Closing takes a while, during which a producer already has a successor. This only limits how
     * many there are if closing takes very long.
     */
    static final int MAX_OPEN = 2 * ProducerPool.MAX_PRODUCERS;

    private static final Logger LOG = LoggerFactory.getLogger(ProducerFactory.class);

    /** As long as a record may take, so that no record is lost that is still being sent. */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    private final Map<String, Object> settings;
    private final ServerPolicy policy;
    private final Lookup lookup;
    private final Function<Map<String, Object>, Producer<byte[], byte[]>> constructor;
    private final Semaphore open = new Semaphore(MAX_OPEN);

    /**
     * @param settings the parameters of all producers, without the servers
     */
    ProducerFactory(Map<String, Object> settings, ServerPolicy policy) {
        this(settings, policy, InetAddress::getAllByName, KafkaProducer::new);
    }

    ProducerFactory(
            Map<String, Object> settings,
            ServerPolicy policy,
            Lookup lookup,
            Function<Map<String, Object>, Producer<byte[], byte[]>> constructor) {
        this.settings = settings;
        this.policy = policy;
        this.lookup = lookup;
        this.constructor = constructor;
    }

    /**
     * Checks the addresses of the servers and creates a producer. May take as long as the lookups.
     *
     * <p>The producer looks up the names again, now and later. Only the list of allowed servers
     * protects against names that change their addresses.
     *
     * @throws SendFailedException if a server is not allowed, if none has an address, or if too
     *     many producers are open
     */
    Producer<byte[], byte[]> create(BootstrapServers servers) {
        checkAddresses(servers);
        if (!open.tryAcquire()) {
            throw new SendFailedException(KafkaResults.BUSY);
        }
        boolean isCreated = false;
        try {
            Map<String, Object> complete = new HashMap<>(settings);
            complete.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servers.id());
            Producer<byte[], byte[]> producer = constructor.apply(complete);
            isCreated = true;
            return producer;
        } catch (KafkaException e) {
            if (hasNoServer(e)) {
                throw new SendFailedException(KafkaResults.UNAVAILABLE);
            }
            throw e;
        } finally {
            if (!isCreated) {
                open.release();
            }
        }
    }

    /**
     * Returns whether the producer has not found the address of any server, although there was one
     * a moment ago. The parameters are checked when the node starts and the servers have been
     * parsed, so that nothing else can be wrong with them.
     */
    private static boolean hasNoServer(KafkaException failure) {
        for (Throwable e = failure; e != null; e = e.getCause()) {
            if (e instanceof ConfigException
                    && String.valueOf(e.getMessage())
                            .contains(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)) {
                return true;
            }
        }
        return false;
    }

    private void checkAddresses(BootstrapServers servers) {
        boolean isAnyKnown = false;
        for (BootstrapServers.Server server : servers.servers()) {
            Host host = server.host();
            try {
                InetAddress[] addresses =
                        host.address() == null
                                ? lookup.find(host.name())
                                : new InetAddress[] {host.address()};
                for (InetAddress address : addresses) {
                    policy.check(address);
                }
                isAnyKnown |= addresses.length > 0;
            } catch (UnknownHostException e) {
                LOG.debug("The address of a Kafka server was not found");
            } catch (TargetNotAllowedException e) {
                throw new SendFailedException(KafkaResults.notAllowed(e));
            }
        }
        if (!isAnyKnown) {
            throw new SendFailedException(KafkaResults.UNAVAILABLE);
        }
    }

    /** Closes a producer in a thread of its own, because it waits for the records being sent. */
    void close(Producer<byte[], byte[]> producer) {
        Thread.ofPlatform()
                .daemon()
                .name("dm-kafka-close")
                .start(() -> {
                    try {
                        producer.close(CLOSE_TIMEOUT);
                    } catch (RuntimeException e) {
                        LOG.warn(
                                "Closing a Kafka producer has failed: {}", KafkaResults.typesOf(e));
                    } finally {
                        open.release();
                    }
                });
    }

    /** Waits until all producers are closed. Afterwards, none can be created any more. */
    void awaitClosed(Duration timeout) {
        try {
            if (!open.tryAcquire(MAX_OPEN, timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                LOG.warn("Not all Kafka producers were closed in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
