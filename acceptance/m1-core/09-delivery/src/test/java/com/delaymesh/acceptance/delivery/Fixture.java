// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.delivery.DeliveryConfig;
import com.delaymesh.delivery.DeliveryEngine;
import com.delaymesh.delivery.RetryPolicy;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.function.BiConsumer;

/** The delivery of one node. The time only passes when a test says so. */
final class Fixture implements AutoCloseable {
    static final long NOW = 1_798_000_000_000L;
    static final String PAYLOAD = "payload-Kq77";
    static final Duration RETRY = Duration.ofSeconds(30);

    /** The tests see the storage directly, and the delivery through {@link #before}. */
    final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();

    /** Is told the method and its arguments. May throw instead of the storage. */
    volatile BiConsumer<String, Object[]> before = (method, arguments) -> {};

    /** The same after the call, so that its result gets lost if this throws. */
    volatile BiConsumer<String, Object[]> after = (method, arguments) -> {};

    final MutableClock clock = new MutableClock(Instant.ofEpochMilli(NOW));
    final Wheels wheels = new Wheels();
    final Sinks sinks = new Sinks();
    final Metrics metrics = new Metrics();
    final DeliveryEngine engine;

    Fixture() {
        this(1_000, 200);
    }

    Fixture(int maxInflight, int maxPerDestination) {
        storage.init(
                new PluginContext() {
                    @Override
                    public String clusterName() {
                        return "test";
                    }

                    @Override
                    public Map<String, String> config() {
                        return Map.of();
                    }

                    @Override
                    public Clock clock() {
                        return clock;
                    }
                });
        engine =
                DeliveryEngine.create(
                        faulty(),
                        sinks,
                        wheels,
                        retryCount -> RETRY.multipliedBy(1L << retryCount),
                        metrics,
                        clock,
                        new DeliveryConfig(maxInflight, maxPerDestination));
        lead("1", 1);
    }

    private StoragePlugin faulty() {
        return (StoragePlugin)
                Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {StoragePlugin.class},
                        (proxy, method, arguments) -> {
                            before.accept(method.getName(), arguments);
                            try {
                                Object result = method.invoke(storage, arguments);
                                after.accept(method.getName(), arguments);
                                return result;
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
    }

    static Leadership leadership(String twId, long epoch) {
        return new Leadership(
                twId,
                new NodeEndpoint("node-1", "10.0.0.1", 9080),
                epoch,
                TimeWheelLifecycle.ACTIVE);
    }

    /** This node becomes the Leader, without telling the delivery. */
    void lead(String twId, long epoch) {
        storage.saveTimeWheel(
                new TimeWheelMeta(twId, "tw" + twId + "-0"), Integer.parseInt(twId) + 1L);
        storage.takeOver(twId, epoch);
        wheels.lead(twId, epoch);
    }

    void acquire(String twId, long epoch, SwitchReason reason) {
        lead(twId, epoch);
        engine.onAcquired(leadership(twId, epoch), reason);
    }

    ScheduleEntry create(String messageId, String sinkType, String config, long deliverAt) {
        return create(messageId, sinkType, config, config, deliverAt);
    }

    ScheduleEntry create(
            String messageId, String sinkType, String config, String destination, long deliverAt) {
        CreateCommand command =
                new CreateCommand(
                        MessageRef.parse(messageId),
                        sinkType,
                        config,
                        destination,
                        PAYLOAD.getBytes(StandardCharsets.UTF_8),
                        null,
                        clock.millis(),
                        deliverAt,
                        null,
                        "00-trace");
        long epoch = storage.currentEpoch(command.ref().twId());
        assertEquals(CreateResult.Type.CREATED, storage.create(command, epoch).type());
        return new ScheduleEntry(messageId, deliverAt);
    }

    /** Creates a message that is due now. */
    ScheduleEntry create(String messageId, String downstream) {
        return create(messageId, Sinks.TYPE, downstream, clock.millis());
    }

    void deliver(String messageId, String downstream) {
        assertTrue(engine.onDue(create(messageId, downstream)));
    }

    MessageState state(String messageId) {
        return storage.findState(MessageRef.parse(messageId)).orElseThrow();
    }

    void waitFor(String messageId, MessageStatus status) {
        Waiting.until(10, () -> state(messageId).status() == status);
    }

    boolean idle() {
        return engine.inflight() == 0
                && metrics.value(Gauge.DELIVERY_WAITING, Sinks.TYPE) <= 0
                && metrics.value(Gauge.DELIVERY_INFLIGHT, Sinks.TYPE) <= 0;
    }

    void waitUntilIdle() {
        Waiting.until(10, this::idle);
    }

    @Override
    public void close() {
        engine.close();
        storage.close();
    }

    static RetryPolicy policy() {
        return RetryPolicy.standard(java.util.random.RandomGenerator.getDefault());
    }
}
