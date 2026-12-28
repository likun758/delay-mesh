// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * An engine with a storage in memory, whose clock is moved by the tests. This node leads the time
 * wheel 1 in epoch 1.
 */
final class Fixture implements AutoCloseable {
    static final long NOW = 1_800_000_000_000L;
    static final long RETRY_MILLIS = 30_000;

    final MutableClock clock = new MutableClock(Instant.ofEpochMilli(NOW));
    final InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
    final TestTimeWheels timeWheels = new TestTimeWheels();
    final TestMetrics metrics = new TestMetrics();
    final List<DeliveryRequest> requests = new CopyOnWriteArrayList<>();
    volatile Function<DeliveryRequest, DeliveryResult> sink = request -> DeliveryResult.success();
    final DeliveryEngine engine;

    private record Context(Clock clock) implements PluginContext {
        @Override
        public String clusterName() {
            return "test";
        }

        @Override
        public Map<String, String> config() {
            return Map.of();
        }
    }

    Fixture(int maxInflight, int maxInflightPerDestination) {
        storage.init(new Context(clock));
        engine =
                DeliveryEngine.create(
                        storage,
                        sinks(),
                        timeWheels,
                        retryCount -> Duration.ofMillis(RETRY_MILLIS),
                        metrics,
                        clock,
                        new DeliveryConfig(maxInflight, maxInflightPerDestination));
        lead("1", 1, SwitchReason.PLANNED);
    }

    private SinkRegistry sinks() {
        return (sinkType, sinkConfig) ->
                new PreparedSink() {
                    @Override
                    public String destination() {
                        return sinkConfig;
                    }

                    @Override
                    public DeliveryResult deliver(DeliveryRequest request) {
                        requests.add(request);
                        return sink.apply(request);
                    }
                };
    }

    static Leadership leadership(String twId, long epoch) {
        return new Leadership(
                twId,
                new NodeEndpoint("node-1", "10.0.0.1", 9080),
                epoch,
                TimeWheelLifecycle.ACTIVE);
    }

    void lead(String twId, long epoch, SwitchReason reason) {
        storage.saveTimeWheel(new TimeWheelMeta(twId, "tw" + twId + "-0"), 100);
        storage.takeOver(twId, epoch);
        timeWheels.lead(twId, epoch);
        engine.onAcquired(leadership(twId, epoch), reason);
    }

    /** Creates a message that is due after a time. */
    ScheduleEntry create(String messageId, String destination, Duration delay) {
        MessageRef ref = MessageRef.parse(messageId);
        long deliverAt = clock.millis() + delay.toMillis();
        storage.create(
                new CreateCommand(
                        ref,
                        "test",
                        "{}",
                        destination,
                        new byte[0],
                        null,
                        clock.millis(),
                        deliverAt,
                        null,
                        null),
                storage.currentEpoch(ref.twId()));
        return new ScheduleEntry(messageId, deliverAt);
    }

    /** Creates a message that is due, and hands it over. */
    void trigger(String messageId, String destination) {
        if (!engine.onDue(create(messageId, destination, Duration.ZERO))) {
            throw new AssertionError(messageId + " was not accepted");
        }
    }

    /** Creates a message whose delivery has been started by a node that is gone. */
    void createInterrupted(String messageId) {
        create(messageId, "a", Duration.ZERO);
        MessageRef ref = MessageRef.parse(messageId);
        DeliveryLease lease = new DeliveryLease("old-" + messageId, clock.millis() + 60_000);
        storage.claim(ref, lease, storage.currentEpoch(ref.twId())).orElseThrow();
    }

    MessageState state(String messageId) {
        return storage.findState(MessageRef.parse(messageId)).orElseThrow();
    }

    @Override
    public void close() {
        engine.close();
        storage.close();
    }
}
