// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.delivery.DeliveryConfig;
import com.delaymesh.delivery.DeliveryEngine;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.SimpleTimeWheels;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/** A delivery that ends because of a defect, together with the SDK of OpenTelemetry. */
@Timeout(30)
class UnexpectedFailureTest {
    @RegisterExtension
    static final OpenTelemetryExtension TELEMETRY = OpenTelemetryExtension.create();

    /** Fails after the message has been claimed, and before the sink is called. */
    private static final DelayMeshMetrics FAILING =
            new DelayMeshMetrics() {
                @Override
                public void deliveryStarted(String sinkType, Duration lag) {
                    throw new IllegalStateException("a failure of the test");
                }
            };

    @Test
    void theSpanHasAResult() {
        Clock clock = Clock.systemUTC();
        InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
        storage.init(new ServerPluginContext("test", Map.of(), clock));
        storage.saveTimeWheel(new TimeWheelMeta("1", "tag"), 2);
        storage.takeOver("1", 1);
        try (SimpleTimeWheels timeWheels = new SimpleTimeWheels(storage, entry -> true, clock);
                DeliveryEngine engine =
                        DeliveryEngine.create(
                                storage,
                                (type, config) -> {
                                    throw new AssertionError("no sink is called");
                                },
                                timeWheels.registry(),
                                retryCount -> Duration.ofSeconds(1),
                                FAILING,
                                clock,
                                new DeliveryConfig(1, 1))) {
            Leadership leadership =
                    new Leadership(
                            "1",
                            new NodeEndpoint("node-1", "127.0.0.1", 9_080),
                            1,
                            TimeWheelLifecycle.ACTIVE);
            timeWheels.listener().onAcquired(leadership, SwitchReason.PLANNED);
            engine.onAcquired(leadership, SwitchReason.PLANNED);
            MessageRef ref = MessageRef.of("1", 1);
            long now = clock.millis();
            storage.create(
                    new CreateCommand(
                            ref, "test", "{}", "a", new byte[0], null, now, now, null, null),
                    1);
            engine.onDue(new ScheduleEntry(ref.messageId(), now));
            TestNode.await(() -> TELEMETRY.getSpans().size() == 1);
        }

        assertEquals(
                "superseded",
                TELEMETRY
                        .getSpans()
                        .getFirst()
                        .getAttributes()
                        .get(AttributeKey.stringKey("result")));
    }
}
