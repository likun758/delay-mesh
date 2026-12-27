// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.PreparedSink;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.DeliveryStage;
import com.delaymesh.testsupport.MinimalPathContract;
import com.delaymesh.testsupport.SimpleDelivery;
import com.delaymesh.testsupport.TimeWheelStage;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Check 3: {@code advance} stops whenever a message is due. Also runs the inherited tests. */
class AdvanceTest extends MinimalPathContract {
    private final List<Long> deliveredAt = new ArrayList<>();
    private StoragePlugin storage;
    private TimeWheelRegistry timeWheels;

    @Override
    protected TimeWheelStage createTimeWheels(
            StoragePlugin storage, DueMessageHandler handler, Clock clock) {
        this.storage = storage;
        TimeWheelStage stage = super.createTimeWheels(storage, handler, clock);
        timeWheels = stage.registry();
        return stage;
    }

    @Override
    protected DeliveryStage createDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry wheels, Clock clock) {
        SinkRegistry observed =
                (type, config) ->
                        type.equals("acceptance") ? observer() : sinks.prepare(type, config);
        return new SimpleDelivery(storage, observed, wheels, clock);
    }

    /** Fails the first delivery of each message. */
    private PreparedSink observer() {
        return new PreparedSink() {
            @Override
            public String destination() {
                return "downstream";
            }

            @Override
            public DeliveryResult deliver(DeliveryRequest request) {
                deliveredAt.add(clock.millis());
                return request.attempt() == 1
                        ? DeliveryResult.retryable("DOWN", null)
                        : DeliveryResult.success();
            }
        };
    }

    @Test
    void stopsWheneverAMessageIsDue() {
        long start = clock.millis();
        TimeWheel wheel = timeWheels.all().iterator().next();
        long first = start + Duration.ofMinutes(10).toMillis();
        long second = start + Duration.ofHours(30 * 24).toMillis();
        submit(wheel, 1001, second);
        submit(wheel, 1002, first);

        advance(Duration.ofDays(31));

        long retry = Duration.ofSeconds(30).toMillis();
        assertEquals(List.of(first, first + retry, second, second + retry), deliveredAt);
        assertEquals(start + Duration.ofDays(31).toMillis(), clock.millis());
    }

    private void submit(TimeWheel wheel, long snowflake, long deliverAt) {
        MessageRef ref = MessageRef.of(wheel.id(), snowflake);
        storage.create(
                new CreateCommand(
                        ref,
                        "acceptance",
                        "{}",
                        "downstream",
                        new byte[] {1},
                        null,
                        clock.millis(),
                        deliverAt,
                        null,
                        null),
                wheel.epoch());
        wheel.add(new ScheduleEntry(ref.messageId(), deliverAt));
    }
}
