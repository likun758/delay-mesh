// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/** One time wheel in an in-memory storage, at a time that is 10 minutes after a full hour. */
final class Fixture {
    static final String WHEEL = "1";
    static final Instant START = Instant.parse("2026-01-05T10:10:00Z");

    final MutableClock clock = new MutableClock(START);
    final StoragePlugin storage;

    Fixture() {
        this(new InMemoryStoragePlugin());
    }

    Fixture(StoragePlugin storage) {
        this.storage = storage;
        storage.init(new Context(clock));
        storage.saveTimeWheel(new TimeWheelMeta(WHEEL, "tw1-0"), 2);
    }

    static Leadership leadership(long epoch) {
        return new Leadership(
                WHEEL,
                new NodeEndpoint("node-1", "127.0.0.1", 9090),
                epoch,
                TimeWheelLifecycle.ACTIVE);
    }

    static MessageRef ref(long snowflake) {
        return MessageRef.of(WHEEL, snowflake);
    }

    /** Creates a message that is due after the delay, which may be negative. */
    ScheduleEntry create(long snowflake, Duration delay, long epoch) {
        return create(snowflake, delay, epoch, "test", "{}");
    }

    ScheduleEntry create(long snowflake, Duration delay, long epoch, String type, String config) {
        long deliverAt = clock.millis() + delay.toMillis();
        CreateResult result =
                storage.create(
                        new CreateCommand(
                                ref(snowflake),
                                type,
                                config,
                                "downstream",
                                "payload".getBytes(StandardCharsets.UTF_8),
                                null,
                                clock.millis(),
                                deliverAt,
                                null,
                                null),
                        epoch);
        assertEquals(CreateResult.Type.CREATED, result.type());
        return new ScheduleEntry(ref(snowflake).messageId(), deliverAt);
    }

    MessageState state(long snowflake) {
        return storage.findState(ref(snowflake)).orElseThrow();
    }

    record Context(Clock clock) implements PluginContext {
        @Override
        public String clusterName() {
            return "acceptance";
        }

        @Override
        public Map<String, String> config() {
            return Map.of();
        }
    }
}
