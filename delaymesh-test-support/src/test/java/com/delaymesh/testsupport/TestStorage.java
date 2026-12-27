// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.common.Leadership;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.time.Clock;
import java.util.Map;

/** An in-memory storage with the time wheels 1 and 2, and the data that tests put into it. */
final class TestStorage {
    static final String WHEEL = "1";
    static final String OTHER_WHEEL = "2";

    private TestStorage() {}

    static InMemoryStoragePlugin open(Clock clock) {
        InMemoryStoragePlugin storage = new InMemoryStoragePlugin();
        storage.init(context(clock));
        storage.saveTimeWheel(new TimeWheelMeta(WHEEL, "tw1-0"), 2);
        storage.saveTimeWheel(new TimeWheelMeta(OTHER_WHEEL, "tw2-0"), 3);
        return storage;
    }

    static PluginContext context(Clock clock) {
        return new Context("test", Map.of(), clock);
    }

    private record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {}

    static Leadership leadership(String twId, long epoch) {
        NodeEndpoint node = new NodeEndpoint("node-1", "localhost", 1);
        return new Leadership(twId, node, epoch, TimeWheelLifecycle.ACTIVE);
    }

    /** Creates a pending message in the first time wheel. */
    static ScheduleEntry create(
            InMemoryStoragePlugin storage, long snowflake, long deliverAt, long epoch) {
        MessageRef ref = MessageRef.of(WHEEL, snowflake);
        storage.create(
                new CreateCommand(
                        ref, "test", "{}", "d", new byte[0], null, 0, deliverAt, null, null),
                epoch);
        return new ScheduleEntry(ref.messageId(), deliverAt);
    }
}
