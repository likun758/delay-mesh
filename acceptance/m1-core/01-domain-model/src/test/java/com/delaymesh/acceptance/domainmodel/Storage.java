// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import com.delaymesh.testsupport.MutableClock;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * An in-memory storage with time wheel 1, whose Leader has epoch 1, and shortcuts for the tests.
 */
final class Storage {

    static final String WHEEL = "1";
    static final long SECOND = 1_000;
    static final long HOUR = 3_600_000;
    static final long DAY = 24 * HOUR;
    static final long RETENTION = 2 * DAY;
    static final long LEASE = 60 * SECOND;
    static final String SINK_CONFIG = "{\"destination\":\"d\"}";
    static final byte[] PAYLOAD = "payload".getBytes(StandardCharsets.UTF_8);

    final MutableClock clock = new MutableClock(Instant.parse("2026-03-01T10:15:30.123Z"));
    final InMemoryStoragePlugin plugin = new InMemoryStoragePlugin();

    Storage() {
        this(Map.of("status-retention", Long.toString(RETENTION)));
    }

    Storage(Map<String, String> config) {
        plugin.init(context(config, clock));
        plugin.saveTimeWheel(new TimeWheelMeta(WHEEL, "tw1-0"), 2);
        plugin.takeOver(WHEEL, 1);
    }

    static PluginContext context(Map<String, String> config, Clock clock) {
        return new PluginContext() {
            @Override
            public String clusterName() {
                return "acceptance";
            }

            @Override
            public Map<String, String> config() {
                return config;
            }

            @Override
            public Clock clock() {
                return clock;
            }
        };
    }

    long now() {
        return clock.millis();
    }

    void advance(long millis) {
        clock.advance(Duration.ofMillis(millis));
    }

    static MessageRef ref(long snowflake) {
        return MessageRef.of(WHEEL, snowflake);
    }

    static CreateCommand command(MessageRef ref, long createdAt, long deliverAt, String hash) {
        return new CreateCommand(
                ref, "test", SINK_CONFIG, "d", PAYLOAD, "tag", createdAt, deliverAt, hash, "trace");
    }

    /** Creates a message that is due in an hour. */
    CreateResult create(MessageRef ref, String hash, long epoch) {
        return plugin.create(command(ref, now(), now() + HOUR, hash), epoch);
    }

    MessageRef pending(long snowflake) {
        create(ref(snowflake), null, 1);
        return ref(snowflake);
    }

    /** The attempt is "a" followed by the number of the message, and the epoch is 1. */
    MessageRef delivering(long snowflake) {
        MessageRef ref = pending(snowflake);
        claim(ref, "a" + snowflake, 1).orElseThrow();
        return ref;
    }

    MessageRef failed(long snowflake) {
        MessageRef ref = delivering(snowflake);
        plugin.complete(failure(ref, "a" + snowflake));
        return ref;
    }

    Optional<ClaimedMessage> claim(MessageRef ref, String attemptId, long epoch) {
        return plugin.claim(ref, new DeliveryLease(attemptId, now() + LEASE), epoch);
    }

    MessageState state(MessageRef ref) {
        return plugin.findState(ref).orElseThrow();
    }

    DeliveryOutcome success(MessageRef ref, String attemptId) {
        return new DeliveryOutcome(
                ref, attemptId, MessageStatus.DELIVERED, now() - 20, now() - 10, null, null, null);
    }

    DeliveryOutcome retry(MessageRef ref, String attemptId, long nextAttemptAt) {
        return new DeliveryOutcome(
                ref,
                attemptId,
                MessageStatus.PENDING,
                now() - 20,
                now() - 10,
                nextAttemptAt,
                "HTTP_503",
                "busy");
    }

    DeliveryOutcome failure(MessageRef ref, String attemptId) {
        return new DeliveryOutcome(
                ref,
                attemptId,
                MessageStatus.FAILED,
                now() - 20,
                now() - 10,
                null,
                "HTTP_400",
                null);
    }

    /** A range around the current time. It has an end, because a storage may read hour by hour. */
    TimeRange anyTime() {
        return new TimeRange(now() - 40 * DAY, now() + 40 * DAY);
    }

    List<ScheduleEntry> scanAll() {
        return scan(anyTime().fromInclusive(), anyTime().toExclusive());
    }

    List<ScheduleEntry> scan(long from, long to) {
        List<ScheduleEntry> entries = new ArrayList<>();
        plugin.scanPending(WHEEL, new TimeRange(from, to), entries::add);
        return entries;
    }

    /** Everything that can be observed, to check that a rejected call has changed nothing. */
    List<Object> snapshot(MessageRef... refs) {
        List<Object> all = new ArrayList<>();
        for (MessageRef ref : refs) {
            all.add(plugin.findState(ref));
        }
        all.add(plugin.currentEpoch(WHEEL));
        all.add(plugin.stat(WHEEL));
        all.add(plugin.loadMeta());
        all.add(Set.copyOf(scanAll()));
        all.add(Set.copyOf(plugin.findInterrupted(WHEEL, Long.MAX_VALUE, 0, 1_000)));
        return all;
    }
}
