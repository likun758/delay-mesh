// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.MessageQueries;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Stores messages in Redis 5.0 or newer: a single server, one with Sentinel, or a Redis Cluster.
 */
public final class RedisStoragePlugin implements StoragePlugin {
    /** Null before {@link #init}, or if it has failed. */
    private RedisLink link;

    private MessageStore messages;
    private IdempotencyStore idempotency;
    private TimeWheelStore timeWheels;
    private IndexScanner scanner;
    private RedisMessageQueries queries;

    /** Creates the plugin without connecting to Redis. */
    public RedisStoragePlugin() {}

    @Override
    public String type() {
        return "redis";
    }

    /**
     * Prepares the plugin. If Redis cannot be reached, this returns nevertheless, and connecting
     * continues in the background.
     *
     * @throws IllegalArgumentException if a setting is missing or invalid
     * @throws IllegalStateException if the version of Redis is not supported
     */
    @Override
    public void init(PluginContext context) {
        RedisSettings settings = RedisSettings.parse(context.config());
        Clock clock = context.clock();
        RedisKeys keys = new RedisKeys(context.clusterName());
        Expiry expiry = new Expiry(clock, settings.statusRetention());
        RedisLink opened =
                new RedisLink(
                        settings.mode() == RedisMode.CLUSTER
                                ? new ClusterConnector(settings)
                                : new SingleMasterConnector(settings));
        TimeWheelDirectory wheels =
                new TimeWheelDirectory(
                        keys, clock, () -> TimeWheelStore.readHashTags(opened, keys));
        messages = new MessageStore(opened, wheels, clock, expiry);
        idempotency = new IdempotencyStore(opened, keys, expiry);
        timeWheels = new TimeWheelStore(opened, keys, wheels, expiry);
        scanner = new IndexScanner(opened, wheels);
        queries = new RedisMessageQueries(opened, keys, expiry);
        try {
            opened.start();
        } catch (IllegalStateException e) {
            opened.close();
            throw e;
        }
        link = opened;
    }

    @Override
    public CreateResult create(CreateCommand command, long epoch) {
        return messages.create(command, epoch);
    }

    @Override
    public Optional<MessageState> findState(MessageRef ref) {
        return messages.findState(ref);
    }

    @Override
    public CancelResult cancel(MessageRef ref, long epoch) {
        return messages.cancel(ref, epoch);
    }

    @Override
    public IdempotencyRecord reserve(IdempotencyRecord record) {
        return idempotency.reserve(record);
    }

    @Override
    public Optional<IdempotencyRecord> findIdempotency(String keyHash) {
        return idempotency.find(keyHash);
    }

    @Override
    public boolean replace(IdempotencyRecord expected, IdempotencyRecord updated) {
        return idempotency.replace(expected, updated);
    }

    @Override
    public Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch) {
        return messages.claim(ref, lease, epoch);
    }

    @Override
    public boolean complete(DeliveryOutcome outcome) {
        return messages.complete(outcome);
    }

    @Override
    public boolean recover(MessageRef ref, String attemptId, long epoch) {
        return messages.recover(ref, attemptId, epoch);
    }

    @Override
    public RedeliverResult redeliver(MessageRef ref, long epoch) {
        return messages.redeliver(ref, epoch);
    }

    @Override
    public void takeOver(String twId, long epoch) {
        timeWheels.takeOver(twId, epoch);
    }

    @Override
    public long currentEpoch(String twId) {
        return timeWheels.currentEpoch(twId);
    }

    @Override
    public void scanPending(String twId, TimeRange range, Consumer<ScheduleEntry> consumer) {
        scanner.scanPending(twId, range, consumer);
    }

    @Override
    public List<InflightEntry> findInterrupted(String twId, long now, long epochBefore, int limit) {
        return scanner.findInterrupted(twId, now, epochBefore, limit);
    }

    @Override
    public TimeWheelStat stat(String twId) {
        return timeWheels.stat(twId);
    }

    @Override
    public long recount(String twId, long epoch) {
        return timeWheels.recount(twId, epoch);
    }

    @Override
    public ClusterMeta loadMeta() {
        return timeWheels.loadMeta();
    }

    @Override
    public void saveTimeWheel(TimeWheelMeta meta, long nextTwId) {
        timeWheels.saveTimeWheel(meta, nextTwId);
    }

    @Override
    public void deleteTimeWheel(String twId) {
        timeWheels.deleteTimeWheel(twId);
    }

    @Override
    public Optional<MessageQueries> queries() {
        return Optional.of(queries);
    }

    @Override
    public void close() {
        if (link != null) {
            link.close();
        }
    }
}
