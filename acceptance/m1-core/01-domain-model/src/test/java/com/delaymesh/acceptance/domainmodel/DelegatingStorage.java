// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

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
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.spi.storage.TimeWheelStat;
import com.delaymesh.testsupport.InMemoryStoragePlugin;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/** Passes everything to a correct storage. The faulty ones override single methods. */
class DelegatingStorage implements StoragePlugin {

    protected final StoragePlugin real = new InMemoryStoragePlugin();
    protected PluginContext context;

    @Override
    public String type() {
        return "delegating";
    }

    @Override
    public void init(PluginContext context) {
        this.context = context;
        real.init(context);
    }

    @Override
    public CreateResult create(CreateCommand command, long epoch) {
        return real.create(command, epoch);
    }

    @Override
    public Optional<MessageState> findState(MessageRef ref) {
        return real.findState(ref);
    }

    @Override
    public CancelResult cancel(MessageRef ref, long epoch) {
        return real.cancel(ref, epoch);
    }

    @Override
    public IdempotencyRecord reserve(IdempotencyRecord record) {
        return real.reserve(record);
    }

    @Override
    public Optional<IdempotencyRecord> findIdempotency(String keyHash) {
        return real.findIdempotency(keyHash);
    }

    @Override
    public boolean replace(IdempotencyRecord expected, IdempotencyRecord updated) {
        return real.replace(expected, updated);
    }

    @Override
    public Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch) {
        return real.claim(ref, lease, epoch);
    }

    @Override
    public boolean complete(DeliveryOutcome outcome) {
        return real.complete(outcome);
    }

    @Override
    public boolean recover(MessageRef ref, String attemptId, long epoch) {
        return real.recover(ref, attemptId, epoch);
    }

    @Override
    public RedeliverResult redeliver(MessageRef ref, long epoch) {
        return real.redeliver(ref, epoch);
    }

    @Override
    public void takeOver(String twId, long epoch) {
        real.takeOver(twId, epoch);
    }

    @Override
    public long currentEpoch(String twId) {
        return real.currentEpoch(twId);
    }

    @Override
    public void scanPending(String twId, TimeRange range, Consumer<ScheduleEntry> consumer) {
        real.scanPending(twId, range, consumer);
    }

    @Override
    public List<InflightEntry> findInterrupted(String twId, long now, long epochBefore, int limit) {
        return real.findInterrupted(twId, now, epochBefore, limit);
    }

    @Override
    public TimeWheelStat stat(String twId) {
        return real.stat(twId);
    }

    @Override
    public long recount(String twId, long epoch) {
        return real.recount(twId, epoch);
    }

    @Override
    public ClusterMeta loadMeta() {
        return real.loadMeta();
    }

    @Override
    public void saveTimeWheel(TimeWheelMeta meta, long nextTwId) {
        real.saveTimeWheel(meta, nextTwId);
    }

    @Override
    public void deleteTimeWheel(String twId) {
        real.deleteTimeWheel(twId);
    }

    @Override
    public void close() {
        real.close();
    }
}
