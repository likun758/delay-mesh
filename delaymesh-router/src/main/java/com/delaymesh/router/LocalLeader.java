// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import com.delaymesh.common.ClusterView;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.rpc.LeaderOperations;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.time.Clock;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes operations on the time wheels whose Leader is this node, and rejects all others. Every
 * failure is reported as a {@link LeaderRejectedException}.
 */
final class LocalLeader implements LeaderOperations {
    private static final Logger LOG = LoggerFactory.getLogger(LocalLeader.class);

    private final StoragePlugin storage;
    private final ClusterView cluster;
    private final TimeWheelRegistry timeWheels;
    private final Clock clock;

    LocalLeader(
            StoragePlugin storage, ClusterView cluster, TimeWheelRegistry timeWheels, Clock clock) {
        this.storage = storage;
        this.cluster = cluster;
        this.timeWheels = timeWheels;
        this.clock = clock;
    }

    @Override
    public CreateResult create(CreateCommand command) {
        TimeWheel wheel = findTimeWheel(command.ref());
        checkLifecycle(command);
        checkCapacity(wheel, command);
        CreateResult result;
        try {
            // First the storage, then the memory.
            result = access(wheel, () -> storage.create(command, wheel.epoch()));
        } catch (LeaderRejectedException e) {
            if (e.maybeExecuted()) {
                // If the message does not exist, triggering it has no effect.
                schedule(wheel, command.ref(), command.deliverAt());
            }
            throw e;
        }
        if (result.type() == CreateResult.Type.CREATED) {
            log("message.created", command.ref(), "The message has been created");
        }
        if (result.type() != CreateResult.Type.ID_CONFLICT) {
            scheduleIfPending(wheel, result.state());
        }
        return result;
    }

    @Override
    public CancelResult cancel(MessageRef ref) {
        TimeWheel wheel = findTimeWheel(ref);
        CancelResult result = access(wheel, () -> storage.cancel(ref, wheel.epoch()));
        if (result.type() == CancelResult.Type.CANCELLED) {
            wheel.remove(ref.messageId());
            log("message.cancelled", ref, "The message has been cancelled");
        }
        return result;
    }

    /**
     * Does not depend on the lifecycle: a failed message keeps its time wheel from being closed.
     */
    @Override
    public RedeliverResult redeliver(MessageRef ref) {
        TimeWheel wheel = findTimeWheel(ref);
        if (!wheel.hasCapacity()) {
            throw rejection(Reason.CAPACITY_EXCEEDED);
        }
        RedeliverResult result;
        try {
            result = access(wheel, () -> storage.redeliver(ref, wheel.epoch()));
        } catch (LeaderRejectedException e) {
            if (e.maybeExecuted()) {
                // Otherwise it would wait for the next regular check. If it was not executed,
                // triggering the message has no effect.
                schedule(wheel, ref, clock.millis());
            }
            throw e;
        }
        if (result.type() == RedeliverResult.Type.REDELIVERED) {
            scheduleIfPending(wheel, result.state());
        }
        return result;
    }

    private static void log(String event, MessageRef ref, String text) {
        LOG.atInfo()
                .addKeyValue("event", event)
                .addKeyValue("message_id", ref.messageId())
                .addKeyValue("tw_id", ref.twId())
                .log(text);
    }

    private TimeWheel findTimeWheel(MessageRef ref) {
        return timeWheels.find(ref.twId()).orElseThrow(() -> notLeader(ref.twId()));
    }

    private void checkLifecycle(CreateCommand command) {
        String twId = command.ref().twId();
        // Without a known Leader, for example while this node is not registered, the lifecycle is
        // not known either. The time wheel may be about to be closed, and then nobody would deliver
        // the message.
        TimeWheelLifecycle lifecycle =
                cluster.leaderOf(twId)
                        .map(Leadership::lifecycle)
                        .orElseThrow(() -> notLeader(twId));
        if (lifecycle == TimeWheelLifecycle.DELETING) {
            throw rejection(Reason.DELETING);
        }
        // The ID of a request with a key may have been registered before.
        if (lifecycle == TimeWheelLifecycle.RETIRING && command.idempotencyHash() == null) {
            throw new LeaderRejectedException(Reason.RETIRING, null, cluster.ring());
        }
    }

    /** A repeated request needs no room, because its message exists already. */
    private void checkCapacity(TimeWheel wheel, CreateCommand command) {
        if (wheel.hasCapacity()) {
            return;
        }
        boolean mayExist = command.idempotencyHash() != null;
        if (!mayExist || access(wheel, () -> storage.findState(command.ref())).isEmpty()) {
            throw rejection(Reason.CAPACITY_EXCEEDED);
        }
    }

    private static void scheduleIfPending(TimeWheel wheel, MessageState state) {
        if (state.status() == MessageStatus.PENDING) {
            schedule(wheel, state.ref(), state.nextAttemptAt());
        }
    }

    private static void schedule(TimeWheel wheel, MessageRef ref, long time) {
        wheel.add(new ScheduleEntry(ref.messageId(), time));
    }

    /** Accesses the storage, and converts what it throws. */
    private <T> T access(TimeWheel wheel, Supplier<T> operation) {
        try {
            return operation.get();
        } catch (StaleEpochException e) {
            timeWheels.fence(wheel.id(), wheel.epoch());
            throw e.isClosed() ? rejection(Reason.CLOSED) : notLeader(wheel.id());
        } catch (StorageUnavailableException e) {
            throw rejection(Reason.STORAGE_UNAVAILABLE);
        } catch (StorageTimeoutException e) {
            throw rejection(Reason.STORAGE_TIMEOUT);
        } catch (RuntimeException e) {
            // Nobody can prove that nothing was written.
            LOG.error(
                    "Time wheel {}: an operation of the storage has failed",
                    wheel.id(),
                    Errors.withoutMessage(e));
            throw rejection(Reason.STORAGE_TIMEOUT);
        }
    }

    private LeaderRejectedException notLeader(String twId) {
        return new LeaderRejectedException(
                Reason.NOT_LEADER, cluster.leaderOf(twId).orElse(null), null);
    }

    private static LeaderRejectedException rejection(Reason reason) {
        return new LeaderRejectedException(reason, null, null);
    }
}
