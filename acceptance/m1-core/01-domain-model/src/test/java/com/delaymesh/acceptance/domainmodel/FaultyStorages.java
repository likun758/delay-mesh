// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.ClaimedMessage;
import com.delaymesh.spi.storage.ClusterMeta;
import com.delaymesh.spi.storage.CreateCommand;
import com.delaymesh.spi.storage.CreateResult;
import com.delaymesh.spi.storage.DeliveryLease;
import com.delaymesh.spi.storage.DeliveryOutcome;
import com.delaymesh.spi.storage.IdempotencyRecord;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** Storages with one mistake each, in a scenario that the storage contract has to cover. */
final class FaultyStorages {

    private FaultyStorages() {}

    static Map<String, Supplier<StoragePlugin>> all() {
        Map<String, Supplier<StoragePlugin>> all = new LinkedHashMap<>();
        all.put("a message can be claimed twice", ClaimsTwice::new);
        all.put("concurrent callers claim the same message", ClaimsWithRace::new);
        all.put("cancel and claim can both succeed", CancelsWithRace::new);
        all.put("the epoch is not checked", IgnoresEpoch::new);
        all.put("a rejected call still changes the message", ChangesBeforeRejecting::new);
        all.put("complete checks the epoch", ChecksEpochOfResults::new);
        all.put("complete ignores the attempt", IgnoresAttempt::new);
        all.put("recover increases retry_count", CountsRecoveryAsRetry::new);
        all.put("recover needs the lease to be over for a while", RecoversTooLate::new);
        all.put("recover ignores the lease", RecoversTooEarly::new);
        all.put("redeliver keeps retry_count", KeepsRetriesWhenRedelivering::new);
        all.put("success clears last_error", ClearsLastError::new);
        all.put("an ID conflict is reported as a duplicate", MissesIdConflicts::new);
        all.put("reserve returns the record of the caller", ReturnsOwnRecord::new);
        all.put("replace does not compare", ReplacesAlways::new);
        all.put("a cancelled idempotent message expires early", ExpiresEarly::new);
        all.put("messages do not expire", NeverExpires::new);
        all.put("recount does not correct", DoesNotRecount::new);
        all.put("a closed time wheel accepts messages", ReopensClosed::new);
        all.put("an unknown time wheel is not reported as closed", MisreportsUnknown::new);
        all.put("saveTimeWheel overwrites the hash tag", OverwritesHashTag::new);
        all.put("the next number can become smaller", LowersNextNumber::new);
        return all;
    }

    private static MessageState with(MessageState s, int retryCount, String lastError) {
        return new MessageState(
                s.ref(),
                s.status(),
                s.sinkType(),
                s.destination(),
                s.businessTag(),
                s.createdAt(),
                s.deliverAt(),
                s.nextAttemptAt(),
                s.deliveredAt(),
                retryCount,
                lastError,
                s.attempt(),
                s.attemptId(),
                s.attemptEpoch(),
                s.leaseUntil(),
                s.idempotencyHash(),
                s.traceParent());
    }

    private static final class ClaimsTwice extends DelegatingStorage {
        private final Map<MessageRef, ClaimedMessage> claimed = new ConcurrentHashMap<>();

        @Override
        public Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch) {
            Optional<ClaimedMessage> result = super.claim(ref, lease, epoch);
            result.ifPresent(message -> claimed.put(ref, message));
            boolean delivering =
                    findState(ref).filter(s -> s.status() == MessageStatus.DELIVERING).isPresent();
            return delivering ? Optional.ofNullable(claimed.get(ref)) : result;
        }
    }

    private static final class ClaimsWithRace extends DelegatingStorage {
        private final Map<MessageRef, ClaimedMessage> claimed = new ConcurrentHashMap<>();

        @Override
        public Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch) {
            boolean pending =
                    findState(ref).filter(s -> s.status() == MessageStatus.PENDING).isPresent();
            Thread.yield();
            Optional<ClaimedMessage> result = super.claim(ref, lease, epoch);
            result.ifPresent(message -> claimed.put(ref, message));
            return pending ? Optional.ofNullable(claimed.get(ref)) : result;
        }
    }

    private static final class CancelsWithRace extends DelegatingStorage {
        @Override
        public CancelResult cancel(MessageRef ref, long epoch) {
            Optional<MessageState> before = findState(ref);
            Thread.yield();
            CancelResult result = super.cancel(ref, epoch);
            return before.filter(s -> s.status() == MessageStatus.PENDING).isPresent()
                    ? new CancelResult(CancelResult.Type.CANCELLED, before.get())
                    : result;
        }
    }

    private static final class IgnoresEpoch extends DelegatingStorage {
        private long epoch(String twId, long epoch) {
            long current = currentEpoch(twId);
            return current == CLOSED_EPOCH ? epoch : Math.max(epoch, current);
        }

        @Override
        public CreateResult create(CreateCommand command, long epoch) {
            return super.create(command, epoch(command.ref().twId(), epoch));
        }

        @Override
        public CancelResult cancel(MessageRef ref, long epoch) {
            return super.cancel(ref, epoch(ref.twId(), epoch));
        }

        @Override
        public Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch) {
            return super.claim(ref, lease, epoch(ref.twId(), epoch));
        }

        @Override
        public boolean recover(MessageRef ref, String attemptId, long epoch) {
            return super.recover(ref, attemptId, epoch(ref.twId(), epoch));
        }

        @Override
        public RedeliverResult redeliver(MessageRef ref, long epoch) {
            return super.redeliver(ref, epoch(ref.twId(), epoch));
        }
    }

    private static final class ChangesBeforeRejecting extends DelegatingStorage {
        @Override
        public CancelResult cancel(MessageRef ref, long epoch) {
            try {
                return super.cancel(ref, epoch);
            } catch (StaleEpochException e) {
                if (!e.isClosed()) {
                    super.cancel(ref, currentEpoch(ref.twId()));
                }
                throw e;
            }
        }
    }

    private static final class ChecksEpochOfResults extends DelegatingStorage {
        @Override
        public boolean complete(DeliveryOutcome outcome) {
            long current = currentEpoch(outcome.ref().twId());
            boolean former =
                    findState(outcome.ref())
                            .filter(s -> s.attemptEpoch() != null && s.attemptEpoch() < current)
                            .isPresent();
            return !former && super.complete(outcome);
        }
    }

    private static final class IgnoresAttempt extends DelegatingStorage {
        @Override
        public boolean complete(DeliveryOutcome o) {
            String attemptId =
                    findState(o.ref()).map(MessageState::attemptId).orElse(o.attemptId());
            return super.complete(
                    new DeliveryOutcome(
                            o.ref(),
                            attemptId,
                            o.target(),
                            o.startedAt(),
                            o.finishedAt(),
                            o.nextAttemptAt(),
                            o.errorCode(),
                            o.errorSummary()));
        }
    }

    private static final class CountsRecoveryAsRetry extends DelegatingStorage {
        private final Map<MessageRef, Integer> recovered = new ConcurrentHashMap<>();

        @Override
        public boolean recover(MessageRef ref, String attemptId, long epoch) {
            boolean result = super.recover(ref, attemptId, epoch);
            if (result) {
                recovered.merge(ref, 1, Integer::sum);
            }
            return result;
        }

        @Override
        public Optional<MessageState> findState(MessageRef ref) {
            int more = recovered.getOrDefault(ref, 0);
            return super.findState(ref).map(s -> with(s, s.retryCount() + more, s.lastError()));
        }
    }

    private static final class RecoversTooLate extends DelegatingStorage {
        @Override
        public boolean recover(MessageRef ref, String attemptId, long epoch) {
            boolean atTheEnd =
                    findState(ref)
                            .filter(s -> s.leaseUntil() != null && s.attemptEpoch() == epoch)
                            .filter(s -> s.leaseUntil() == context.clock().millis())
                            .isPresent();
            return !atTheEnd && super.recover(ref, attemptId, epoch);
        }
    }

    private static final class RecoversTooEarly extends DelegatingStorage {
        @Override
        public boolean recover(MessageRef ref, String attemptId, long epoch) {
            return super.recover(ref, attemptId, epoch)
                    || findState(ref)
                            .filter(s -> attemptId.equals(s.attemptId()))
                            .filter(s -> s.status() == MessageStatus.DELIVERING)
                            .isPresent();
        }
    }

    private static final class KeepsRetriesWhenRedelivering extends DelegatingStorage {
        private final Map<MessageRef, Integer> kept = new ConcurrentHashMap<>();

        @Override
        public RedeliverResult redeliver(MessageRef ref, long epoch) {
            int before = findState(ref).map(MessageState::retryCount).orElse(0);
            RedeliverResult result = super.redeliver(ref, epoch);
            if (result.type() == RedeliverResult.Type.REDELIVERED) {
                kept.put(ref, before);
                return new RedeliverResult(result.type(), findState(ref).orElseThrow());
            }
            return result;
        }

        @Override
        public Optional<MessageState> findState(MessageRef ref) {
            int more = kept.getOrDefault(ref, 0);
            return super.findState(ref).map(s -> with(s, s.retryCount() + more, s.lastError()));
        }
    }

    private static final class ClearsLastError extends DelegatingStorage {
        @Override
        public Optional<MessageState> findState(MessageRef ref) {
            return super.findState(ref)
                    .map(s ->
                            s.status() == MessageStatus.DELIVERED
                                    ? with(s, s.retryCount(), null)
                                    : s);
        }
    }

    private static final class MissesIdConflicts extends DelegatingStorage {
        @Override
        public CreateResult create(CreateCommand command, long epoch) {
            CreateResult result = super.create(command, epoch);
            return result.type() == CreateResult.Type.ID_CONFLICT
                    ? new CreateResult(
                            CreateResult.Type.DUPLICATE, findState(command.ref()).orElseThrow())
                    : result;
        }
    }

    private static final class ReturnsOwnRecord extends DelegatingStorage {
        @Override
        public IdempotencyRecord reserve(IdempotencyRecord record) {
            super.reserve(record);
            return record;
        }
    }

    private static final class ReplacesAlways extends DelegatingStorage {
        @Override
        public boolean replace(IdempotencyRecord expected, IdempotencyRecord updated) {
            return super.replace(findIdempotency(expected.keyHash()).orElse(expected), updated);
        }
    }

    private static final class ExpiresEarly extends DelegatingStorage {
        private final Map<MessageRef, Long> cancelledAt = new ConcurrentHashMap<>();

        @Override
        public CancelResult cancel(MessageRef ref, long epoch) {
            CancelResult result = super.cancel(ref, epoch);
            if (result.type() == CancelResult.Type.CANCELLED) {
                cancelledAt.put(ref, context.clock().millis());
            }
            return result;
        }

        @Override
        public Optional<MessageState> findState(MessageRef ref) {
            long retention =
                    Long.parseLong(context.config().getOrDefault("status-retention", "604800000"));
            Long since = cancelledAt.get(ref);
            return since != null && context.clock().millis() > since + retention
                    ? Optional.empty()
                    : super.findState(ref);
        }
    }

    private static final class NeverExpires extends DelegatingStorage {
        private final Map<MessageRef, MessageState> seen = new ConcurrentHashMap<>();

        @Override
        public Optional<MessageState> findState(MessageRef ref) {
            Optional<MessageState> state = super.findState(ref);
            state.ifPresent(s -> seen.put(ref, s));
            return state.isPresent() ? state : Optional.ofNullable(seen.get(ref));
        }
    }

    private static final class DoesNotRecount extends DelegatingStorage {
        private long created;

        @Override
        public synchronized CreateResult create(CreateCommand command, long epoch) {
            CreateResult result = super.create(command, epoch);
            if (result.type() == CreateResult.Type.CREATED) {
                created++;
            }
            return result;
        }

        @Override
        public synchronized long recount(String twId, long epoch) {
            super.recount(twId, epoch);
            return created;
        }
    }

    private static final class ReopensClosed extends DelegatingStorage {
        private final Map<String, Long> before = new ConcurrentHashMap<>();

        @Override
        public void takeOver(String twId, long epoch) {
            if (epoch == CLOSED_EPOCH) {
                before.put(twId, currentEpoch(twId));
            } else {
                super.takeOver(twId, epoch);
            }
        }
    }

    private static final class MisreportsUnknown extends DelegatingStorage {
        @Override
        public CreateResult create(CreateCommand command, long epoch) {
            String twId = command.ref().twId();
            List<String> known = loadMeta().timeWheels().stream().map(TimeWheelMeta::twId).toList();
            if (!known.contains(twId)) {
                throw new StaleEpochException(twId, epoch, epoch + 1);
            }
            return super.create(command, epoch);
        }
    }

    private static final class OverwritesHashTag extends DelegatingStorage {
        private final Map<String, String> tags = new ConcurrentHashMap<>();

        @Override
        public void saveTimeWheel(TimeWheelMeta meta, long nextTwId) {
            super.saveTimeWheel(meta, nextTwId);
            tags.put(meta.twId(), meta.hashTag());
        }

        @Override
        public ClusterMeta loadMeta() {
            ClusterMeta meta = super.loadMeta();
            return new ClusterMeta(
                    meta.timeWheels().stream()
                            .map(m -> new TimeWheelMeta(m.twId(), tags.get(m.twId())))
                            .toList(),
                    meta.nextTwId());
        }
    }

    private static final class LowersNextNumber extends DelegatingStorage {
        private long next = 1;

        @Override
        public void saveTimeWheel(TimeWheelMeta meta, long nextTwId) {
            super.saveTimeWheel(meta, nextTwId);
            next = nextTwId;
        }

        @Override
        public ClusterMeta loadMeta() {
            return new ClusterMeta(super.loadMeta().timeWheels(), next);
        }
    }
}
