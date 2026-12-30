// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.testsupport;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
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
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageQueries.Position;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.RedeliverResult;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageTimeoutException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.spi.storage.TimeRange;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Keeps messages in memory with the complete behavior of a {@link StoragePlugin}, and can simulate
 * failures. The data is lost with the object.
 *
 * <p>One lock protects all data, which makes every operation atomic. Counts are not stored but
 * derived from the messages, so they are always exact.
 */
public final class InMemoryStoragePlugin implements StoragePlugin {
    private static final long UNFINISHED_RETENTION = Duration.ofDays(7).toMillis();
    private static final long HOUR = Duration.ofHours(1).toMillis();
    private static final long STATE_AFTER_IDEMPOTENCY = HOUR;
    private static final int MAX_ATTEMPT_RECORDS = 20;

    private final MessageQueries queries = new Queries();

    /** Protects all fields below. */
    private final Object lock = new Object();

    private final Map<Operation, PlannedFault> faults = new EnumMap<>(Operation.class);
    private final Map<String, TimeWheelMeta> metas = new HashMap<>();
    private final Map<String, IdempotencyRecord> idempotencyRecords = new HashMap<>();

    /** Not deleted together with the metadata, so that a closed time wheel stays closed. */
    private final Map<String, Wheel> wheels = new HashMap<>();

    private long nextTwId = 1;
    private Clock clock;
    private long retention;

    public InMemoryStoragePlugin() {}

    /**
     * Makes the next {@code times} calls of an operation fail. It replaces an earlier setting for
     * the same operation, and 0 removes it.
     */
    public void failNext(Operation operation, Fault fault, int times) {
        if (times < 0) {
            throw new IllegalArgumentException("times must not be negative");
        }
        synchronized (lock) {
            faults.put(operation, new PlannedFault(fault, times));
        }
    }

    /**
     * Every method of {@link StoragePlugin} except {@code type}, {@code init}, {@code queries} and
     * {@code close}.
     */
    public enum Operation {
        CREATE,
        FIND_STATE,
        CANCEL,
        RESERVE,
        FIND_IDEMPOTENCY,
        REPLACE,
        CLAIM,
        COMPLETE,
        RECOVER,
        REDELIVER,
        TAKE_OVER,
        CURRENT_EPOCH,
        SCAN_PENDING,
        FIND_INTERRUPTED,
        STAT,
        RECOUNT,
        LOAD_META,
        SAVE_TIME_WHEEL,
        DELETE_TIME_WHEEL
    }

    /** A failure to simulate. */
    public enum Fault {
        /** Not executed, throws {@link StorageUnavailableException}. */
        UNAVAILABLE,
        /** Not executed, throws {@link StorageTimeoutException}. */
        TIMEOUT_NOT_APPLIED,
        /** Executed, but throws {@link StorageTimeoutException} nevertheless. */
        TIMEOUT_APPLIED
    }

    private record PlannedFault(Fault fault, int times) {}

    @Override
    public String type() {
        return "memory";
    }

    @Override
    public void init(PluginContext context) {
        long configured =
                Long.parseLong(context.config().getOrDefault("status-retention", "604800000"));
        if (configured <= 0) {
            throw new IllegalArgumentException("status-retention must be positive");
        }
        synchronized (lock) {
            retention = configured;
            clock = context.clock();
        }
    }

    @Override
    public CreateResult create(CreateCommand command, long epoch) {
        return execute(
                Operation.CREATE,
                () -> {
                    Wheel wheel = wheelForWrite(command.ref().twId(), epoch);
                    Optional<Message> existing = find(command.ref());
                    if (existing.isEmpty()) {
                        if (command.deliverAt() + UNFINISHED_RETENTION <= clock.millis()) {
                            throw new IllegalArgumentException("would have expired already");
                        }
                        Message message = new Message(command);
                        wheel.messages.put(command.ref(), message);
                        return new CreateResult(CreateResult.Type.CREATED, message.state());
                    }
                    String hash = command.idempotencyHash();
                    return hash != null && hash.equals(existing.get().content.idempotencyHash())
                            ? new CreateResult(CreateResult.Type.DUPLICATE, existing.get().state())
                            : new CreateResult(CreateResult.Type.ID_CONFLICT, null);
                });
    }

    @Override
    public Optional<MessageState> findState(MessageRef ref) {
        return execute(Operation.FIND_STATE, () -> find(ref).map(Message::state));
    }

    @Override
    public CancelResult cancel(MessageRef ref, long epoch) {
        return execute(
                Operation.CANCEL,
                () -> {
                    wheelForWrite(ref.twId(), epoch);
                    Message message = find(ref).orElse(null);
                    if (message == null) {
                        return new CancelResult(CancelResult.Type.NOT_FOUND, null);
                    }
                    if (message.status != MessageStatus.PENDING) {
                        return new CancelResult(CancelResult.Type.STATE_CONFLICT, message.state());
                    }
                    message.finish(MessageStatus.CANCELLED);
                    return new CancelResult(CancelResult.Type.CANCELLED, message.state());
                });
    }

    @Override
    public IdempotencyRecord reserve(IdempotencyRecord record) {
        return execute(
                Operation.RESERVE,
                () ->
                        findRecord(record.keyHash())
                                .orElseGet(() -> {
                                    idempotencyRecords.put(record.keyHash(), record);
                                    return record;
                                }));
    }

    @Override
    public Optional<IdempotencyRecord> findIdempotency(String keyHash) {
        return execute(Operation.FIND_IDEMPOTENCY, () -> findRecord(keyHash));
    }

    @Override
    public boolean replace(IdempotencyRecord expected, IdempotencyRecord updated) {
        return execute(
                Operation.REPLACE,
                () -> {
                    boolean matches =
                            findRecord(expected.keyHash()).filter(expected::equals).isPresent();
                    if (matches) {
                        idempotencyRecords.put(expected.keyHash(), updated);
                    }
                    return matches;
                });
    }

    @Override
    public Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch) {
        return execute(
                Operation.CLAIM,
                () -> {
                    wheelForWrite(ref.twId(), epoch);
                    Optional<Message> pending =
                            find(ref).filter(m -> m.status == MessageStatus.PENDING);
                    return pending.map(message -> {
                        message.claim(lease, epoch);
                        return new ClaimedMessage(
                                message.state(),
                                message.content.sinkConfig(),
                                message.content.payload());
                    });
                });
    }

    @Override
    public boolean complete(DeliveryOutcome outcome) {
        return execute(
                Operation.COMPLETE,
                () -> {
                    Optional<Message> message = findDelivery(outcome.ref(), outcome.attemptId());
                    message.ifPresent(m -> m.complete(outcome));
                    return message.isPresent();
                });
    }

    @Override
    public boolean recover(MessageRef ref, String attemptId, long epoch) {
        return execute(
                Operation.RECOVER,
                () -> {
                    wheelForWrite(ref.twId(), epoch);
                    Optional<Message> message =
                            findDelivery(ref, attemptId)
                                    .filter(m -> m.isInterrupted(clock.millis(), epoch));
                    message.ifPresent(m -> m.recover(clock.millis()));
                    return message.isPresent();
                });
    }

    @Override
    public RedeliverResult redeliver(MessageRef ref, long epoch) {
        return execute(
                Operation.REDELIVER,
                () -> {
                    wheelForWrite(ref.twId(), epoch);
                    Message message = find(ref).orElse(null);
                    if (message == null) {
                        return new RedeliverResult(RedeliverResult.Type.NOT_FOUND, null);
                    }
                    if (message.status != MessageStatus.FAILED) {
                        return new RedeliverResult(
                                RedeliverResult.Type.STATE_CONFLICT, message.state());
                    }
                    message.retryCount = 0;
                    message.schedule(clock.millis());
                    return new RedeliverResult(RedeliverResult.Type.REDELIVERED, message.state());
                });
    }

    @Override
    public void takeOver(String twId, long epoch) {
        execute(Operation.TAKE_OVER, () -> wheelForWrite(twId, epoch));
    }

    @Override
    public long currentEpoch(String twId) {
        return execute(
                Operation.CURRENT_EPOCH,
                () -> metas.containsKey(twId) ? wheels.get(twId).epoch : 0);
    }

    @Override
    public void scanPending(String twId, TimeRange range, Consumer<ScheduleEntry> consumer) {
        executeUnlocked(
                Operation.SCAN_PENDING,
                () -> {
                    List<ScheduleEntry> entries;
                    synchronized (lock) {
                        entries =
                                messages(twId, MessageStatus.PENDING)
                                        .filter(m -> m.nextAttemptAt >= range.fromInclusive())
                                        .filter(m -> m.nextAttemptAt < range.toExclusive())
                                        .sorted(Comparator.comparingLong(m -> m.nextAttemptAt))
                                        .map(Message::scheduleEntry)
                                        .toList();
                    }
                    // Without the lock, because the consumer is code of the caller.
                    entries.forEach(consumer);
                    return null;
                });
    }

    @Override
    public List<InflightEntry> findInterrupted(String twId, long now, long epochBefore, int limit) {
        return execute(
                Operation.FIND_INTERRUPTED,
                () ->
                        messages(twId, MessageStatus.DELIVERING)
                                .filter(m -> m.isInterrupted(now, epochBefore))
                                .limit(limit)
                                .map(Message::inflightEntry)
                                .toList());
    }

    @Override
    public TimeWheelStat stat(String twId) {
        return execute(
                Operation.STAT,
                () ->
                        new TimeWheelStat(
                                messages(twId, MessageStatus.PENDING).count(),
                                messages(twId, MessageStatus.DELIVERING).count(),
                                messages(twId).mapToLong(Message::expiresAt).max().orElse(0)));
    }

    @Override
    public long recount(String twId, long epoch) {
        return execute(
                Operation.RECOUNT,
                () -> {
                    wheelForWrite(twId, epoch);
                    return messages(twId, MessageStatus.PENDING).count();
                });
    }

    @Override
    public ClusterMeta loadMeta() {
        return execute(
                Operation.LOAD_META,
                () -> new ClusterMeta(new ArrayList<>(metas.values()), nextTwId));
    }

    @Override
    public void saveTimeWheel(TimeWheelMeta meta, long nextTwId) {
        execute(
                Operation.SAVE_TIME_WHEEL,
                () -> {
                    metas.putIfAbsent(meta.twId(), meta);
                    wheels.putIfAbsent(meta.twId(), new Wheel());
                    this.nextTwId = Math.max(this.nextTwId, nextTwId);
                    return null;
                });
    }

    @Override
    public void deleteTimeWheel(String twId) {
        execute(Operation.DELETE_TIME_WHEEL, () -> metas.remove(twId));
    }

    @Override
    public Optional<MessageQueries> queries() {
        return Optional.of(queries);
    }

    @Override
    public void close() {}

    private <T> T execute(Operation operation, Supplier<T> action) {
        return executeUnlocked(
                operation,
                () -> {
                    synchronized (lock) {
                        return action.get();
                    }
                });
    }

    private <T> T executeUnlocked(Operation operation, Supplier<T> action) {
        return switch (nextFault(operation)) {
            case null -> action.get();
            case UNAVAILABLE ->
                    throw new StorageUnavailableException("simulated: " + operation, null);
            case TIMEOUT_NOT_APPLIED ->
                    throw new StorageTimeoutException("simulated: " + operation, null);
            case TIMEOUT_APPLIED -> {
                StorageException rejection = null;
                try {
                    action.get();
                } catch (StorageException e) {
                    rejection = e; // The answer is lost, no matter what it was.
                }
                throw new StorageTimeoutException("simulated: " + operation, rejection);
            }
        };
    }

    /** Uses up one of the planned failures. Returns null if there is none. */
    private Fault nextFault(Operation operation) {
        synchronized (lock) {
            PlannedFault planned = faults.get(operation);
            if (planned == null || planned.times == 0) {
                return null;
            }
            faults.put(operation, new PlannedFault(planned.fault, planned.times - 1));
            return planned.fault;
        }
    }

    // The methods below are only called with the lock.

    /** Checks the epoch and remembers it if it is newer. */
    private Wheel wheelForWrite(String twId, long epoch) {
        if (!metas.containsKey(twId)) {
            throw new StaleEpochException(twId, epoch, CLOSED_EPOCH);
        }
        Wheel wheel = wheels.get(twId);
        if (epoch < wheel.epoch) {
            throw new StaleEpochException(twId, epoch, wheel.epoch);
        }
        wheel.epoch = epoch;
        return wheel;
    }

    private Optional<Message> find(MessageRef ref) {
        return metas.containsKey(ref.twId())
                ? Optional.ofNullable(wheels.get(ref.twId()).messages.get(ref))
                        .filter(m -> !isExpired(m.expiresAt()))
                : Optional.empty();
    }

    private Optional<Message> findDelivery(MessageRef ref, String attemptId) {
        return find(ref)
                .filter(m -> m.status == MessageStatus.DELIVERING)
                .filter(m -> m.lease.attemptId().equals(attemptId));
    }

    private Stream<Message> messages(String twId) {
        return metas.containsKey(twId)
                ? wheels.get(twId).messages.values().stream().filter(m -> !isExpired(m.expiresAt()))
                : Stream.empty();
    }

    private Stream<Message> messages(String twId, MessageStatus status) {
        return messages(twId).filter(m -> m.status == status);
    }

    private Optional<IdempotencyRecord> findRecord(String keyHash) {
        return Optional.ofNullable(idempotencyRecords.get(keyHash))
                .filter(r -> !isExpired(r.deliverAt() + retention));
    }

    private boolean isExpired(long expiresAt) {
        return clock.millis() > expiresAt;
    }

    /** These cannot be made to fail. */
    private final class Queries implements MessageQueries {
        /** By time and then by ID, the latest first. */
        private static final Comparator<Position> ORDER =
                Comparator.comparingLong(Position::deliverAt)
                        .thenComparing(Position::messageId)
                        .reversed();

        private record HourOfMessage(String messageId, long hour) {}

        /** Protected by the lock of the plugin, like {@link #index}. */
        private final Set<HourOfMessage> indexed = new HashSet<>();

        private final NavigableSet<Position> index = new TreeSet<>(ORDER);

        @Override
        public void index(List<IndexEntry> entries) {
            synchronized (lock) {
                for (IndexEntry entry : entries) {
                    long hour = Math.floorDiv(entry.deliverAt(), HOUR);
                    if (indexed.add(new HourOfMessage(entry.messageId(), hour))) {
                        index.add(new Position(entry.deliverAt(), entry.messageId()));
                    }
                }
            }
        }

        @Override
        public MessagePage list(MessageQuery query) {
            synchronized (lock) {
                List<MessageState> items = new ArrayList<>();
                int scanned = 0;
                for (Position candidate : candidates(query)) {
                    if (candidate.deliverAt() < query.from()) {
                        break;
                    }
                    find(MessageRef.parse(candidate.messageId()))
                            .map(Message::state)
                            .filter(state -> state.deliverAt() == candidate.deliverAt())
                            .filter(state -> matches(query, state))
                            .ifPresent(items::add);
                    scanned++;
                    if (items.size() == query.limit() || scanned == query.maxScanned()) {
                        return new MessagePage(items, candidate);
                    }
                }
                return new MessagePage(items, null);
            }
        }

        private NavigableSet<Position> candidates(MessageQuery query) {
            NavigableSet<Position> all = index;
            if (query.status() == MessageStatus.FAILED) {
                all = new TreeSet<>(ORDER);
                for (String twId : metas.keySet()) {
                    messages(twId, MessageStatus.FAILED).map(Message::position).forEach(all::add);
                }
            }
            // An empty ID comes after all others with the same time, so none of them belongs to it.
            NavigableSet<Position> inRange = all.tailSet(new Position(query.to(), ""), false);
            return query.before() == null || query.before().deliverAt() >= query.to()
                    ? inRange
                    : inRange.tailSet(query.before(), false);
        }

        private boolean matches(MessageQuery query, MessageState state) {
            return (query.status() == null || query.status() == state.status())
                    && (query.sinkType() == null || query.sinkType().equals(state.sinkType()))
                    && (query.businessTag() == null
                            || query.businessTag().equals(state.businessTag()));
        }

        @Override
        public List<AttemptRecord> attempts(MessageRef ref) {
            synchronized (lock) {
                return find(ref).map(message -> List.copyOf(message.attempts)).orElse(List.of());
            }
        }
    }

    private static final class Wheel {
        private final Map<MessageRef, Message> messages = new HashMap<>();
        private long epoch;
    }

    /** A message, whose content never changes. */
    private final class Message {
        private final CreateCommand content;
        private MessageStatus status = MessageStatus.PENDING;
        private long nextAttemptAt;
        private Long deliveredAt;
        private long finishedAt;
        private int retryCount;
        private String lastError;
        private int attempt;

        /** The finished deliveries, the newest first. */
        private final Deque<AttemptRecord> attempts = new ArrayDeque<>();

        // Only set while the message is being delivered.
        private DeliveryLease lease;
        private Long attemptEpoch;

        private Message(CreateCommand content) {
            this.content = content;
            nextAttemptAt = content.deliverAt();
        }

        private void claim(DeliveryLease lease, long epoch) {
            status = MessageStatus.DELIVERING;
            attempt++;
            this.lease = lease;
            attemptEpoch = epoch;
        }

        private void recover(long now) {
            addAttempt(null, now, "interrupted", null, null);
            schedule(now);
        }

        private void addAttempt(
                Long startedAt,
                long finishedAt,
                String result,
                String errorCode,
                String errorSummary) {
            attempts.addFirst(
                    new AttemptRecord(
                            attempt, startedAt, finishedAt, result, errorCode, errorSummary));
            if (attempts.size() > MAX_ATTEMPT_RECORDS) {
                attempts.removeLast();
            }
        }

        private void complete(DeliveryOutcome outcome) {
            addAttempt(
                    outcome.startedAt(),
                    outcome.finishedAt(),
                    switch (outcome.target()) {
                        case DELIVERED -> "success";
                        case PENDING -> "retry";
                        default -> outcome.target().value();
                    },
                    outcome.errorCode(),
                    outcome.errorSummary());
            if (outcome.errorCode() != null) {
                lastError =
                        outcome.errorSummary() == null
                                ? outcome.errorCode()
                                : outcome.errorCode() + ": " + outcome.errorSummary();
            }
            if (outcome.target() == MessageStatus.PENDING) {
                retryCount++;
                schedule(outcome.nextAttemptAt());
            } else {
                if (outcome.target() == MessageStatus.DELIVERED) {
                    deliveredAt = outcome.finishedAt();
                }
                finish(outcome.target());
            }
        }

        private void schedule(long time) {
            leave(MessageStatus.PENDING);
            nextAttemptAt = time;
        }

        private void finish(MessageStatus target) {
            leave(target);
            finishedAt = clock.millis();
        }

        private void leave(MessageStatus target) {
            status = target;
            lease = null;
            attemptEpoch = null;
        }

        private boolean isInterrupted(long now, long epochBefore) {
            return lease.leaseUntil() <= now || attemptEpoch < epochBefore;
        }

        private long expiresAt() {
            long expiresAt =
                    status.isTerminal()
                            ? finishedAt + retention
                            : nextAttemptAt + UNFINISHED_RETENTION;
            // Otherwise a repeated request would create the message again.
            return content.idempotencyHash() == null
                    ? expiresAt
                    : Math.max(
                            expiresAt, content.deliverAt() + retention + STATE_AFTER_IDEMPOTENCY);
        }

        private Position position() {
            return new Position(content.deliverAt(), content.ref().messageId());
        }

        private ScheduleEntry scheduleEntry() {
            return new ScheduleEntry(content.ref().messageId(), nextAttemptAt);
        }

        private InflightEntry inflightEntry() {
            return new InflightEntry(
                    content.ref(), lease.attemptId(), attemptEpoch, lease.leaseUntil());
        }

        private MessageState state() {
            return new MessageState(
                    content.ref(),
                    status,
                    content.sinkType(),
                    content.destination(),
                    content.businessTag(),
                    content.createdAt(),
                    content.deliverAt(),
                    nextAttemptAt,
                    deliveredAt,
                    retryCount,
                    lastError,
                    attempt,
                    lease == null ? null : lease.attemptId(),
                    attemptEpoch,
                    lease == null ? null : lease.leaseUntil(),
                    content.idempotencyHash(),
                    content.traceParent());
        }
    }
}
