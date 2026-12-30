// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.storage.StoragePlugin;
import java.time.Clock;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/**
 * Finds out from the storage how far the time wheels are that are retiring or being deleted. Each
 * one is examined when it enters a stage, and then once a minute.
 *
 * <p>This happens in the thread that also has to react to failed nodes. So it ends with the first
 * failure, and after a second in all, and continues a second later with the next time wheel: if
 * only a part of the storage does not respond, the other time wheels are not affected.
 *
 * <p>Changes nothing in ETCD. Not thread-safe.
 */
final class Retirement {
    private static final Logger LOG = LoggerFactory.getLogger(Retirement.class);

    static final long INTERVAL = Duration.ofMinutes(1).toNanos();

    /** How long the storage may be used at once, and how long the pause is. */
    static final long LIMIT = Duration.ofSeconds(1).toNanos();

    private enum Stage {
        RETIRING,
        DELETING,
        /** It is not in ETCD any more, but still in the storage. */
        LEFT_OVER
    }

    /**
     * @param unanswered whether the storage has not responded the last time
     */
    private record Entry(Stage stage, long dueAt, boolean unanswered) {}

    /**
     * What has been found out about one time wheel.
     *
     * @param change what to write to ETCD, if anything
     * @param metadata what is known from now on
     */
    record Finding(Optional<Change> change, TermMetadata metadata) {}

    enum Answer {
        OPEN,
        CLOSED,
        /** To be asked again later. */
        UNKNOWN
    }

    private final StoragePlugin storage;
    private final Clock clock;
    private final LongSupplier nanoTime;
    private final Map<String, Entry> entries = new HashMap<>();

    /** Only for the log. */
    private long term;

    /** How long the storage has been used since the last pause or the last {@link #begin}. */
    private long used;

    /** The end of the pause, empty if there is none. */
    private OptionalLong pausedUntil = OptionalLong.empty();

    /**
     * @param nanoTime like {@link System#nanoTime}
     */
    Retirement(StoragePlugin storage, Clock clock, LongSupplier nanoTime) {
        this.storage = storage;
        this.clock = clock;
        this.nanoTime = nanoTime;
    }

    /** Forgets everything, because another term begins. */
    void beginTerm(long next) {
        term = next;
        entries.clear();
        pausedUntil = OptionalLong.empty();
    }

    /** Has to be called first in every step of the Controller. */
    void begin(ClusterState state, TermMetadata metadata) {
        used = 0;
        Map<String, Stage> stages = new HashMap<>();
        state.timeWheels()
                .forEach((twId, known) ->
                        stageOf(twId, known.value(), metadata)
                                .ifPresent(stage -> stages.put(twId, stage)));
        metadata.leftovers(state).forEach(twId -> stages.put(twId, Stage.LEFT_OVER));
        entries.keySet().retainAll(stages.keySet());
        long now = nanoTime.getAsLong();
        stages.forEach((twId, stage) -> {
            Entry entry = entries.get(twId);
            if (entry == null || entry.stage() != stage) {
                entries.put(twId, new Entry(stage, now, false));
            }
        });
    }

    /** Empty if there is nothing to find out: a closed one only has to be deleted. */
    private static Optional<Stage> stageOf(
            String twId, TimeWheelRecord timeWheel, TermMetadata metadata) {
        if (metadata.skipsTimeWheel(twId) || metadata.stored().isClosed(twId)) {
            return Optional.empty();
        }
        return switch (timeWheel.lifecycle()) {
            case CREATING, ACTIVE -> Optional.empty();
            case RETIRING -> Optional.of(Stage.RETIRING);
            case DELETING -> Optional.of(Stage.DELETING);
        };
    }

    private boolean isPaused() {
        if (pausedUntil.isPresent() && nanoTime.getAsLong() - pausedUntil.getAsLong() >= 0) {
            pausedUntil = OptionalLong.empty();
            used = 0;
        }
        return pausedUntil.isPresent();
    }

    private void pause() {
        pausedUntil = OptionalLong.of(nanoTime.getAsLong() + LIMIT);
    }

    /**
     * Examines the next time wheel for which it is time.
     *
     * @param unseen the keys whose current value is not known. Their time wheels have to wait
     * @return empty if there is nothing left to do now
     */
    Optional<Finding> next(ClusterState state, TermMetadata metadata, Set<String> unseen) {
        while (!isPaused()) {
            long now = nanoTime.getAsLong();
            Optional<String> next =
                    entries.entrySet().stream()
                            .filter(entry -> now - entry.getValue().dueAt() >= 0)
                            .filter(entry -> !unseen.contains(EtcdKeys.timeWheel(entry.getKey())))
                            .min(
                                    Comparator.<Map.Entry<String, Entry>>comparingLong(
                                                    entry -> entry.getValue().dueAt() - now)
                                            .thenComparing(
                                                    Map.Entry::getKey, ClusterState.BY_NUMBER))
                            .map(Map.Entry::getKey);
            if (next.isEmpty()) {
                return Optional.empty();
            }
            Optional<Finding> finding = examine(next.get(), state, metadata);
            if (finding.isPresent()) {
                return finding;
            }
        }
        return Optional.empty();
    }

    /** Uses the storage once. In any case, the time wheel is examined again in a minute. */
    private Optional<Finding> examine(String twId, ClusterState state, TermMetadata metadata) {
        Stage stage = entries.get(twId).stage();
        long start = nanoTime.getAsLong();
        boolean answered = false;
        try {
            Optional<Finding> finding =
                    switch (stage) {
                        case RETIRING -> examineRetiring(twId, state, metadata);
                        case DELETING ->
                                storage.currentEpoch(twId) == StoragePlugin.CLOSED_EPOCH
                                        ? Optional.of(closed(twId, metadata))
                                        : Optional.empty();
                        case LEFT_OVER -> {
                            storage.deleteTimeWheel(twId);
                            LOG.info(
                                    "Term {}: time wheel {}: deleted from the storage, reason: it is"
                                            + " closed forever and no longer in ETCD",
                                    term,
                                    twId);
                            yield Optional.of(
                                    new Finding(
                                            Optional.empty(),
                                            metadata.withStored(metadata.stored().without(twId))));
                        }
                    };
            answered = true;
            return finding;
        } catch (RuntimeException e) {
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log(
                            "Time wheel {}: the storage does not respond, while the time wheel is {}",
                            twId,
                            stage,
                            e);
            return Optional.empty();
        } finally {
            long end = nanoTime.getAsLong();
            entries.put(twId, new Entry(stage, end + INTERVAL, !answered));
            used += end - start;
            if (!answered || used > LIMIT) {
                pause();
            }
        }
    }

    private Optional<Finding> examineRetiring(
            String twId, ClusterState state, TermMetadata metadata) {
        if (!TimeWheelCloser.isUnused(storage.stat(twId), clock)) {
            return Optional.empty();
        }
        TimeWheelRecord timeWheel = state.timeWheels().get(twId).value();
        Change change =
                new ChangeBuilder(state, metadata)
                        .put(
                                twId,
                                timeWheel.withLifecycle(TimeWheelLifecycle.DELETING),
                                "deleting, because all of its messages have expired")
                        .build();
        return Optional.of(new Finding(Optional.of(change), metadata));
    }

    private static Finding closed(String twId, TermMetadata metadata) {
        return new Finding(
                Optional.empty(), metadata.withStored(metadata.stored().withClosed(twId)));
    }

    /**
     * Asks whether a time wheel that is being deleted has been closed, which must be known before
     * it gets another Leader. After a failure, it is only asked again when it is examined anyway:
     * the others must get their turn.
     */
    Answer ask(String twId) {
        Entry entry = entries.get(twId);
        if (isPaused() || (entry != null && entry.unanswered())) {
            return Answer.UNKNOWN;
        }
        long start = nanoTime.getAsLong();
        boolean answered = false;
        try {
            boolean closed = storage.currentEpoch(twId) == StoragePlugin.CLOSED_EPOCH;
            answered = true;
            return closed ? Answer.CLOSED : Answer.OPEN;
        } catch (RuntimeException e) {
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log("Time wheel {}: it gets no Leader while it may be closed", twId, e);
            entries.put(twId, new Entry(Stage.DELETING, start + INTERVAL, true));
            return Answer.UNKNOWN;
        } finally {
            used += nanoTime.getAsLong() - start;
            if (!answered || used > LIMIT) {
                pause();
            }
        }
    }

    /**
     * Returns how many nanoseconds are left until there is something to do.
     *
     * @param unseen see {@link #next}. Another step follows anyway when they become known
     */
    OptionalLong untilNextDeadline(Set<String> unseen) {
        long now = nanoTime.getAsLong();
        if (pausedUntil.isPresent()) {
            return OptionalLong.of(Math.max(0, pausedUntil.getAsLong() - now));
        }
        return entries.entrySet().stream()
                .filter(entry -> !unseen.contains(EtcdKeys.timeWheel(entry.getKey())))
                .mapToLong(entry -> Math.max(0, entry.getValue().dueAt() - now))
                .min();
    }
}
