// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.storage.InflightEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.StorageUnavailableException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadFactory;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds deliveries that have been interrupted, and makes their messages pending again. Thread-safe.
 */
final class InterruptedDeliveries implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(InterruptedDeliveries.class);
    private static final int BATCH_SIZE = 100;

    /** How long a takeover goes on after a result was unknown. */
    private static final long TAKEOVER_NANOS = Duration.ofSeconds(5).toNanos();

    private final StoragePlugin storage;
    private final TimeWheelRegistry timeWheels;
    private final DueMessages dueMessages;
    private final Schedule schedule;
    private final DelayMeshMetrics metrics;
    private final Clock clock;
    private final ThreadFactory threads;

    /** The time wheels whose check has not ended yet. */
    private final Set<String> checking = ConcurrentHashMap.newKeySet();

    private volatile boolean closed;

    /**
     * What has been done with the deliveries that one search has found.
     *
     * @param unknown how many of them may have been recovered or not
     */
    private record Batch(int found, int recovered, int unknown) {
        /** Without a success, the same deliveries would be found again. */
        boolean isMoreToDo() {
            return found == BATCH_SIZE && recovered > 0;
        }
    }

    InterruptedDeliveries(
            StoragePlugin storage,
            TimeWheelRegistry timeWheels,
            DueMessages dueMessages,
            Schedule schedule,
            DelayMeshMetrics metrics,
            Clock clock,
            ThreadFactory threads) {
        this.storage = storage;
        this.timeWheels = timeWheels;
        this.dueMessages = dueMessages;
        this.schedule = schedule;
        this.metrics = metrics;
        this.clock = clock;
        this.threads = threads;
    }

    /**
     * Begins to recover the deliveries whose lease has expired. Each time wheel has a thread of its
     * own, so that a slow one does not delay the others. Skips those whose last check still runs.
     */
    void checkAll() {
        try {
            for (TimeWheel timeWheel : timeWheels.all()) {
                if (checking.add(timeWheel.id())) {
                    startCheck(timeWheel);
                }
            }
        } catch (RuntimeException | Error e) {
            // Otherwise the timer would never call this again.
            LOG.error("Looking for interrupted deliveries has failed", Failures.withoutMessage(e));
        }
    }

    private void startCheck(TimeWheel timeWheel) {
        try {
            threads.newThread(() -> check(timeWheel)).start();
        } catch (RuntimeException | Error e) {
            checking.remove(timeWheel.id());
            LOG.error(
                    "Time wheel {}: the search for interrupted deliveries could not be started",
                    timeWheel.id(),
                    Failures.withoutMessage(e));
        }
    }

    private void check(TimeWheel timeWheel) {
        String twId = timeWheel.id();
        long epoch = timeWheel.epoch();
        try {
            Batch batch;
            do {
                batch = recover(twId, epoch, 0, () -> false);
            } while (batch.isMoreToDo());
        } catch (StaleEpochException e) {
            fence(twId, epoch);
        } catch (RuntimeException | Error e) {
            if (closed) {
                LOG.debug("Time wheel {}: the check was ended by the stop", twId);
            } else {
                LOG.warn(
                        "Time wheel {}: interrupted deliveries could not be recovered, trying it"
                                + " again",
                        twId,
                        Failures.withoutMessage(e));
            }
        } finally {
            checking.remove(twId);
        }
    }

    private void fence(String twId, long epoch) {
        LOG.info("Time wheel {} has another Leader, epoch {} is over", twId, epoch);
        timeWheels.fence(twId, epoch);
    }

    /**
     * Recovers all deliveries of earlier epochs, because the node that has started them is gone.
     *
     * @throws RuntimeException if not all of them have certainly been recovered. Can be repeated
     */
    void takeOver(String twId, long epoch) {
        long start = System.nanoTime();
        BooleanSupplier isLate = () -> System.nanoTime() - start > TAKEOVER_NANOS;
        Batch batch;
        do {
            try {
                batch = recover(twId, epoch, epoch, isLate);
            } catch (StaleEpochException e) {
                fence(twId, epoch);
                throw e;
            }
            if (batch.unknown() > 0) {
                throw new IllegalStateException(
                        "time wheel " + twId + ": deliveries may not have been recovered");
            }
        } while (batch.isMoreToDo());
    }

    /**
     * Searches once, and recovers what it finds.
     *
     * @param isLate whether to leave out the remaining deliveries, if a result was unknown
     * @throws IllegalStateException if this has been closed
     * @throws StorageUnavailableException if a step was certainly not executed. The next ones would
     *     fail as well
     */
    private Batch recover(String twId, long epoch, long epochBefore, BooleanSupplier isLate) {
        checkOpen();
        List<InflightEntry> found =
                storage.findInterrupted(twId, clock.millis(), epochBefore, BATCH_SIZE);
        int recovered = 0;
        int unknown = 0;
        try {
            for (InflightEntry entry : found) {
                if (unknown > 0 && isLate.getAsBoolean()) {
                    break;
                }
                checkOpen();
                try {
                    if (storage.recover(entry.ref(), entry.attemptId(), epoch)) {
                        recovered++;
                        scheduleNow(entry.ref());
                    }
                } catch (StorageUnavailableException | StaleEpochException e) {
                    throw e;
                } catch (RuntimeException e) {
                    unknown++;
                    LOG.debug(
                            "Message {} may have been recovered or not",
                            entry.ref().messageId(),
                            Failures.withoutMessage(e));
                    // If it was recovered, no search finds it any more.
                    scheduleNow(entry.ref());
                }
            }
        } finally {
            if (recovered > 0) {
                metrics.leaseRecovered(recovered);
                LOG.info("Time wheel {}: recovered {} interrupted deliveries", twId, recovered);
            }
            if (unknown > 0) {
                LOG.warn(
                        "Time wheel {}: {} interrupted deliveries may have been recovered or not",
                        twId,
                        unknown);
            }
        }
        return new Batch(found.size(), recovered, unknown);
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("the delivery is closed");
        }
    }

    /**
     * The former delivery may still be running. Without removing its registration, the message
     * would not be accepted when it is triggered.
     */
    private void scheduleNow(MessageRef ref) {
        dueMessages.forget(ref);
        schedule.add(ref, clock.millis());
    }

    /** Stops the checks. Does not wait for a step that is running. */
    @Override
    public void close() {
        closed = true;
    }
}
