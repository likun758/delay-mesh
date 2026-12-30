// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageException;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.timewheel.JobRunner.Job;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A time wheel in the epoch in which this node is its Leader.
 *
 * <p>The timer thread triggers messages, moves the horizon and requests the background jobs. Only
 * those use the storage, in the threads of the pool.
 */
final class LeaderTimeWheel implements TimeWheel {
    private static final Logger log = LoggerFactory.getLogger(LeaderTimeWheel.class);

    private static final Duration SECOND = Duration.ofSeconds(1);
    private static final Duration MINUTE = Duration.ofMinutes(1);
    private static final Duration LOAD_RETRY_DELAY = Duration.ofSeconds(5);

    /** The time wheels load the next hour at different times in the first 10 minutes of an hour. */
    private static final int LOAD_OFFSET_SECONDS = 600;

    private final String id;
    private final long epoch;
    private final Environment environment;
    private final TimerBackend timers;
    private final Runnable onStaleEpoch;
    private final long loadOffsetMillis;
    private final Registrations registrations;
    private final PendingCount pending;
    private final Loader loader;
    private final Reconciler reconciler;
    private final JobRunner jobs;
    private final List<DelayMeshMetrics.Registration> gauges;

    /**
     * Messages due from here on are not accepted, but loaded later. Never moves back. After the
     * construction, only the timer thread changes it.
     */
    private volatile long horizon;

    /** Whether the last {@link Job#STAT} failed. Only used by the jobs, which never overlap. */
    private boolean statFailing;

    /** For {@link Job#LOAD}. As above. */
    private final FailureLimit loadFailures = new FailureLimit();

    /**
     * What all time wheels of a node share.
     *
     * @param nodeEntries returns the number of messages in memory, of all time wheels
     */
    record Environment(
            StoragePlugin storage,
            DueMessageHandler handler,
            DelayMeshMetrics metrics,
            Clock clock,
            TimeWheelConfig config,
            Executor workers,
            LongSupplier nodeEntries) {}

    /**
     * Creates a time wheel that already accepts messages. Its gauges are registered until {@link
     * #stop}.
     *
     * @param acquiredAt when the takeover began, in Unix milliseconds
     * @param onStaleEpoch called when the storage has rejected the epoch
     */
    LeaderTimeWheel(
            String id,
            long epoch,
            long acquiredAt,
            Environment environment,
            TimerBackend timers,
            Runnable onStaleEpoch) {
        this.id = id;
        this.epoch = epoch;
        this.environment = environment;
        this.timers = timers;
        this.onStaleEpoch = onStaleEpoch;
        StoragePlugin storage = environment.storage();
        DelayMeshMetrics metrics = environment.metrics();
        Clock clock = environment.clock();
        loadOffsetMillis =
                Duration.ofSeconds(Math.floorMod(id.hashCode(), LOAD_OFFSET_SECONDS)).toMillis();
        horizon = endOfNextHour(clock.millis());
        registrations = new Registrations(environment.handler(), clock, timers);
        pending = new PendingCount(storage, id);
        loader = new Loader(id, storage, registrations, metrics, clock, () -> horizon, acquiredAt);
        reconciler = new Reconciler(id, epoch, storage, registrations, metrics, clock);
        jobs = new JobRunner(environment.workers(), this::runJob, registrations::isStopped);
        gauges =
                List.of(
                        metrics.gauge(Gauge.PENDING_MESSAGES, id, pending::last),
                        metrics.gauge(Gauge.TIMEWHEEL_ENTRIES, id, registrations::size),
                        metrics.gauge(Gauge.LOAD_HORIZON_SECONDS, id, loader::secondsAhead));
    }

    private static long endOfNextHour(long time) {
        return (Math.floorDiv(time, Loader.HOUR_MILLIS) + 2) * Loader.HOUR_MILLIS;
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public long epoch() {
        return epoch;
    }

    /** Returns the number of messages in memory. */
    int size() {
        return registrations.size();
    }

    @Override
    public boolean hasCapacity() {
        TimeWheelConfig config = environment.config();
        return pending.estimate() < config.maxPendingPerWheel()
                && environment.nodeEntries().getAsLong() < config.maxEntriesPerNode();
    }

    @Override
    public boolean add(ScheduleEntry entry) {
        pending.messageAdded();
        // Before the horizon is read. If it moves right afterwards, the load registers the message,
        // and this must not be undone.
        registrations.remove(entry.messageId());
        return entry.nextAttemptAt() < horizon && registrations.replace(entry);
    }

    @Override
    public void remove(String messageId) {
        registrations.remove(messageId);
    }

    /** Starts the timer and the first load, without waiting for the latter. */
    @Override
    public void start() {
        timers.start();
        timers.schedule(this::everySecond, SECOND);
        timers.schedule(this::everyMinute, MINUTE);
        jobs.request(EnumSet.of(Job.LOAD, Job.STAT, Job.RECOUNT));
    }

    /** May be called repeatedly, by several threads at a time, and by the handler. */
    @Override
    public void stop() {
        registrations.stop();
        gauges.forEach(DelayMeshMetrics.Registration::close);
    }

    private void everySecond() {
        timers.schedule(this::everySecond, SECOND);
        // Here and not in the background, where all threads may be waiting for the storage. It is
        // derived from the clock each time, so it also follows when the clock is set.
        long now = environment.clock().millis();
        horizon = Math.max(horizon, endOfNextHour(now - loadOffsetMillis));
        jobs.request(EnumSet.of(Job.LOAD, Job.STAT));
    }

    private void everyMinute() {
        timers.schedule(this::everyMinute, MINUTE);
        reconciler.minutePassed();
        jobs.request(EnumSet.of(Job.RECONCILE, Job.RECOUNT));
    }

    private void runJob(Job job) {
        if (registrations.isStopped()) {
            return;
        }
        try {
            switch (job) {
                case LOAD -> load();
                case RECONCILE -> reconciler.reconcile();
                case STAT -> refreshPending();
                case RECOUNT -> reconciler.recountIfDue();
            }
        } catch (StaleEpochException e) {
            log.debug("Time wheel {} has another Leader, epoch {} is over", id, epoch, e);
            onStaleEpoch.run();
        } catch (RuntimeException e) {
            if (registrations.isStopped()) {
                log.debug("Time wheel {}: {} ended by the stop", id, job, e);
                return;
            }
            handleFailure(job, e);
        }
    }

    private void handleFailure(Job job, RuntimeException e) {
        if (job == Job.LOAD) {
            retryLoad();
        }
        if (e instanceof StorageException) {
            // That the storage does not work is logged once for all requests, and not here.
            log.debug("Time wheel {}: {} failed", id, job, e);
        } else if (job == Job.LOAD) {
            logLoadFailure(e);
        } else if (job == Job.STAT && statFailing) {
            // It runs every second, so only the first failure is a warning.
            log.debug("Time wheel {}: {} still fails", id, job, e);
        } else {
            log.warn("Time wheel {}: {} failed", id, job, e);
            statFailing = statFailing || job == Job.STAT;
        }
    }

    /** Without messages in memory, nothing is delivered, so this must be noticed. */
    private void logLoadFailure(RuntimeException e) {
        if (!loadFailures.mayLog(environment.clock().millis())) {
            log.debug("Time wheel {}: {} still fails", id, Job.LOAD, e);
            return;
        }
        log.atError()
                .addKeyValue("event", "timewheel.load_failed")
                .addKeyValue("tw_id", id)
                .addKeyValue("epoch", epoch)
                .setCause(e)
                .log("The messages of time wheel {} cannot be loaded", id);
    }

    private void refreshPending() {
        pending.refresh();
        if (statFailing) {
            statFailing = false;
            log.info("Time wheel {}: {} succeeds again", id, Job.STAT);
        }
    }

    private void load() {
        if (!loader.load()) {
            return;
        }
        long entries = environment.nodeEntries().getAsLong();
        long limit = environment.config().maxEntriesPerNode();
        if (entries > limit) {
            log.warn(
                    "After loading time wheel {}, this node has {} messages in memory, limit {}",
                    id,
                    entries,
                    limit);
        }
    }

    private void retryLoad() {
        loader.pause();
        timers.schedule(
                () -> {
                    loader.resume();
                    jobs.request(EnumSet.of(Job.LOAD));
                },
                LOAD_RETRY_DELAY);
    }
}
