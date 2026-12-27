// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The messages of one time wheel that wait in memory, at most one registration for each.
 *
 * <p>Every registration is an object of its own, and only who removes exactly this object from the
 * table may trigger the message. This is what makes a registration trigger at most once, and what
 * makes a timer harmless that starts although its registration has been replaced. There is no lock,
 * so the handler may do anything with the time wheel.
 */
final class Registrations {
    private static final Logger log = LoggerFactory.getLogger(Registrations.class);

    /** After this time at the latest, a timer looks at the clock again, which may have been set. */
    private static final long MAX_DELAY_MILLIS = Duration.ofHours(1).toMillis();

    private final DueMessageHandler handler;
    private final Clock clock;
    private final TimerBackend timers;
    private final ConcurrentMap<String, Registration> table = new ConcurrentHashMap<>();
    private volatile boolean stopped;

    Registrations(DueMessageHandler handler, Clock clock, TimerBackend timers) {
        this.handler = handler;
        this.clock = clock;
        this.timers = timers;
    }

    int size() {
        return table.size();
    }

    boolean isStopped() {
        return stopped;
    }

    /**
     * Registers a message instead of its former registration, and triggers it at once if it is due.
     *
     * @return {@code false} after {@link #stop}
     */
    boolean replace(ScheduleEntry entry) {
        Registration registration = new Registration(entry);
        Registration former = table.put(entry.messageId(), registration);
        if (former != null) {
            former.cancelTimer();
        }
        return activate(registration);
    }

    /** Like {@link #replace}, but leaves the message alone if it is registered already. */
    void addIfAbsent(ScheduleEntry entry) {
        if (stopped) {
            return;
        }
        Registration registration = new Registration(entry);
        if (table.putIfAbsent(entry.messageId(), registration) == null) {
            activate(registration);
        }
    }

    void remove(String messageId) {
        Registration former = table.remove(messageId);
        if (former != null) {
            former.cancelTimer();
        }
    }

    /**
     * Triggers a message that was found overdue in the storage, unless it is registered for a later
     * time: then a retry has been planned after the storage was read.
     *
     * @return whether the handler did not know the message yet
     */
    boolean recover(ScheduleEntry overdue) {
        if (stopped || !isDue(overdue)) {
            return false;
        }
        Registration current = table.get(overdue.messageId());
        if (current != null) {
            if (current.entry.nextAttemptAt() > overdue.nextAttemptAt()) {
                return false;
            }
            // Only the registration that was compared. Another one is newer, and without any the
            // message has just been triggered.
            if (!table.remove(overdue.messageId(), current)) {
                return false;
            }
            current.cancelTimer();
        }
        return trigger(overdue);
    }

    /** Removes everything. Afterwards, nothing is registered and no trigger starts. */
    void stop() {
        stopped = true;
        timers.stop();
        table.clear();
    }

    private boolean activate(Registration registration) {
        // Checked after the table was changed: either this sees the stop, or the stop sees the
        // registration and removes it.
        if (stopped) {
            table.remove(registration.entry.messageId(), registration);
            return false;
        }
        registration.run();
        return true;
    }

    private boolean isDue(ScheduleEntry entry) {
        return entry.nextAttemptAt() <= clock.millis();
    }

    private boolean trigger(ScheduleEntry entry) {
        try {
            return handler.onDue(entry);
        } catch (RuntimeException e) {
            // The reconciliation finds the message again.
            log.error("Message {} could not be handed over for delivery", entry.messageId(), e);
            return false;
        }
    }

    /** One registration of a message, and the task of its timer. */
    private final class Registration implements Runnable {
        private final ScheduleEntry entry;

        /**
         * The latest timer, null before the first one. Cancelling it only saves memory and work,
         * because {@link #run} does not rely on it.
         */
        private volatile TimerBackend.Cancellable timer;

        Registration(ScheduleEntry entry) {
            this.entry = entry;
        }

        /** Triggers the message if it is due, and otherwise waits. */
        @Override
        public void run() {
            if (!isCurrent()) {
                return;
            }
            long remaining = entry.nextAttemptAt() - clock.millis();
            if (remaining > 0) {
                timer =
                        timers.schedule(
                                this, Duration.ofMillis(Math.min(remaining, MAX_DELAY_MILLIS)));
                // Whoever has ended the registration in the meantime did not see this timer.
                if (!isCurrent()) {
                    cancelTimer();
                }
            } else if (table.remove(entry.messageId(), this)) {
                trigger(entry);
            }
        }

        private boolean isCurrent() {
            return table.get(entry.messageId()) == this;
        }

        private void cancelTimer() {
            TimerBackend.Cancellable current = timer;
            if (current != null) {
                current.cancel();
            }
        }
    }
}
