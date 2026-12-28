// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** Time wheels that a test moves forward. They remember everything they are asked to schedule. */
final class Wheels implements TimeWheelRegistry {
    private final Map<String, Wheel> wheels = new ConcurrentHashMap<>();
    final List<String> fenced = new CopyOnWriteArrayList<>();

    /** Is called for each entry before {@code add} returns, if it is set. */
    volatile DueMessageHandler immediately;

    Wheel lead(String twId, long epoch) {
        Wheel wheel = new Wheel(twId, epoch);
        wheels.put(twId, wheel);
        return wheel;
    }

    void remove(String twId) {
        wheels.remove(twId);
    }

    Wheel get(String twId) {
        return wheels.get(twId);
    }

    @Override
    public Optional<TimeWheel> find(String twId) {
        return Optional.ofNullable(wheels.get(twId));
    }

    @Override
    public Collection<TimeWheel> all() {
        return List.copyOf(wheels.values());
    }

    @Override
    public void fence(String twId, long epoch) {
        fenced.add(twId + "@" + epoch);
        wheels.remove(twId);
    }

    final class Wheel implements TimeWheel {
        final Map<String, Long> entries = new ConcurrentHashMap<>();
        private final String id;
        private final long epoch;

        private Wheel(String id, long epoch) {
            this.id = id;
            this.epoch = epoch;
        }

        /** Triggers what is due. A message that is not accepted stays there. */
        void trigger(long now, DueMessageHandler handler) {
            entries.forEach((messageId, at) -> {
                if (at <= now && entries.remove(messageId, at)) {
                    ScheduleEntry entry = new ScheduleEntry(messageId, at);
                    if (!handler.onDue(entry)) {
                        entries.putIfAbsent(messageId, at);
                    }
                }
            });
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public long epoch() {
            return epoch;
        }

        @Override
        public boolean hasCapacity() {
            return true;
        }

        @Override
        public boolean add(ScheduleEntry entry) {
            DueMessageHandler handler = immediately;
            if (handler != null && handler.onDue(entry)) {
                return true;
            }
            entries.put(entry.messageId(), entry.nextAttemptAt());
            return true;
        }

        @Override
        public void remove(String messageId) {
            entries.remove(messageId);
        }

        @Override
        public void start() {}

        @Override
        public void stop() {}
    }
}
