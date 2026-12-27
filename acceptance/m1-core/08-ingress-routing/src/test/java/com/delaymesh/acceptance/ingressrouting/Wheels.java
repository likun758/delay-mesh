// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** The time wheels of one node, which only record what they are asked to do. */
final class Wheels implements TimeWheelRegistry {
    final Map<String, Wheel> wheels = new ConcurrentHashMap<>();
    final List<String> fenced = new CopyOnWriteArrayList<>();

    Wheel lead(String twId, long epoch) {
        Wheel wheel = new Wheel(twId, epoch);
        wheels.put(twId, wheel);
        return wheel;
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

    static final class Wheel implements TimeWheel {
        final Map<String, Long> entries = new ConcurrentHashMap<>();
        volatile boolean full;
        private final String id;
        private final long epoch;

        private Wheel(String id, long epoch) {
            this.id = id;
            this.epoch = epoch;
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
            return !full;
        }

        @Override
        public boolean add(ScheduleEntry entry) {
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
