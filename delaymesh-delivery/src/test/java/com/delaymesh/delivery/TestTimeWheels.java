// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.storage.ScheduleEntry;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Time wheels that only remember what they have to schedule. */
final class TestTimeWheels implements TimeWheelRegistry {
    private final Map<String, TestTimeWheel> timeWheels = new ConcurrentHashMap<>();

    TestTimeWheel lead(String twId, long epoch) {
        TestTimeWheel timeWheel = new TestTimeWheel(twId, epoch, new ConcurrentHashMap<>());
        timeWheels.put(twId, timeWheel);
        return timeWheel;
    }

    /** Returns when the messages of a time wheel are due. */
    Map<String, Long> scheduled(String twId) {
        return timeWheels.get(twId).entries();
    }

    @Override
    public Optional<TimeWheel> find(String twId) {
        return Optional.ofNullable(timeWheels.get(twId));
    }

    @Override
    public Collection<TimeWheel> all() {
        return List.copyOf(timeWheels.values());
    }

    @Override
    public void fence(String twId, long epoch) {
        timeWheels.computeIfPresent(
                twId, (id, timeWheel) -> timeWheel.epoch() == epoch ? null : timeWheel);
    }

    record TestTimeWheel(String id, long epoch, Map<String, Long> entries) implements TimeWheel {
        @Override
        public boolean hasCapacity() {
            return true;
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
