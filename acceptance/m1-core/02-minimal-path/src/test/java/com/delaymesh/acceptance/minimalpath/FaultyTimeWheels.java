// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.minimalpath;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SwitchReason;
import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.SimpleTimeWheels;
import com.delaymesh.testsupport.TimeWheelStage;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

/** Time wheels that are correct except for one fault. */
final class FaultyTimeWheels implements TimeWheelStage {

    enum Fault {
        NEVER_TRIGGERS,
        TRIGGERS_EARLY,
        NEVER_LOADS,
        ACCEPTS_MESSAGES_BEYOND_THE_HORIZON,
        DOES_NOT_TAKE_OVER,
        TRIGGERS_AFTER_IT_WAS_LOST
    }

    private final TimeWheelStage real;
    private final Fault fault;

    FaultyTimeWheels(StoragePlugin storage, DueMessageHandler handler, Clock clock, Fault fault) {
        this.fault = fault;
        StoragePlugin seen =
                Storages.intercept(
                        storage,
                        (method, arguments, call) -> {
                            boolean skipped =
                                    switch (fault) {
                                        case NEVER_LOADS -> method.equals("scanPending");
                                        case DOES_NOT_TAKE_OVER -> method.equals("takeOver");
                                        default -> false;
                                    };
                            return skipped ? null : call.proceed();
                        });
        Clock used =
                fault == Fault.TRIGGERS_EARLY ? Clock.offset(clock, Duration.ofSeconds(5)) : clock;
        real = new SimpleTimeWheels(seen, handler, used);
    }

    @Override
    public TimeWheelRegistry registry() {
        return fault == Fault.ACCEPTS_MESSAGES_BEYOND_THE_HORIZON
                ? new AcceptingRegistry(real.registry())
                : real.registry();
    }

    @Override
    public LeadershipListener listener() {
        return new LeadershipListener() {
            @Override
            public void onAcquired(Leadership leadership, SwitchReason reason) {
                real.listener().onAcquired(leadership, reason);
            }

            @Override
            public void onLost(String twId, long epoch) {
                if (fault != Fault.TRIGGERS_AFTER_IT_WAS_LOST) {
                    real.listener().onLost(twId, epoch);
                }
            }
        };
    }

    @Override
    public void runUntilIdle() {
        if (fault != Fault.NEVER_TRIGGERS) {
            real.runUntilIdle();
        }
    }

    @Override
    public void close() {
        real.close();
    }

    private record AcceptingRegistry(TimeWheelRegistry real) implements TimeWheelRegistry {
        @Override
        public Optional<TimeWheel> find(String twId) {
            return real.find(twId).map(AcceptingTimeWheel::new);
        }

        @Override
        public Collection<TimeWheel> all() {
            return List.copyOf(real.all());
        }

        @Override
        public void fence(String twId, long epoch) {
            real.fence(twId, epoch);
        }
    }

    private record AcceptingTimeWheel(TimeWheel real) implements TimeWheel {
        @Override
        public String id() {
            return real.id();
        }

        @Override
        public long epoch() {
            return real.epoch();
        }

        @Override
        public boolean hasCapacity() {
            return real.hasCapacity();
        }

        @Override
        public boolean add(ScheduleEntry entry) {
            real.add(entry);
            return true;
        }

        @Override
        public void remove(String messageId) {
            real.remove(messageId);
        }

        @Override
        public void start() {
            real.start();
        }

        @Override
        public void stop() {
            real.stop();
        }
    }
}
