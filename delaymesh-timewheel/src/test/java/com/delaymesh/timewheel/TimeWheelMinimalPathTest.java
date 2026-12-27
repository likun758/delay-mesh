// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.timewheel;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.MinimalPathContract;
import com.delaymesh.testsupport.TimeWheelStage;
import java.time.Clock;
import java.time.Duration;

/** The path of a message, with the time wheels of this module. */
class TimeWheelMinimalPathTest extends MinimalPathContract {
    @Override
    protected TimeWheelStage createTimeWheels(
            StoragePlugin storage, DueMessageHandler handler, Clock clock) {
        return new Stage(storage, handler, clock);
    }

    private static final class Stage implements TimeWheelStage {
        private final Clock clock;
        private final ManualTimerBackend.Time time = new ManualTimerBackend.Time();
        private final ManualWorkers workers = new ManualWorkers();
        private final TimeWheelManager manager;

        /** Up to when the timers have followed the clock. */
        private long reached;

        Stage(StoragePlugin storage, DueMessageHandler handler, Clock clock) {
            this.clock = clock;
            reached = clock.millis();
            manager =
                    new DefaultTimeWheelManager(
                            storage,
                            handler,
                            DelayMeshMetrics.NOOP,
                            clock,
                            new TimeWheelConfig(100, 100),
                            workers,
                            () -> new ManualTimerBackend(time, true));
        }

        @Override
        public TimeWheelRegistry registry() {
            return manager;
        }

        @Override
        public LeadershipListener listener() {
            return manager;
        }

        @Override
        public void runUntilIdle() {
            settle();
            while (reached < clock.millis()) {
                Duration rest = Duration.ofMillis(clock.millis() - reached);
                Duration step = Duration.ofMillis(Math.max(1, time.untilNext(rest).toMillis()));
                time.pass(step);
                reached += step.toMillis();
                settle();
            }
        }

        private void settle() {
            do {
                workers.runAll();
                time.runDue();
            } while (workers.size() > 0);
        }

        @Override
        public void close() {
            manager.close();
        }
    }
}
