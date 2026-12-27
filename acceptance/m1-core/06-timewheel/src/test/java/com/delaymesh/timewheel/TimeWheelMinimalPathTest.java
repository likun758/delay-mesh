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

/** Check 1: the time wheels fit into the path of a message. */
class TimeWheelMinimalPathTest extends MinimalPathContract {
    @Override
    protected TimeWheelStage createTimeWheels(
            StoragePlugin storage, DueMessageHandler handler, Clock clock) {
        ManualTimers timers = new ManualTimers();
        Bench.Work work = new Bench.Work();
        TimeWheelManager manager =
                new DefaultTimeWheelManager(
                        storage,
                        handler,
                        DelayMeshMetrics.NOOP,
                        clock,
                        new TimeWheelConfig(1_000, 1_000),
                        work,
                        timers::create);
        return new TimeWheelStage() {
            private long last = clock.millis();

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
                // What the clock has skipped, in steps, like a timer that has fallen behind.
                long now = clock.millis();
                while (last < now) {
                    long step = Math.min(now - last, Math.max(1, timers.untilNext().toMillis()));
                    last += step;
                    timers.pass(Duration.ofMillis(step));
                    work.runAll();
                }
                do {
                    work.runAll();
                    timers.runDue();
                } while (!work.isIdle());
            }

            @Override
            public void close() {
                manager.close();
            }
        };
    }
}
