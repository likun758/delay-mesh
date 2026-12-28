// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.DeliveryStage;
import com.delaymesh.testsupport.MinimalPathContract;
import java.time.Clock;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;

class DeliveryMinimalPathTest extends MinimalPathContract {
    @Override
    protected DeliveryStage createDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry timeWheels, Clock clock) {
        DeliveryEngine engine =
                DeliveryEngine.create(
                        storage,
                        sinks,
                        timeWheels,
                        RetryPolicy.standard(new Random(1)),
                        DelayMeshMetrics.NOOP,
                        clock,
                        new DeliveryConfig(10, 10));
        return new Stage(engine, storage, clock, new ConcurrentLinkedQueue<>());
    }

    private record Stage(
            DeliveryEngine engine, StoragePlugin storage, Clock clock, Queue<MessageRef> accepted)
            implements DeliveryStage {
        @Override
        public DueMessageHandler handler() {
            return this::accept;
        }

        private boolean accept(ScheduleEntry entry) {
            if (!engine.onDue(entry)) {
                return false;
            }
            accepted.add(MessageRef.parse(entry.messageId()));
            return true;
        }

        @Override
        public LeadershipListener listener() {
            return engine;
        }

        /** {@code awaitIdle} is not enough, because it does not know the messages that wait. */
        @Override
        public void runUntilIdle() {
            for (MessageRef ref = accepted.poll(); ref != null; ref = accepted.poll()) {
                MessageRef current = ref;
                Await.until(() -> storage.findState(current).stream().noneMatch(this::isOpen));
            }
            Await.until(() -> engine.inflight() == 0);
        }

        private boolean isOpen(MessageState state) {
            return state.status() == MessageStatus.DELIVERING
                    || state.status() == MessageStatus.PENDING
                            && state.nextAttemptAt() <= clock.millis();
        }

        @Override
        public void close() {
            engine.close();
        }
    }
}
