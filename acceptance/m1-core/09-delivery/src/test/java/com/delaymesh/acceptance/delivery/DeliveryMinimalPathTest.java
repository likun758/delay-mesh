// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.delivery;

import com.delaymesh.common.DueMessageHandler;
import com.delaymesh.common.LeadershipListener;
import com.delaymesh.common.SinkRegistry;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.delivery.DeliveryConfig;
import com.delaymesh.delivery.DeliveryEngine;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.testsupport.DeliveryStage;
import com.delaymesh.testsupport.MinimalPathContract;
import java.time.Clock;

/** Check 1. */
class DeliveryMinimalPathTest extends MinimalPathContract {
    @Override
    protected DeliveryStage createDelivery(
            StoragePlugin storage, SinkRegistry sinks, TimeWheelRegistry timeWheels, Clock clock) {
        DeliveryEngine engine =
                DeliveryEngine.create(
                        storage,
                        sinks,
                        timeWheels,
                        Fixture.policy(),
                        new Metrics(),
                        clock,
                        new DeliveryConfig(1_000, 200));
        return new Stage(engine, storage, clock);
    }

    private static final class Stage implements DeliveryStage {
        private final DeliveryEngine engine;
        private final StoragePlugin storage;
        private final Clock clock;
        private final java.util.Set<String> accepted =
                java.util.concurrent.ConcurrentHashMap.newKeySet();

        private Stage(DeliveryEngine engine, StoragePlugin storage, Clock clock) {
            this.engine = engine;
            this.storage = storage;
            this.clock = clock;
        }

        @Override
        public DueMessageHandler handler() {
            return entry -> {
                boolean result = engine.onDue(entry);
                if (result) {
                    accepted.add(entry.messageId());
                }
                return result;
            };
        }

        @Override
        public LeadershipListener listener() {
            return engine;
        }

        /**
         * Waits for the messages themselves, because {@code awaitIdle} only knows the deliveries
         * that have started. A retry is scheduled before its delivery ends.
         */
        @Override
        public void runUntilIdle() {
            for (String messageId : java.util.List.copyOf(accepted)) {
                Waiting.until(10, () -> !isOpen(messageId));
                accepted.remove(messageId);
            }
            Waiting.until(10, () -> engine.inflight() == 0);
        }

        private boolean isOpen(String messageId) {
            return storage.findState(MessageRef.parse(messageId))
                    .filter(state ->
                            state.status() == MessageStatus.DELIVERING
                                    || state.status() == MessageStatus.PENDING
                                            && state.nextAttemptAt() <= clock.millis())
                    .isPresent();
        }

        @Override
        public void close() {
            engine.close();
        }
    }
}
