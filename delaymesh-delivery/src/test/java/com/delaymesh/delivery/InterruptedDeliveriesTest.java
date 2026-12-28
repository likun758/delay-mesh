// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.SwitchReason;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.StaleEpochException;
import com.delaymesh.spi.storage.StorageUnavailableException;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class InterruptedDeliveriesTest {
    private final Fixture f = new Fixture(10, 10);
    private final InterruptedDeliveries interrupted =
            new InterruptedDeliveries(
                    f.storage,
                    f.timeWheels,
                    new DueMessages(),
                    new Schedule(f.timeWheels),
                    f.metrics,
                    f.clock,
                    Thread.ofVirtual().factory());

    @AfterEach
    void close() {
        f.close();
    }

    private void createInterrupted(int count) {
        for (int i = 1; i <= count; i++) {
            f.createInterrupted("1-" + i);
        }
    }

    @Test
    void aFailoverRecoversEverythingAtOnce() {
        createInterrupted(250);
        f.lead("1", 2, SwitchReason.FAILOVER);
        assertEquals(250, f.timeWheels.scheduled("1").size());
        assertEquals(250, f.metrics.recovered.get());
        assertEquals(MessageStatus.PENDING, f.state("1-1").status());
        assertEquals(Fixture.NOW, f.timeWheels.scheduled("1").get("1-1"));
    }

    @Test
    void aPlannedSwitchRecoversNothing() {
        createInterrupted(1);
        f.lead("1", 2, SwitchReason.PLANNED);
        assertEquals(MessageStatus.DELIVERING, f.state("1-1").status());
    }

    @Test
    void theCheckOnlyRecoversExpiredLeases() {
        createInterrupted(150);
        f.clock.advance(Duration.ofSeconds(59));
        f.createInterrupted("1-1000");
        f.clock.advance(Duration.ofSeconds(1));
        interrupted.checkAll();
        Await.until(() -> f.timeWheels.scheduled("1").size() == 150);
        assertEquals(MessageStatus.DELIVERING, f.state("1-1000").status());
    }

    /** One of them was recovered, but nobody knows. */
    @Test
    void anUnknownResultIsScheduledAndFailsTheTakeover() {
        createInterrupted(2);
        f.storage.failNext(Operation.RECOVER, Fault.TIMEOUT_APPLIED, 1);
        assertThrows(IllegalStateException.class, () -> f.lead("1", 2, SwitchReason.FAILOVER));
        assertEquals(2, f.timeWheels.scheduled("1").size());
        assertEquals(1, f.metrics.recovered.get());
        interrupted.takeOver("1", 2);
        assertEquals(1, f.metrics.recovered.get());
    }

    @Test
    void aCertainFailureEndsTheTakeover() {
        createInterrupted(2);
        f.storage.failNext(Operation.RECOVER, Fault.UNAVAILABLE, 1);
        assertThrows(
                StorageUnavailableException.class, () -> f.lead("1", 2, SwitchReason.FAILOVER));
        assertEquals(Map.of(), f.timeWheels.scheduled("1"));
        interrupted.takeOver("1", 2);
        assertEquals(2, f.timeWheels.scheduled("1").size());
    }

    @Test
    void aFormerLeaderStopsItsTimeWheel() {
        createInterrupted(1);
        f.storage.takeOver("1", 3);
        assertThrows(StaleEpochException.class, () -> interrupted.takeOver("1", 2));
        assertTrue(f.timeWheels.find("1").isPresent(), "is led in another epoch");
        f.clock.advance(Duration.ofMinutes(1));
        interrupted.checkAll();
        Await.until(() -> f.timeWheels.find("1").isEmpty());
        assertEquals(MessageStatus.DELIVERING, f.state("1-1").status());
    }

    @Test
    void theChecksContinueAfterAnError() {
        createInterrupted(1);
        f.clock.advance(Duration.ofMinutes(1));
        AtomicInteger errors = new AtomicInteger();
        InterruptedDeliveries checks =
                new InterruptedDeliveries(
                        f.storage,
                        f.timeWheels,
                        new DueMessages(),
                        new Schedule(f.timeWheels),
                        f.metrics,
                        f.clock,
                        task -> {
                            if (errors.getAndIncrement() == 0) {
                                throw new OutOfMemoryError("test");
                            }
                            return Thread.ofVirtual().unstarted(task);
                        });
        assertDoesNotThrow(checks::checkAll);
        checks.checkAll();
        assertEquals(2, errors.get(), "the time wheel is not regarded as being checked");
        Await.until(() -> f.timeWheels.scheduled("1").size() == 1);
    }

    @Test
    void recoversNothingAfterTheEnd() {
        createInterrupted(1);
        interrupted.close();
        assertThrows(IllegalStateException.class, () -> interrupted.takeOver("1", 2));
        assertEquals(MessageStatus.DELIVERING, f.state("1-1").status());
    }
}
