// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.TimeWheel;
import com.delaymesh.common.TimeWheelRegistry;
import com.delaymesh.common.UnsupportedSinkException;
import com.delaymesh.spi.MessageRef;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What the claim finds out about the Leader. The rest is tested with the whole engine. */
class MessageDeliveryTest {
    private static final MessageRef REF = MessageRef.of("1", 1);

    private final Fixture f = new Fixture(10, 10);

    @AfterEach
    void close() {
        f.close();
    }

    /** A node that leads the time wheel in one epoch, and in another one after it was stopped. */
    private static final class ChangingLeader implements TimeWheelRegistry {
        private final TestTimeWheels current = new TestTimeWheels();
        private final Long nextEpoch;

        private ChangingLeader(Long nextEpoch) {
            this.nextEpoch = nextEpoch;
            current.lead("1", 1);
        }

        @Override
        public Optional<TimeWheel> find(String twId) {
            return current.find(twId);
        }

        @Override
        public Collection<TimeWheel> all() {
            return current.all();
        }

        @Override
        public void fence(String twId, long epoch) {
            current.fence(twId, epoch);
            if (nextEpoch != null) {
                current.lead(twId, nextEpoch);
            }
        }
    }

    private boolean isReadAgain(TimeWheelRegistry timeWheels) {
        DueMessages dueMessages = new DueMessages();
        MessageDelivery delivery =
                new MessageDelivery(
                        f.storage,
                        timeWheels,
                        dueMessages,
                        new Schedule(timeWheels),
                        retryCount -> Duration.ofSeconds(1),
                        f.metrics,
                        f.clock,
                        new SinkCaller((type, config) -> {
                            throw new UnsupportedSinkException(type);
                        }));
        return delivery.run(dueMessages.add(REF, 1));
    }

    @Test
    void readsTheMessageAgainIfThisNodeLeadsInANewEpoch() {
        f.create(REF.messageId(), "a", Duration.ZERO);
        f.storage.takeOver("1", 3);
        assertTrue(isReadAgain(new ChangingLeader(3L)));
        assertFalse(isReadAgain(new ChangingLeader(null)));
        assertEquals(0, f.state(REF.messageId()).attempt());
        assertEquals(List.of(), f.metrics.results);
    }
}
