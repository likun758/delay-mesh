// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.delivery.DownstreamQueues.Slot;
import com.delaymesh.observability.DelayMeshMetrics.Gauge;
import com.delaymesh.spi.MessageRef;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** Without threads: a message that is started remains so until the test releases it. */
class DownstreamQueuesTest {
    private final DueMessages dueMessages = new DueMessages();
    private final TestMetrics metrics = new TestMetrics();
    private final List<Slot> started = new ArrayList<>();

    private DownstreamQueues queues(int maxInflight, int maxPerDestination) {
        return new DownstreamQueues(
                new DeliveryConfig(maxInflight, maxPerDestination),
                dueMessages,
                new SinkTypeGauges(metrics),
                started::add);
    }

    private void add(DownstreamQueues queues, String messageId, String destination) {
        queues.add(dueMessages.add(MessageRef.parse(messageId), 1), "test", destination);
    }

    private List<String> startedIds() {
        return started.stream().map(slot -> slot.message().ref().messageId()).toList();
    }

    private void releaseFirst(DownstreamQueues queues) {
        queues.release(started.removeFirst());
    }

    @Test
    void aFullDownstreamDoesNotUseThePermitsOfTheNode() {
        DownstreamQueues queues = queues(3, 1);
        add(queues, "1-1", "slow");
        add(queues, "1-2", "slow");
        add(queues, "1-3", "slow");
        add(queues, "1-4", "fast");
        assertEquals(List.of("1-1", "1-4"), startedIds());
        assertEquals(2, queues.inflight());
        assertEquals(2, metrics.value(Gauge.DELIVERY_WAITING));
        assertEquals(2, metrics.value(Gauge.DELIVERY_INFLIGHT));
        releaseFirst(queues);
        assertEquals(List.of("1-4", "1-2"), startedIds());
    }

    @Test
    void theNodeLimitsAllDownstreamsTogether() {
        DownstreamQueues queues = queues(2, 5);
        for (int i = 1; i <= 4; i++) {
            add(queues, "1-" + i, "d" + i);
        }
        assertEquals(2, queues.inflight());
        releaseFirst(queues);
        assertEquals(List.of("1-2", "1-3"), startedIds());
    }

    @Test
    void downstreamsTakeTurns() {
        DownstreamQueues queues = queues(1, 1);
        add(queues, "1-1", "a");
        for (int i = 2; i <= 4; i++) {
            add(queues, "1-" + i, "a");
        }
        add(queues, "1-5", "b");
        add(queues, "1-6", "b");
        add(queues, "1-7", "c");
        List<String> order = new ArrayList<>();
        while (!started.isEmpty()) {
            order.add(startedIds().getFirst());
            releaseFirst(queues);
        }
        // "a" was at its limit, so it gets in line again when its permit is returned.
        assertEquals(List.of("1-1", "1-5", "1-7", "1-2", "1-6", "1-3", "1-4"), order);
    }

    @Test
    void downstreamsWithoutMessagesAreForgotten() {
        DownstreamQueues queues = queues(10, 1);
        for (int i = 1; i <= 5; i++) {
            add(queues, "1-" + i, "d" + i);
        }
        add(queues, "1-6", "d1");
        assertEquals(5, queues.size());
        while (!started.isEmpty()) {
            releaseFirst(queues);
        }
        assertEquals(0, queues.size());
        assertEquals(0, queues.inflight());
        assertEquals(0, queues.inflight("1"));
    }

    @Test
    void removesTheWaitingMessagesOfATimeWheel() {
        DownstreamQueues queues = queues(10, 1);
        add(queues, "1-1", "a");
        add(queues, "1-2", "a");
        add(queues, "2-1", "a");
        add(queues, "2-2", "b");
        add(queues, "1-3", "b");
        queues.removeTimeWheel("1");
        assertEquals(1, queues.inflight("1"));
        assertEquals(1, metrics.value(Gauge.DELIVERY_WAITING));
        releaseFirst(queues);
        releaseFirst(queues);
        assertEquals(List.of("2-1"), startedIds());
        releaseFirst(queues);
        assertEquals(0, queues.size());
    }

    @Test
    void ignoresAMessageWhoseRegistrationIsGone() {
        DownstreamQueues queues = queues(10, 1);
        DueMessage message = dueMessages.add(MessageRef.of("1", 1), 1);
        dueMessages.forget(message.ref());
        queues.add(message, "test", "a");
        assertEquals(0, queues.size());
        assertEquals(List.of(), started);
    }

    @Test
    void returnsThePermitsIfADeliveryCannotBeStarted() {
        AtomicBoolean failing = new AtomicBoolean();
        DownstreamQueues queues =
                new DownstreamQueues(
                        new DeliveryConfig(1, 1),
                        dueMessages,
                        new SinkTypeGauges(metrics),
                        slot -> {
                            if (failing.getAndSet(false)) {
                                throw new OutOfMemoryError("test");
                            }
                            started.add(slot);
                        });
        add(queues, "1-1", "a");
        add(queues, "1-2", "a");
        add(queues, "1-3", "b");
        failing.set(true);
        releaseFirst(queues);
        // It was the turn of "b".
        assertEquals(List.of("1-2"), startedIds());
        assertEquals(1, queues.inflight());
        assertEquals(1, metrics.value(Gauge.DELIVERY_INFLIGHT));
        assertEquals(1, queues.size());
        // It can be triggered again.
        add(queues, "1-3", "b");
        releaseFirst(queues);
        assertEquals(List.of("1-3"), startedIds());
        releaseFirst(queues);
        failing.set(true);
        add(queues, "1-4", "a");
        assertEquals(0, queues.inflight());
        assertEquals(0, queues.inflight("1"));
        assertEquals(0, queues.size());
    }

    @Test
    void startsNothingAfterTheEnd() throws InterruptedException {
        DownstreamQueues queues = queues(1, 1);
        add(queues, "1-1", "a");
        add(queues, "1-2", "a");
        add(queues, "1-3", "b");
        queues.close();
        assertEquals(0, metrics.value(Gauge.DELIVERY_WAITING));
        assertFalse(queues.awaitIdle(Duration.ZERO));
        releaseFirst(queues);
        add(queues, "1-4", "a");
        assertEquals(List.of(), started);
        assertTrue(queues.awaitIdle(Duration.ZERO));
        assertEquals(0, queues.size());
    }
}
