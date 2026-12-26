// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.domainmodel;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.HashRing;
import com.delaymesh.common.Leadership;
import com.delaymesh.common.LocalNode;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.storage.ScheduleEntry;
import com.delaymesh.testsupport.FixedClusterView;
import com.delaymesh.testsupport.MutableClock;
import com.delaymesh.testsupport.RecordingDueMessageHandler;
import com.delaymesh.testsupport.RecordingSink;
import com.delaymesh.testsupport.RecordingSinkConfig;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** Check 1: the helpers of section 5.6 and the default metrics do what the spec says. */
class TestSupportTest {

    @Test
    void theClockOnlyMovesWhenTold() {
        Instant start = Instant.parse("2026-01-01T00:00:00Z");
        MutableClock clock = new MutableClock(start);
        assertEquals(ZoneOffset.UTC, clock.getZone().normalized());
        assertEquals(start, clock.instant());
        clock.advance(Duration.ofMillis(5));
        assertEquals(start.plusMillis(5), clock.instant());
        assertEquals(start.toEpochMilli() + 5, clock.millis());
        clock.set(start.minusSeconds(1));
        assertEquals(start.minusSeconds(1), clock.instant());
    }

    private static DeliveryRequest request(int attempt) {
        return new DeliveryRequest("1-1", attempt, 1, new byte[0], null);
    }

    private static RecordingSinkConfig config(
            Integer failTimes, Boolean permanent, Integer millis) {
        return new RecordingSinkConfig("d", failTimes, permanent, millis);
    }

    @Test
    void theSinkFollowsItsConfiguration() {
        RecordingSink sink = new RecordingSink();
        assertEquals("test", sink.type());
        assertEquals(RecordingSinkConfig.class, sink.configType());
        assertEquals("d", sink.destination(config(null, null, null)));

        RecordingSinkConfig failsTwice = config(2, false, 0);
        for (int attempt : new int[] {3, 1, 2, 1, 3}) { // The order does not matter.
            DeliveryResult result = sink.deliver(request(attempt), failsTwice);
            if (attempt > 2) {
                assertEquals(DeliveryResult.success(), result);
            } else {
                assertEquals(DeliveryResult.Type.RETRYABLE_FAILURE, result.type());
                assertEquals("TEST_RETRYABLE", result.errorCode());
            }
        }
        DeliveryResult permanent = sink.deliver(request(9), config(0, true, null));
        assertEquals(DeliveryResult.Type.PERMANENT_FAILURE, permanent.type());
        assertEquals("TEST_PERMANENT", permanent.errorCode());
        assertEquals(DeliveryResult.success(), sink.deliver(request(4), config(null, null, null)));

        List<DeliveryRequest> requests = sink.requests();
        assertEquals(
                List.of(3, 1, 2, 1, 3, 9, 4),
                requests.stream().map(DeliveryRequest::attempt).toList());
        sink.deliver(request(1), config(null, null, null));
        assertEquals(7, requests.size(), "not a copy");
        sink.close();
    }

    @Test
    void theSinkCanBeSlow() {
        RecordingSink sink = new RecordingSink();
        long start = System.nanoTime();
        sink.deliver(request(1), config(null, null, 200));
        assertTrue(System.nanoTime() - start >= Duration.ofMillis(200).toNanos());
    }

    @Test
    void theSinkRecordsConcurrentRequests() throws Exception {
        RecordingSink sink = new RecordingSink();
        Concurrently.run(
                100,
                16,
                (round, thread) -> sink.deliver(request(1), config(null, null, null)),
                (round, results) -> assertEquals((round + 1) * 16, sink.requests().size()));
    }

    @Test
    void theSinkValidatesItsConfiguration() {
        RecordingSink sink = new RecordingSink();
        assertDoesNotThrow(() -> sink.validate(config(null, null, null)));
        assertDoesNotThrow(() -> sink.validate(config(0, true, 0)));
        assertDoesNotThrow(() -> sink.validate(config(5, false, 30_000)));
        for (RecordingSinkConfig invalid :
                List.of(
                        new RecordingSinkConfig(null, null, null, null),
                        new RecordingSinkConfig("", null, null, null),
                        new RecordingSinkConfig(" ", null, null, null),
                        config(-1, null, null),
                        config(null, null, -1),
                        config(null, null, 30_001))) {
            assertThrows(
                    InvalidConfigException.class, () -> sink.validate(invalid), invalid::toString);
        }
    }

    @Test
    void theHandlerRecordsEveryNotification() {
        RecordingDueMessageHandler handler = new RecordingDueMessageHandler();
        ScheduleEntry first = new ScheduleEntry("1-1", 1);
        ScheduleEntry second = new ScheduleEntry("1-2", 2);
        assertTrue(handler.onDue(first));
        List<ScheduleEntry> entries = handler.entries();
        handler.setAccepting(false);
        assertFalse(handler.onDue(second));
        assertEquals(List.of(first), entries, "not a copy");
        assertEquals(List.of(first, second), handler.entries());
        handler.setAccepting(true);
        assertTrue(handler.onDue(second));
    }

    private static Leadership leader(String node, long epoch) {
        return new Leadership(
                "1", new NodeEndpoint(node, "host", 1), epoch, TimeWheelLifecycle.ACTIVE);
    }

    @Test
    void theClusterViewOnlyLearnsNewerInformation() {
        FixedClusterView view = new FixedClusterView(null);
        assertEquals(Optional.empty(), view.localNode());
        LocalNode node = new LocalNode(new NodeEndpoint("n", "host", 1), "i", 3);
        view.setLocalNode(node);
        assertEquals(Optional.of(node), view.localNode());
        assertEquals(Optional.of(node), new FixedClusterView(node).localNode());
        view.setLocalNode(null);
        assertEquals(Optional.empty(), view.localNode());

        assertEquals(Optional.empty(), view.leaderOf("1"));
        view.learn(leader("a", 5));
        view.learn(leader("b", 5));
        view.learn(leader("c", 4));
        assertEquals(Optional.of(leader("a", 5)), view.leaderOf("1"));
        view.learn(leader("d", 6));
        assertEquals(Optional.of(leader("d", 6)), view.leaderOf("1"));
        view.setLeader(leader("e", 2));
        assertEquals(Optional.of(leader("e", 2)), view.leaderOf("1"));
        view.removeLeader("1");
        assertEquals(Optional.empty(), view.leaderOf("1"));

        assertEquals(new HashRing(0, List.of()), view.ring());
        view.learn(new HashRing(2, List.of("1")));
        view.learn(new HashRing(2, List.of("2")));
        view.learn(new HashRing(1, List.of("3")));
        assertEquals(new HashRing(2, List.of("1")), view.ring());
        view.setRing(new HashRing(1, List.of("4")));
        assertEquals(new HashRing(1, List.of("4")), view.ring());
    }

    @Test
    void theDefaultMetricsDoNothing() {
        DelayMeshMetrics metrics = DelayMeshMetrics.NOOP;
        assertSame(metrics, DelayMeshMetrics.NOOP);
        metrics.submitted("test", "created");
        metrics.deliveryStarted("test", Duration.ZERO);
        metrics.deliveryFinished("test", "success", Duration.ZERO);
        metrics.leaseRecovered(1);
        metrics.reconcileRecovered(1);
        metrics.controllerElected();
        metrics.leaderSwitched("planned", Duration.ZERO);
        metrics.takeoverLoaded(Duration.ZERO);
        metrics.dependencyCalled("redis", "create", "ok", Duration.ZERO);
        for (DelayMeshMetrics.Gauge gauge : DelayMeshMetrics.Gauge.values()) {
            DelayMeshMetrics.Registration registration =
                    metrics.gauge(
                            gauge,
                            "",
                            () -> {
                                throw new AssertionError("must not be read");
                            });
            registration.close();
            registration.close();
        }
    }
}
