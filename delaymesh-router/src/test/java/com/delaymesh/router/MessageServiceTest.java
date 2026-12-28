// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.router;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.rpc.LeaderRejectedException;
import com.delaymesh.rpc.LeaderRejectedException.Reason;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.TargetNotAllowedException;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Fault;
import com.delaymesh.testsupport.InMemoryStoragePlugin.Operation;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Tests the whole module. */
class MessageServiceTest {
    private static final long MAX_DELAY = Duration.ofDays(30).toMillis();

    private final Fixture fixture = new Fixture().withRemoteTimeWheels("1");
    private final List<String> submitted = new ArrayList<>();
    private final RouterModule module =
            new DefaultRouterModule(
                    fixture.storage,
                    fixture,
                    fixture.cluster,
                    fixture,
                    fixture.nodes,
                    recordingMetrics(),
                    fixture.clock,
                    fixture.nanoTime);
    private final MessageService service = module.messageService();

    private DelayMeshMetrics recordingMetrics() {
        return (DelayMeshMetrics)
                Proxy.newProxyInstance(
                        DelayMeshMetrics.class.getClassLoader(),
                        new Class<?>[] {DelayMeshMetrics.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("submitted")) {
                                submitted.add(arguments[0] + ":" + arguments[1]);
                            }
                            return null;
                        });
    }

    @AfterEach
    void close() {
        module.close();
    }

    private String submit() {
        return service.submit(Fixture.request(null)).messageId();
    }

    private void assertRejected(ErrorCode code, SubmitRequest request) {
        Fixture.assertFails(code, () -> service.submit(request));
    }

    private static SubmitRequest delay(long seconds, String key) {
        return new SubmitRequest(null, seconds, "test", "{}", new byte[0], null, key, null);
    }

    @Test
    void submitsFindsAndCancels() {
        TestTimeWheel wheel = fixture.lead("1");
        String id = submit();
        assertEquals(1, wheel.scheduled.size());
        assertEquals(MessageStatus.PENDING, service.find(id).orElseThrow().status());
        assertEquals(CancelResult.Type.CANCELLED, service.cancel(id).type());
        assertEquals(CancelResult.Type.STATE_CONFLICT, service.cancel(id).type());
        assertEquals(0, wheel.scheduled.size());
    }

    @Test
    void acceptsTheWholeRangeOfTimes() {
        fixture.lead("1");
        for (long delay : List.of(1_000L, MAX_DELAY)) {
            service.submit(Fixture.requestAt(Fixture.NOW + delay, null));
            assertEquals(
                    Fixture.NOW + delay, service.submit(delay(delay / 1_000, null)).deliverAt());
        }
    }

    @Test
    void rejectsTimesOutOfRange() {
        for (long time :
                List.of(
                        Long.MIN_VALUE,
                        Fixture.NOW + 999,
                        Fixture.NOW + MAX_DELAY + 1,
                        Long.MAX_VALUE)) {
            assertRejected(ErrorCode.INVALID_DELIVER_AT, Fixture.requestAt(time, null));
            assertRejected(ErrorCode.INVALID_DELIVER_AT, Fixture.requestAt(time, Fixture.KEY));
        }
        for (long seconds : List.of(Long.MIN_VALUE, 0L, 2_592_001L, Long.MAX_VALUE)) {
            assertRejected(ErrorCode.INVALID_DELIVER_AT, delay(seconds, null));
            assertRejected(ErrorCode.INVALID_DELIVER_AT, delay(seconds, Fixture.KEY));
        }
    }

    @Test
    void mapsTheFailuresOfSinks() {
        fixture.sinkFailure = new TargetNotAllowedException("url is not allowed");
        assertRejected(ErrorCode.SINK_TARGET_NOT_ALLOWED, Fixture.request(null));
        fixture.sinkFailure = new InvalidConfigException("url is missing");
        assertRejected(ErrorCode.INVALID_SINK_CONFIG, Fixture.request(null));

        fixture.sinkFailure = new IllegalStateException("s3cret");
        DelayMeshException e =
                assertThrows(DelayMeshException.class, () -> service.submit(Fixture.request(null)));
        assertEquals(ErrorCode.INTERNAL_ERROR, e.code());
        assertFalse(e.getMessage().contains("s3cret"));
    }

    @Test
    void limitsTheCanonicalConfiguration() {
        fixture.lead("1");
        String text = "x".repeat(16 * 1024 - "{\"a\":\"\"}".length());
        String largest = "{ \"a\": \"" + text + "\" }";
        assertTrue(service.submit(withConfig(largest)).created());
        assertRejected(ErrorCode.INVALID_SINK_CONFIG, withConfig(largest.replace("\" }", "y\" }")));
    }

    private static SubmitRequest withConfig(String config) {
        return new SubmitRequest(null, 1L, "test", config, new byte[0], null, null, null);
    }

    @Test
    void countsSubmissions() {
        fixture.lead("1");
        service.submit(Fixture.request(Fixture.KEY));
        service.submit(Fixture.request(Fixture.KEY));
        assertRejected(ErrorCode.INVALID_DELIVER_AT, delay(0, null));
        assertRejected(
                ErrorCode.INVALID_ARGUMENT,
                new SubmitRequest(null, 1L, "made-up", "{}", new byte[0], null, null, null));
        assertEquals(
                List.of(
                        "test:created",
                        "test:duplicate",
                        "test:invalid_deliver_at",
                        "unknown:invalid_argument"),
                submitted);
    }

    @Test
    void malformedIdsDoNotExist() {
        assertEquals(Optional.empty(), service.find("x"));
        assertEquals(CancelResult.Type.NOT_FOUND, service.cancel("x").type());
    }

    @Test
    void asksNoLeaderAboutAMessageThatDoesNotExist() {
        assertEquals(CancelResult.Type.NOT_FOUND, service.cancel("1-42").type());
        assertEquals(List.of(), fixture.nodes.calls);
    }

    @Test
    void reportsAnUnavailableStorage() {
        fixture.storage.failNext(Operation.FIND_STATE, Fault.UNAVAILABLE, 2);
        Fixture.assertFails(ErrorCode.STORAGE_UNAVAILABLE, () -> service.find("1-42"));
        Fixture.assertFails(ErrorCode.STORAGE_UNAVAILABLE, () -> service.cancel("1-42"));
    }

    @Test
    void mapsTheFailuresOfCancellations() {
        fixture.lead("1");
        String id = submit();
        fixture.withRemoteTimeWheels("1");

        fixture.nodes.onCancel(TestNodes.reject(Reason.CLOSED));
        assertEquals(CancelResult.Type.NOT_FOUND, service.cancel(id).type());
        fixture.nodes.onCancel(TestNodes.notReached());
        Fixture.assertFails(ErrorCode.LEADER_UNAVAILABLE, () -> service.cancel(id));
        fixture.nodes.onCancel(TestNodes.unknown());
        Fixture.assertFails(ErrorCode.STORAGE_UNAVAILABLE, () -> service.cancel(id));
        fixture.nodes.onCancel(TestNodes.reject(Reason.STORAGE_UNAVAILABLE));
        Fixture.assertFails(ErrorCode.STORAGE_UNAVAILABLE, () -> service.cancel(id));
    }

    @Test
    void executesTheCallsOfOtherNodesWithoutForwarding() {
        assertThrows(
                LeaderRejectedException.class,
                () ->
                        module.localOperations()
                                .create(Fixture.command(module.router().resolve("1-42"), null)));
        assertEquals(List.of(), fixture.nodes.calls);
    }
}
