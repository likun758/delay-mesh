// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.api.generated.model.Attempt;
import com.delaymesh.api.generated.model.MessageList;
import com.delaymesh.api.generated.model.RedeliverRequest;
import com.delaymesh.api.generated.model.RedeliverResult;
import com.delaymesh.api.generated.model.ShrinkRequest;
import com.delaymesh.api.generated.model.TimeWheel;
import com.delaymesh.common.AdminService;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.MessageStatus;
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageQueries.Position;
import com.delaymesh.spi.storage.MessageState;
import com.delaymesh.spi.storage.TimeWheelStat;
import jakarta.servlet.http.HttpServletRequest;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;

class AdminControllerTest implements AdminService {
    private static final MessageState STATE =
            new MessageState(
                    MessageRef.of("1", 42),
                    MessageStatus.FAILED,
                    "test",
                    "internal",
                    null,
                    1,
                    2,
                    3,
                    null,
                    4,
                    null,
                    5,
                    null,
                    null,
                    null,
                    null,
                    null);

    private boolean supportsQueries = true;
    private MessagePage page = new MessagePage(List.of(), null);
    private ErrorCode shrinkError;

    private final AdminController controller =
            new AdminController(this, noMessages(), Clock.systemUTC(), request());

    /** Nothing here uses the business operations. */
    private static MessageService noMessages() {
        return stub(MessageService.class);
    }

    private static HttpServletRequest request() {
        return stub(HttpServletRequest.class);
    }

    private static <T> T stub(Class<T> type) {
        return type.cast(
                Proxy.newProxyInstance(
                        type.getClassLoader(),
                        new Class<?>[] {type},
                        (proxy, method, arguments) -> null));
    }

    @Override
    public boolean supportsQueries() {
        return supportsQueries;
    }

    @Override
    public MessagePage list(MessageQuery query) {
        return page;
    }

    @Override
    public Optional<AdminService.MessageDetail> detail(String messageId) {
        return Optional.of(
                new AdminService.MessageDetail(
                        STATE,
                        supportsQueries
                                ? List.of(new AttemptRecord(1, null, 9, "interrupted", null, null))
                                : List.of()));
    }

    @Override
    public List<RedeliverItem> redeliver(List<String> messageIds) {
        return List.of(
                new RedeliverItem(messageIds.get(0), null),
                new RedeliverItem(messageIds.get(1), ErrorCode.MESSAGE_NOT_FOUND));
    }

    @Override
    public AdminService.TimeWheelList timeWheels() {
        ClusterSnapshot.TimeWheelView view =
                new ClusterSnapshot.TimeWheelView(
                        "1",
                        Optional.of("a"),
                        Optional.empty(),
                        7,
                        "running",
                        TimeWheelLifecycle.ACTIVE);
        return new AdminService.TimeWheelList(
                5,
                false,
                List.of(
                        new TimeWheelInfo(view, Optional.empty()),
                        new TimeWheelInfo(view, Optional.of(new TimeWheelStat(3, 4, 0)))));
    }

    @Override
    public ClusterSnapshot cluster() {
        return new ClusterSnapshot(5, true, Optional.empty(), List.of(), List.of());
    }

    @Override
    public List<String> shrink(int nodeCount) {
        if (shrinkError != null) {
            throw new DelayMeshException(shrinkError, "failed");
        }
        return List.of("7");
    }

    private ResponseEntity<MessageList> list() {
        return controller.listMessages(null, null, null, null, null, 20, null, null);
    }

    @Test
    void tellsThatTheStorageHasNoQueries() {
        supportsQueries = false;
        ResponseEntity<MessageList> list = list();
        assertEquals(200, list.getStatusCode().value());
        assertEquals("message-queries", list.getHeaders().getFirst("X-DelayMesh-Unsupported"));
        assertEquals(List.of(), list.getBody().getItems());
        assertFalse(list.getBody().getHasMore());
        var detail = controller.getMessageDetail("1-42", null);
        assertEquals(200, detail.getStatusCode().value());
        assertEquals("message-queries", detail.getHeaders().getFirst("X-DelayMesh-Unsupported"));
        assertEquals("1-42", detail.getBody().getMessage().getMessageId());
        assertEquals(List.of(), detail.getBody().getAttempts());
    }

    @Test
    void returnsPages() {
        page = new MessagePage(List.of(STATE), new Position(2, "1-42"));
        ResponseEntity<MessageList> list = list();
        assertNull(list.getHeaders().getFirst("X-DelayMesh-Unsupported"));
        assertEquals("1-42", list.getBody().getItems().getFirst().getMessageId());
        assertTrue(list.getBody().getHasMore());
        assertFalse(list.getBody().getNextCursor().isEmpty());
        page = new MessagePage(List.of(STATE), null);
        assertFalse(list().getBody().getHasMore());
        assertNull(list().getBody().getNextCursor());
    }

    @Test
    void returnsInterruptedAttempts() {
        Attempt attempt =
                controller.getMessageDetail("1-42", null).getBody().getAttempts().getFirst();
        assertEquals("interrupted", attempt.getResult());
        assertNull(attempt.getStartedAt());
        assertEquals(9, attempt.getFinishedAt());
    }

    @Test
    void reportsEachRedelivery() {
        List<RedeliverResult> results =
                controller
                        .redeliverMessages(new RedeliverRequest(List.of("1-1", "x")), null)
                        .getBody()
                        .getResults();
        assertEquals("redelivered", results.get(0).getResult().getValue());
        assertNull(results.get(0).getErrorCode());
        assertEquals("rejected", results.get(1).getResult().getValue());
        assertEquals("x", results.get(1).getMessageId());
        assertEquals("MESSAGE_NOT_FOUND", results.get(1).getErrorCode());
    }

    @Test
    void showsTimeWheelsWithoutNumbers() {
        List<TimeWheel> items = controller.listTimeWheels(null).getBody().getItems();
        assertEquals("active", items.get(0).getLifecycle());
        assertNull(items.get(0).getFollower());
        assertNull(items.get(0).getPending());
        assertNull(items.get(0).getInflight());
        assertEquals(3, items.get(1).getPending());
        assertEquals(4, items.get(1).getInflight());
    }

    @Test
    void shrinks() {
        assertEquals(
                List.of("7"),
                controller.shrinkTimeWheels(new ShrinkRequest(1), null).getBody().getTwIds());
        shrinkError = ErrorCode.NODE_COUNT_MISMATCH;
        assertEquals(
                ErrorCode.NODE_COUNT_MISMATCH,
                assertThrows(
                                DelayMeshException.class,
                                () -> controller.shrinkTimeWheels(new ShrinkRequest(1), null))
                        .code());
    }
}
