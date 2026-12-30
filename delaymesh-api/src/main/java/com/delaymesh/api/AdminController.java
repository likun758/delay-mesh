// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.AdminApi;
import com.delaymesh.api.generated.model.Attempt;
import com.delaymesh.api.generated.model.Cluster;
import com.delaymesh.api.generated.model.ClusterNode;
import com.delaymesh.api.generated.model.Message;
import com.delaymesh.api.generated.model.MessageDetail;
import com.delaymesh.api.generated.model.MessageList;
import com.delaymesh.api.generated.model.MessageStatus;
import com.delaymesh.api.generated.model.RedeliverRequest;
import com.delaymesh.api.generated.model.RedeliverResponse;
import com.delaymesh.api.generated.model.RedeliverResult;
import com.delaymesh.api.generated.model.ShrinkRequest;
import com.delaymesh.api.generated.model.ShrinkResponse;
import com.delaymesh.api.generated.model.TimeWheel;
import com.delaymesh.api.generated.model.TimeWheelList;
import com.delaymesh.common.AdminService;
import com.delaymesh.common.AdminService.RedeliverItem;
import com.delaymesh.common.AdminService.TimeWheelInfo;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.ClusterSnapshot.NodeView;
import com.delaymesh.common.ClusterSnapshot.TimeWheelView;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.MessageService;
import com.delaymesh.spi.storage.MessageQueries.AttemptRecord;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.TimeWheelStat;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.util.List;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;

/** The admin API. Everything that changes something is logged, whether it succeeds or not. */
@RestController
final class AdminController implements AdminApi {
    static final String UNSUPPORTED = "X-DelayMesh-Unsupported";
    private static final Logger LOG = LoggerFactory.getLogger(AdminController.class);

    private final AdminService admin;
    private final MessageService messages;
    private final Clock clock;
    private final HttpServletRequest currentRequest;

    /**
     * @param currentRequest stands for the request that the calling thread processes
     */
    AdminController(
            AdminService admin,
            MessageService messages,
            Clock clock,
            HttpServletRequest currentRequest) {
        this.admin = admin;
        this.messages = messages;
        this.clock = clock;
        this.currentRequest = currentRequest;
    }

    @Override
    public ResponseEntity<MessageList> listMessages(
            Long from,
            Long to,
            MessageStatus status,
            String sinkType,
            String businessTag,
            Integer limit,
            String cursor,
            String requestId) {
        MessageQuery query =
                ListRequests.from(
                        from,
                        to,
                        status == null ? null : toStatus(status),
                        sinkType,
                        businessTag,
                        limit,
                        cursor,
                        clock.millis());
        MessagePage page = admin.list(query);
        return okWithQueries()
                .body(
                        new MessageList(
                                page.items().stream().map(MessageResponses::toMessage).toList(),
                                ListRequests.nextCursor(query, page),
                                page.next() != null));
    }

    private static com.delaymesh.spi.MessageStatus toStatus(MessageStatus status) {
        return com.delaymesh.spi.MessageStatus.valueOf(status.name());
    }

    /** Tells the caller if a list is only empty because the storage plugin has no queries. */
    private ResponseEntity.BodyBuilder okWithQueries() {
        ResponseEntity.BodyBuilder response = ResponseEntity.ok();
        return admin.supportsQueries() ? response : response.header(UNSUPPORTED, "message-queries");
    }

    @Override
    public ResponseEntity<MessageDetail> getMessageDetail(String messageId, String requestId) {
        AdminService.MessageDetail detail =
                admin.detail(messageId).orElseThrow(MessageResponses::notFound);
        return okWithQueries()
                .body(
                        new MessageDetail(
                                MessageResponses.toMessage(detail.state()),
                                detail.attempts().stream()
                                        .map(AdminController::toAttempt)
                                        .toList()));
    }

    private static Attempt toAttempt(AttemptRecord attempt) {
        return new Attempt(
                attempt.attempt(),
                attempt.startedAt(),
                attempt.finishedAt(),
                attempt.result(),
                attempt.errorCode(),
                attempt.errorSummary());
    }

    @Override
    public ResponseEntity<Message> cancelMessageByAdmin(String messageId, String requestId) {
        try {
            Message cancelled = MessageResponses.toMessage(messages.cancel(messageId));
            log("admin.cancelled", "cancelled", "message_id", messageId);
            return ResponseEntity.ok(cancelled);
        } catch (DelayMeshException e) {
            log("admin.cancelled", e.code().name(), "message_id", messageId);
            throw e;
        }
    }

    @Override
    public ResponseEntity<RedeliverResponse> redeliverMessages(
            RedeliverRequest request, String requestId) {
        List<RedeliverItem> items = admin.redeliver(request.getMessageIds());
        for (RedeliverItem item : items) {
            String result = item.error() == null ? "redelivered" : item.error().name();
            log("admin.redelivered", result, "message_id", item.messageId());
        }
        return ResponseEntity.ok(
                new RedeliverResponse(items.stream().map(AdminController::toResult).toList()));
    }

    private static RedeliverResult toResult(RedeliverItem item) {
        return item.error() == null
                ? new RedeliverResult(
                        item.messageId(), RedeliverResult.ResultEnum.REDELIVERED, null)
                : new RedeliverResult(
                        item.messageId(), RedeliverResult.ResultEnum.REJECTED, item.error().name());
    }

    @Override
    public ResponseEntity<TimeWheelList> listTimeWheels(String requestId) {
        AdminService.TimeWheelList list = admin.timeWheels();
        return ResponseEntity.ok(
                new TimeWheelList(
                        list.updatedAt(),
                        list.connected(),
                        list.items().stream().map(AdminController::toTimeWheel).toList()));
    }

    private static TimeWheel toTimeWheel(TimeWheelInfo info) {
        TimeWheelView view = info.view();
        return new TimeWheel(
                view.twId(),
                view.leader().orElse(null),
                view.follower().orElse(null),
                view.epoch(),
                view.status(),
                view.lifecycle().name().toLowerCase(Locale.ROOT),
                info.stat().map(TimeWheelStat::pending).orElse(null),
                info.stat().map(TimeWheelStat::inflight).orElse(null));
    }

    @Override
    public ResponseEntity<ShrinkResponse> shrinkTimeWheels(
            ShrinkRequest request, String requestId) {
        try {
            List<String> twIds = admin.shrink(request.getNodeCount());
            log("admin.shrunk", "shrunk", "tw_ids", twIds);
            return ResponseEntity.ok(new ShrinkResponse(twIds));
        } catch (DelayMeshException e) {
            log("admin.shrunk", e.code().name(), "tw_ids", List.of());
            throw e;
        }
    }

    @Override
    public ResponseEntity<Cluster> getCluster(String requestId) {
        ClusterSnapshot cluster = admin.cluster();
        return ResponseEntity.ok(
                new Cluster(
                        cluster.updatedAt(),
                        cluster.connected(),
                        cluster.controller().orElse(null),
                        cluster.nodes().stream().map(AdminController::toNode).toList()));
    }

    private static ClusterNode toNode(NodeView node) {
        return new ClusterNode(
                node.endpoint().nodeId(),
                node.endpoint().host(),
                node.status(),
                node.startedAt(),
                node.leaders(),
                node.followers());
    }

    private void log(String event, String result, String objectName, Object object) {
        LOG.atInfo()
                .addKeyValue("event", event)
                .addKeyValue("request_id", RequestIdFilter.idOf(currentRequest))
                .addKeyValue("result", result)
                .addKeyValue(objectName, object)
                .log("An administrator has requested a change");
    }
}
