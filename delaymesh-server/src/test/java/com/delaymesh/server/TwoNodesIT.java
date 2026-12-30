// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static com.delaymesh.server.TestNode.field;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NotControllerException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * Two nodes: the first one leads all time wheels until they are balanced after 30 seconds, so the
 * second one has to forward everything.
 */
class TwoNodesIT {
    private static TestServices services;
    private static TestNode leader;
    private static TestNode other;

    @BeforeAll
    static void start() {
        services = new TestServices();
        leader = new TestNode(services, "two-nodes", "node-1").start();
        other = new TestNode(services, "two-nodes", "node-2").start();
    }

    @AfterAll
    static void stop() {
        for (AutoCloseable closeable : new AutoCloseable[] {other, leader, services}) {
            if (closeable != null) {
                assertDoesNotThrow(closeable::close);
            }
        }
    }

    private static String location(HttpResponse<String> response) {
        return response.headers().firstValue("Location").orElseThrow();
    }

    @Test
    void everyNodeAcceptsEveryRequest() {
        for (List<TestNode> nodes : List.of(List.of(leader, other), List.of(other, leader))) {
            HttpResponse<String> created = nodes.get(0).submit(TestNode.BODY, null);
            assertEquals(201, created.statusCode(), created.body());
            String path = location(created);
            assertEquals("pending", field(nodes.get(1).find(path), "status"));
            assertEquals("cancelled", field(nodes.get(1).cancel(path), "status"));
            assertEquals(409, nodes.get(0).cancel(path).statusCode());
        }
    }

    @Test
    void administratorsSeeTheClusterOnEveryNode() {
        for (TestNode node : List.of(leader, other)) {
            TestNode.await(() -> node.admin().snapshot().nodes().size() == 2);
            ClusterSnapshot snapshot = node.admin().snapshot();
            assertTrue(snapshot.connected());
            assertEquals(Optional.of("node-1"), snapshot.controller());
            assertFalse(snapshot.timeWheels().isEmpty());
        }
        NotControllerException e =
                assertThrows(NotControllerException.class, () -> other.admin().shrink(2));
        assertEquals("node-1", e.controller().orElseThrow().nodeId());
        NodeCountMismatchException wrong =
                assertThrows(NodeCountMismatchException.class, () -> leader.admin().shrink(1));
        assertEquals(2, wrong.actual());
    }

    @Test
    void createsOneMessageForConcurrentRequestsWithTheSameKey() {
        List<HttpResponse<String>> responses =
                IntStream.range(0, 40)
                        .parallel()
                        .mapToObj(i -> (i % 2 == 0 ? leader : other).submit(TestNode.BODY, "same"))
                        .toList();
        assertEquals(1, responses.stream().filter(r -> r.statusCode() == 201).count());
        assertEquals(39, responses.stream().filter(r -> r.statusCode() == 200).count());
        Set<String> locations =
                responses.stream().map(TwoNodesIT::location).collect(Collectors.toSet());
        assertEquals(1, locations.size());
        assertEquals(200, other.cancel(locations.iterator().next()).statusCode());
        HttpResponse<String> repeated = other.submit(TestNode.BODY, "same");
        assertEquals(200, repeated.statusCode());
        assertEquals("cancelled", field(repeated, "status"));
    }

    /** A node may lead time wheels as soon as it is registered, before its start is complete. */
    @Test
    void handsOverAfterAFailedStart() throws IOException {
        TestNode failing = new TestNode(services, "two-nodes", "node-3");
        Logger logger = (Logger) LoggerFactory.getLogger(Node.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try (ServerSocket used =
                new ServerSocket(Integer.parseInt(failing.settings.get("DELAYMESH_HTTP_PORT")))) {
            assertTrue(used.isBound());
            assertThrows(RuntimeException.class, failing::start);
        } finally {
            logger.detachAppender(appender);
        }
        List<String> handovers =
                List.copyOf(appender.list).stream()
                        .map(ILoggingEvent::getFormattedMessage)
                        .filter(message -> message.contains("handed over"))
                        .toList();
        assertEquals(1, handovers.size(), handovers::toString);
        assertTrue(handovers.getFirst().startsWith("The time wheels are handed over"));
    }

    @Test
    void eachPortHasItsOwnPaths() {
        assertEquals("{\"status\":\"up\"}", leader.management("/health").body());
        for (HttpResponse<String> response :
                List.of(
                        leader.find("/ready"),
                        leader.find("/error"),
                        leader.find("/api/v1/../../ready"),
                        leader.management("/api/v1/messages/1-5"))) {
            assertEquals(404, response.statusCode());
            assertEquals("INVALID_ARGUMENT", field(response, "code"));
            assertEquals(
                    response.headers().firstValue("X-Request-Id").orElseThrow(),
                    field(response, "request_id"));
        }
    }

    @Test
    void reportsErrors() {
        HttpResponse<String> empty = leader.submit("", null);
        assertEquals(400, empty.statusCode(), empty.body());
        HttpResponse<String> unsupported =
                leader.submit(TestNode.BODY.replace("\"test\"", "\"none\""), null);
        assertEquals(400, unsupported.statusCode());
        assertTrue(field(unsupported, "message").contains("sink_type"));
        assertEquals(404, leader.find("/api/v1/messages/1-5").statusCode());
    }
}
