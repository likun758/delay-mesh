// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.storage.StoragePlugin;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Check 1: the HTTP API of a node, sections 4.1, 5.1 and 6.1. */
class ApiTest {
    private static final String TEST = "'sink_type':'test','sink_config':{'destination':'a'}";
    private static final String VALID = "'delay_seconds':60," + TEST;
    private static final Node NODE =
            new Node(Node.cluster(), "node-1")
                    .with("DELAYMESH_SINK_PICKY_SINK_MAX_SIZE", "5")
                    .with("DELAYMESH_SINK_PICKY_SINK_EMPTY", "")
                    .with("DELAYMESH_SINK_OTHER_X", "6");

    @BeforeAll
    static void start() {
        NODE.start().ready();
    }

    @AfterAll
    static void stop() {
        NODE.close();
    }

    private static String json(String fields) {
        return "{" + fields.replace('\'', '"') + "}";
    }

    private static Node.Reply submit(String fields) {
        return NODE.submit(json(fields));
    }

    @Test
    void submitsFindsAndCancels() {
        assertTrue(OpenApi.version().toString().startsWith("3.0."));
        long before = System.currentTimeMillis();
        Node.Reply created = submit(VALID + ",'business_tag':'订单','payload':'AAEC'");
        long after = System.currentTimeMillis();
        assertEquals(201, created.status());
        String id = created.text("message_id");
        assertEquals("pending", created.text("status"));
        long deliverAt = created.body().get("deliver_at").longValue();
        assertTrue(deliverAt >= before + 60_000 && deliverAt <= after + 60_000);
        assertEquals(
                "/api/v1/messages/" + id,
                created.response().headers().firstValue("Location").orElseThrow());

        Node.Reply found = NODE.find(id);
        assertEquals(200, found.status());
        assertEquals(id, found.text("message_id"));
        assertEquals("pending", found.text("status"));
        assertEquals("test", found.text("sink_type"));
        assertEquals("订单", found.text("business_tag"));
        assertEquals(deliverAt - 60_000, found.body().get("created_at").longValue());
        assertEquals(deliverAt, found.body().get("deliver_at").longValue());
        assertEquals(deliverAt, found.body().get("next_attempt_at").longValue());
        assertEquals(0, found.body().get("retry_count").intValue());
        assertTrue(found.body().get("delivered_at").isNull());
        assertTrue(found.body().get("last_error").isNull());
        Set<String> fields = new TreeSet<>(found.body().propertyNames());
        assertEquals(
                Set.of(
                        "message_id",
                        "status",
                        "sink_type",
                        "business_tag",
                        "created_at",
                        "deliver_at",
                        "next_attempt_at",
                        "delivered_at",
                        "retry_count",
                        "last_error"),
                fields);

        Node.Reply cancelled = NODE.cancel(id);
        assertEquals(200, cancelled.status());
        assertEquals("cancelled", cancelled.text("status"));
        assertEquals("cancelled", NODE.find(id).text("status"));
        Node.Reply again = NODE.cancel(id);
        Node.fails(409, "MESSAGE_STATE_CONFLICT", again);
        assertTrue(again.text("message").contains("cancelled"), again.text("message"));
    }

    @Test
    void fieldsWithoutAValueAreNull() {
        Node.Reply found = NODE.find(submit(VALID + ",'business_tag':null").text("message_id"));
        assertTrue(found.body().get("business_tag").isNull());
    }

    @Test
    void repeatsASubmission() {
        String body = json(VALID);
        Node.Reply first = NODE.submit(body, "a");
        Node.Reply second = NODE.submit(body, "a");
        assertEquals(201, first.status());
        assertEquals(200, second.status());
        assertEquals(first.body(), second.body());
        assertEquals(
                first.response().headers().firstValue("Location"),
                second.response().headers().firstValue("Location"));
        Node.fails(
                422,
                "IDEMPOTENCY_KEY_REUSED",
                NODE.submit(json("'delay_seconds':61," + TEST), "a"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "[]",
                "null",
                "{",
                "{} {}",
                "{'delay_seconds':60,'sink_type':'test','sink_config':{'destination':'a'}} x",
                "{" + VALID + ",'delay_seconds':60}",
                "{" + VALID + ",'unknown':1}",
                "{" + VALID + ",'deliver_at':1798000000000}",
                "{" + TEST + "}",
                "{" + TEST + ",'delay_seconds':null}",
                "{" + TEST + ",'delay_seconds':'60'}",
                "{" + TEST + ",'delay_seconds':60.0}",
                "{" + TEST + ",'delay_seconds':true}",
                "{" + TEST + ",'deliver_at':'1798000000000'}",
                "{'delay_seconds':60,'sink_config':{'destination':'a'}}",
                "{'delay_seconds':60,'sink_type':'test'}",
                "{'delay_seconds':60,'sink_type':'test','sink_config':null}",
                "{'delay_seconds':60,'sink_type':'test','sink_config':'{}'}",
                "{'delay_seconds':60,'sink_type':'test','sink_config':[]}",
                "{'delay_seconds':60,'sink_type':1,'sink_config':{'destination':'a'}}",
                "{'delay_seconds':60,'sink_type':'TEST','sink_config':{'destination':'a'}}",
                "{'delay_seconds':60,'sink_type':'none','sink_config':{'destination':'a'}}",
                "{" + VALID + ",'payload':'A'}",
                "{" + VALID + ",'payload':'AAE'}",
                "{" + VALID + ",'payload':'A-_A'}",
                "{" + VALID + ",'payload':'AAEC\\n'}",
                "{" + VALID + ",'payload':5}",
                "{" + VALID + ",'business_tag':''}",
                "{" + VALID + ",'business_tag':5}",
                "{" + VALID + "} {}",
                "{" + VALID + ",'business_tag':'a\\u0007'}"
            })
    void rejectsInvalidRequests(String body) {
        Node.fails(400, "INVALID_ARGUMENT", NODE.submit(body.replace('\'', '"')));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "'delay_seconds':0",
                "'delay_seconds':2592001",
                "'delay_seconds':99999999999999999999",
                "'deliver_at':1"
            })
    void rejectsTimesOutOfRange(String time) {
        Node.fails(400, "INVALID_DELIVER_AT", submit(time + "," + TEST));
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            quoteCharacter = '~',
            value = {
                "test | {} ",
                "test | {'destination':'a','unknown':1}",
                "test | {'destination':'a','destination':'b'}",
                "test | {'destination':5}",
                "test | {'destination':'a','fail_times':'1'}",
                "test | {'destination':'a','fail_times':1.5}",
                "test | {'destination':'a','permanent_failure':'true'}",
                "test | {'destination':'a','permanent_failure':1}",
                "test | {'destination':'a','fail_times':99999999999}",
            })
    void rejectsInvalidConfigurations(String type, String config) {
        Node.Reply reply =
                submit("'delay_seconds':60,'sink_type':'" + type + "','sink_config':" + config);
        // The body has a duplicate field, no matter how deep.
        String code =
                config.contains("'b'") && reply.text("code").equals("INVALID_ARGUMENT")
                        ? "INVALID_ARGUMENT"
                        : "INVALID_SINK_CONFIG";
        Node.fails(400, code, reply);
    }

    /** The numbers and the text get to the router as the caller has written them. */
    @Test
    void doesNotChangeTheConfiguration() {
        String body =
                "{\"delay_seconds\":600,\"sink_type\":\"picky-sink\",\"sink_config\":"
                        + RoutingTest.NUMBERS_AND_ESCAPES_CONFIG
                        + "}";
        assertEquals(201, NODE.submit(body, "exact").status());
        try (StoragePlugin storage =
                Services.storage(NODE.settings.get("DELAYMESH_CLUSTER_NAME"))) {
            assertEquals(
                    RoutingTest.NUMBERS_AND_ESCAPES,
                    storage.findIdempotency(Fixture.sha256("exact")).orElseThrow().fingerprint());
        }
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            quoteCharacter = '~',
            value = {
                "delay_seconds | {'delay_seconds':'Lm42','sink_type':'test','sink_config':{}}",
                "sink_type | {'delay_seconds':60,'sink_type':'Lm42','sink_config':{}}",
                "sink_config | {'delay_seconds':60,'sink_type':'test','sink_config':'Lm42'}",
                "payload | {'delay_seconds':60,'sink_type':'test','payload':'Lm42_',"
                        + "'sink_config':{'destination':'a'}}",
                "business_tag | {'delay_seconds':60,'sink_type':'test','business_tag':'Lm42\\u0007',"
                        + "'sink_config':{'destination':'a'}}"
            })
    void namesTheFieldButNotItsValue(String field, String body) {
        Node.Reply reply = NODE.submit(body.replace('\'', '"'));
        Node.fails(400, "INVALID_ARGUMENT", reply);
        assertTrue(reply.text("message").contains(field), reply.text("message"));
        assertFalse(reply.body().toString().contains("Lm42"), reply.text("message"));
    }

    /** More than the heap of the node, without a Content-Length. */
    @Timeout(60)
    @ParameterizedTest
    @CsvSource({
        "false, POST /api/v1/messages, application/json",
        "false, POST /api/v1/messages, application/x-www-form-urlencoded",
        "false, DELETE /api/v1/messages/1-1, application/x-www-form-urlencoded",
        "true, DELETE /health, application/x-www-form-urlencoded"
    })
    void doesNotKeepALargeBody(boolean management, String target, String type) throws IOException {
        int port = management ? NODE.managementPort : NODE.httpPort;
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(10_000);
            OutputStream out = socket.getOutputStream();
            String head =
                    target
                            + " HTTP/1.1\r\nHost: localhost\r\n"
                            + "Content-Type: "
                            + type
                            + "\r\n"
                            + "Transfer-Encoding: chunked\r\n\r\n";
            out.write(head.getBytes(StandardCharsets.US_ASCII));
            byte[] size = "100000\r\n".getBytes(StandardCharsets.US_ASCII);
            byte[] spaces = " ".repeat(0x100000).getBytes(StandardCharsets.US_ASCII);
            for (int i = 0; i < 600; i++) {
                out.write(size);
                out.write(spaces);
                out.write(size, 6, 2);
            }
        } catch (SocketException e) {
            assertTrue(NODE.alive(), "the node has closed the connection, which it may");
        }
        assertEquals(201, submit(VALID).status());
        assertFalse(NODE.log().contains("OutOfMemoryError"));
    }

    /** What the web server rejects itself. */
    @ParameterizedTest
    @ValueSource(strings = {"/api/v1/messages/%zz", "/api/v1/messages/a%2Fb", "/api/[x]"})
    void malformedRequestsRevealNothing(String path) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", NODE.httpPort)) {
            socket.setSoTimeout(10_000);
            String request =
                    "GET " + path + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            String response =
                    new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertTrue(response.startsWith("HTTP/1.1 4"), response);
            for (String word : new String[] {"Tomcat", "Exception", "\tat ", "Spring"}) {
                assertFalse(response.contains(word), response);
            }
        }
    }

    private static Node.Reply picky(String mode) {
        return submit(
                "'delay_seconds':60,'sink_type':'picky-sink','sink_config':{'mode':'"
                        + mode
                        + "','max_count':1,'text':'Lm42'}");
    }

    @Test
    void reportsWhatASinkSays() {
        assertEquals(201, picky("fine").status());
        Node.fails(400, "SINK_TARGET_NOT_ALLOWED", picky("forbidden"));
        Node.Reply broken = picky("broken");
        Node.fails(500, "INTERNAL_ERROR", broken);
        assertFalse(broken.body().toString().contains("Lm42"));
        assertFalse(NODE.log().contains("Lm42"), "the log contains the configuration");
    }

    @Test
    void sinksGetTheirSettings() {
        Node.Reply reply = picky("settings");
        Node.fails(400, "INVALID_SINK_CONFIG", reply);
        assertEquals(
                NODE.settings.get("DELAYMESH_CLUSTER_NAME") + "{max-size=5}",
                reply.text("message"));
    }

    private static String payload(int bytes) {
        return ",'payload':'" + Base64.getEncoder().encodeToString(new byte[bytes]) + "'";
    }

    @Test
    void limitsTheSizes() {
        assertEquals(201, submit(VALID + payload(0)).status());
        assertEquals(201, submit(VALID + payload(64 * 1024)).status());
        Node.fails(413, "PAYLOAD_TOO_LARGE", submit(VALID + payload(64 * 1024 + 1)));

        int limit = 128 * 1024;
        String body = json(VALID);
        assertEquals(201, NODE.submit(" ".repeat(limit - body.length()) + body).status());
        String large = " ".repeat(limit - body.length() + 1) + body;
        Node.fails(413, "PAYLOAD_TOO_LARGE", NODE.submit(large));
        // Without a Content-Length.
        HttpRequest chunked =
                NODE.request("/api/v1/messages")
                        .header("Content-Type", "application/json")
                        .POST(BodyPublishers.fromPublisher(BodyPublishers.ofString(large)))
                        .build();
        assertEquals(413, Node.send(chunked).statusCode());

        // The canonical form is {"destination":"..."}.
        String config = "'delay_seconds':60,'sink_type':'test','sink_config':{ 'destination':'%s'}";
        assertEquals(201, submit(config.formatted("a".repeat(16 * 1024 - 18))).status());
        Node.fails(
                400, "INVALID_SINK_CONFIG", submit(config.formatted("a".repeat(16 * 1024 - 17))));
        assertEquals(201, submit(VALID + ",'business_tag':'" + "单".repeat(128) + "'").status());
        Node.fails(
                400,
                "INVALID_ARGUMENT",
                submit(VALID + ",'business_tag':'" + "a".repeat(129) + "'"));
    }

    @Test
    void checksTheIdempotencyKey() {
        String body = json(VALID);
        assertEquals(201, NODE.submit(body, "!~".repeat(64)).status());
        for (String key : new String[] {"", "a b", "a".repeat(129)}) {
            Node.fails(400, "INVALID_ARGUMENT", NODE.submit(body, key));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"1-5", "x", "1", "0-1", "999999-5", "1-99999999999999999999"})
    void unknownMessagesDoNotExist(String id) {
        Node.fails(404, "MESSAGE_NOT_FOUND", NODE.find(id));
        Node.fails(404, "MESSAGE_NOT_FOUND", NODE.cancel(id));
    }

    @Test
    void otherFailuresHaveTheSameFormat() {
        HttpRequest.Builder text =
                NODE.request("/api/v1/messages")
                        .header("Content-Type", "text/plain")
                        .POST(BodyPublishers.ofString(json(VALID)));
        other(415, text);
        other(405, NODE.request("/api/v1/messages").PUT(BodyPublishers.noBody()));
        other(405, NODE.request("/api/v1/messages"));
        for (String path : new String[] {"/", "/ready", "/health", "/api/v1/none", "/error"}) {
            other(404, NODE.request(path));
        }
    }

    private static void other(int status, HttpRequest.Builder request) {
        HttpResponse<String> response = Node.send(request.build());
        assertEquals(status, response.statusCode(), response::body);
        String id = response.headers().firstValue("X-Request-Id").orElseThrow();
        assertTrue(response.body().contains("\"code\":\"INVALID_ARGUMENT\""), response::body);
        assertTrue(response.body().contains(id), response::body);
    }

    @Test
    void usesTheRequestIdOfTheCaller() {
        String valid = "Ab9._-" + "x".repeat(58);
        assertEquals(valid, requestId(valid));
        Set<String> generated = new TreeSet<>();
        for (String invalid : new String[] {null, "a b", "a".repeat(65), "<script>"}) {
            String id = requestId(invalid);
            assertNotEquals(invalid, id);
            assertTrue(id.matches("[A-Za-z0-9._-]{1,64}"), id);
            assertTrue(generated.add(id));
        }
    }

    private static String requestId(String sent) {
        HttpRequest.Builder request = NODE.request("/api/v1/messages/1-5");
        if (sent != null) {
            request.header("X-Request-Id", sent);
        }
        return Node.send(request.build()).headers().firstValue("X-Request-Id").orElseThrow();
    }

    /** Check 12. */
    @Test
    void theManagementPortOnlyHasTheHealthChecks() {
        assertEquals("{\"status\":\"up\"}", NODE.management("/health").body());
        assertEquals("{\"status\":\"ready\"}", NODE.management("/ready").body());
        HttpResponse<String> response = NODE.management("/api/v1/messages/1-5");
        assertEquals(404, response.statusCode());
        assertTrue(response.body().contains("INVALID_ARGUMENT"), response::body);
        assertTrue(response.headers().firstValue("X-Request-Id").isPresent());
    }
}
