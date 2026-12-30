// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.delaymesh.api.AccessTokens;
import com.delaymesh.api.ApiAccess;
import com.delaymesh.common.AdminService;
import com.delaymesh.common.ClusterSnapshot;
import com.delaymesh.common.DelayMeshException;
import com.delaymesh.common.ErrorCode;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.MessageQueries.MessagePage;
import com.delaymesh.spi.storage.MessageQueries.MessageQuery;
import com.delaymesh.spi.storage.MessageState;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.boot.tomcat.TomcatWebServer;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;

/** The real web server with both ports, but without the rest of a node. */
@Timeout(60)
class WebServerTest {
    private static final String FIND = "GET /api/v1/messages/1 HTTP/1.1\r\nHost: node\r\n\r\n";

    /** Shorter than the time after which the web server gives up reading a request. */
    private static final int ANSWER_TIMEOUT_MILLIS = 7_000;

    private static final String CONSOLE = "https://console.example";
    private static final String BUSINESS_TOKEN = "business-token-0123";
    private static final String ADMIN_TOKEN = "admin-token-01234567";

    private static final String REQUESTS = "delaymesh_http_request_duration_seconds_count";

    private final int managementPort = TestNode.freePort();
    private final int businessPort = TestNode.freePort();
    private RequestGate gate = new RequestGate();
    private final NodeMetrics metrics =
            new NodeMetrics(true, Tracing.start(new TelemetrySettings(null, 0, true)));
    private final CountDownLatch finding = new CountDownLatch(1);
    private final CountDownLatch mayFind = new CountDownLatch(1);
    private ApiAccess access =
            new ApiAccess(
                    new AccessTokens(List.of()), new AccessTokens(List.of()), Set.of(CONSOLE));
    private ConfigurableApplicationContext context;
    private BusinessPort business;

    @BeforeEach
    void start() {
        SpringApplication application = new SpringApplication(ServerConfiguration.class);
        application.setRegisterShutdownHook(false);
        application.addInitializers(this::initialize);
        // As if they were in the environment, which must not matter.
        context =
                application.run(
                        "--spring.mvc.formcontent.filter.enabled=true",
                        "--spring.mvc.hiddenmethod.filter.enabled=true",
                        "--spring.servlet.multipart.enabled=true",
                        "--spring.mvc.log-request-details=true",
                        "--logging.level.org.springframework.web=DEBUG");
        TomcatWebServer webServer =
                (TomcatWebServer) ((ServletWebServerApplicationContext) context).getWebServer();
        business = new BusinessPort(webServer.getTomcat(), gate);
        business.start(businessPort);
    }

    private void initialize(ConfigurableApplicationContext created) {
        ServerConfiguration.setManagementPort(created.getEnvironment(), managementPort);
        GenericApplicationContext target = (GenericApplicationContext) created;
        target.registerBean(MessageService.class, SlowMessages::new);
        target.registerBean(AdminService.class, NoCluster::new);
        target.registerBean(Clock.class, Clock::systemUTC);
        target.registerBean(ApiAccess.class, () -> access);
        target.registerBean(Readiness.class, Readiness::new);
        target.registerBean(NodeMetrics.class, () -> metrics);
        target.registerBean(
                RequestObserver.class, () -> new RequestObserver(managementPort, metrics));
        target.registerBean(PortFilter.class, () -> new PortFilter(managementPort, gate));
    }

    @AfterEach
    void stop() {
        mayFind.countDown();
        business.close();
        context.close();
        // The level would remain for the other tests.
        LoggingSystem.get(getClass().getClassLoader()).setLogLevel("org.springframework.web", null);
    }

    /** The effect cannot be tested, because it depends on the limit of the system. */
    @Test
    void manyNewConnectionsMayWait() {
        TomcatWebServer webServer =
                (TomcatWebServer) ((ServletWebServerApplicationContext) context).getWebServer();
        Object waiting =
                Arrays.stream(webServer.getTomcat().getService().findConnectors())
                        .filter(connector -> connector.getPort() == businessPort)
                        .findFirst()
                        .orElseThrow()
                        .getProperty("acceptCount");
        assertEquals("1024", String.valueOf(waiting));
    }

    /** Finds nothing. The message {@code slow} takes as long as the test wants. */
    private final class SlowMessages implements MessageService {
        @Override
        public SubmitResult submit(SubmitRequest request) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<MessageState> find(String messageId) {
            if (messageId.equals("slow")) {
                finding.countDown();
                try {
                    mayFind.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return Optional.empty();
        }

        @Override
        public CancelResult cancel(String messageId) {
            throw new UnsupportedOperationException();
        }
    }

    /** Has no messages and no storage that supports lists. */
    private static final class NoCluster implements AdminService {
        @Override
        public boolean supportsQueries() {
            return false;
        }

        @Override
        public MessagePage list(MessageQuery query) {
            return new MessagePage(List.of(), null);
        }

        @Override
        public Optional<MessageDetail> detail(String messageId) {
            return Optional.empty();
        }

        @Override
        public List<RedeliverItem> redeliver(List<String> messageIds) {
            return messageIds.stream()
                    .map(id -> new RedeliverItem(id, ErrorCode.MESSAGE_NOT_FOUND))
                    .toList();
        }

        @Override
        public TimeWheelList timeWheels() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ClusterSnapshot cluster() {
            return new ClusterSnapshot(5, true, Optional.empty(), List.of(), List.of());
        }

        @Override
        public List<String> shrink(int nodeCount) {
            throw new DelayMeshException(ErrorCode.NODE_COUNT_MISMATCH, "there are 3 nodes");
        }
    }

    /** A connection that the client keeps open. */
    private static final class Client implements AutoCloseable {
        private final Socket socket;
        private final InputStream input;

        Client(int port) throws IOException {
            socket = new Socket(InetAddress.getLoopbackAddress(), port);
            socket.setSoTimeout(ANSWER_TIMEOUT_MILLIS);
            input = new BufferedInputStream(socket.getInputStream());
        }

        void send(String text) throws IOException {
            socket.getOutputStream().write(text.getBytes(StandardCharsets.US_ASCII));
        }

        /**
         * Reads the status and the headers, and the body. Without a length, it ends with the
         * connection.
         */
        String receive() throws IOException {
            StringBuilder response = new StringBuilder();
            while (response.indexOf("\r\n\r\n") < 0) {
                int next = input.read();
                assertTrue(next >= 0, "closed after: " + response);
                response.append((char) next);
            }
            if (response.indexOf("HTTP/1.1 204 ") == 0) {
                return response.toString();
            }
            String length = "\r\nContent-Length: ";
            int start = response.indexOf(length);
            if (start >= 0) {
                int value = start + length.length();
                int count =
                        Integer.parseInt(
                                response.substring(value, response.indexOf("\r\n", value)));
                response.append(new String(input.readNBytes(count), StandardCharsets.US_ASCII));
            } else if (response.indexOf("\r\nTransfer-Encoding: chunked") >= 0) {
                while (response.indexOf("\r\n0\r\n\r\n") < 0) {
                    int next = input.read();
                    assertTrue(next >= 0, "closed after: " + response);
                    response.append((char) next);
                }
            } else {
                response.append(new String(input.readAllBytes(), StandardCharsets.US_ASCII));
            }
            return response.toString();
        }

        boolean isClosedByServer() throws IOException {
            return input.read() < 0;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    @Test
    void answersWithoutReadingForms() throws IOException {
        String form = "application/x-www-form-urlencoded";
        for (String method : List.of("PUT", "PATCH", "DELETE", "POST")) {
            assertAnswer(managementPort, method + " /health", form, "405");
            assertAnswer(managementPort, method + " /missing", form, "404");
        }
        assertAnswer(businessPort, "PUT /api/v1/messages", form, "405");
        assertAnswer(businessPort, "POST /api/v1/messages", form, "415");
        assertAnswer(businessPort, "POST /api/v1/missing", form, "404");
        String multipart = "multipart/form-data; boundary=x";
        assertAnswer(managementPort, "POST /health", multipart, "405");
        assertAnswer(businessPort, "POST /api/v1/messages", multipart, "415");
    }

    /** Sends only the beginning of the body, so an answer shows that nobody waits for the rest. */
    private static void assertAnswer(int port, String target, String type, String status)
            throws IOException {
        for (String length : List.of("Transfer-Encoding: chunked", "Content-Length: 100000000")) {
            try (Client client = new Client(port)) {
                client.send(
                        target
                                + " HTTP/1.1\r\nHost: node\r\nContent-Type: "
                                + type
                                + "\r\n"
                                + length
                                + "\r\n\r\n3\r\na=b\r\n");
                String response = client.receive();
                assertTrue(
                        response.startsWith("HTTP/1.1 " + status + " "), target + ": " + response);
            }
        }
    }

    @Test
    void answersOnOpenConnectionsWhileItStops() throws IOException, InterruptedException {
        try (Client slow = new Client(businessPort);
                Client kept = new Client(businessPort)) {
            kept.send(FIND);
            assertTrue(kept.receive().startsWith("HTTP/1.1 404 "));
            slow.send(FIND.replace("/1 ", "/slow "));
            finding.await();

            Thread closing = Thread.ofPlatform().start(business::close);
            TestNode.await(() -> !accepts(businessPort));
            kept.send(FIND);
            String rejected = kept.receive();
            assertTrue(rejected.startsWith("HTTP/1.1 503 "), rejected);
            assertTrue(rejected.contains("\r\nConnection: close\r\n"), rejected);
            assertTrue(rejected.contains("\r\nRetry-After: 1\r\n"), rejected);
            assertTrue(rejected.contains("\"NODE_NOT_READY\""), rejected);
            assertTrue(kept.isClosedByServer());

            mayFind.countDown();
            assertTrue(slow.receive().startsWith("HTTP/1.1 404 "));
            assertTrue(closing.join(Duration.ofSeconds(10)));
        }
    }

    /** Tomcat takes it for a failure that the port is closed while it waits for connections. */
    @Test
    void stopsWithoutAnErrorInTheLog() {
        QuietLoggers.install();
        Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        root.addAppender(appender);
        try {
            business.close();
            // Waits for the threads of the web server.
            context.close();
        } finally {
            root.detachAppender(appender);
        }
        List<String> errors =
                List.copyOf(appender.list).stream()
                        .filter(event -> event.getLevel() == Level.ERROR)
                        .map(ILoggingEvent::getFormattedMessage)
                        .toList();
        assertEquals(List.of(), errors);
    }

    private static boolean accepts(int port) {
        try (Client client = new Client(port)) {
            return client.socket.isConnected();
        } catch (IOException e) {
            return false;
        }
    }

    /** Whatever a client sends, it must not lead to more and more labels. */
    @Test
    void measuresTheRequestsOfClients() throws IOException {
        for (String target :
                List.of(
                        "GET /api/v1/messages/1",
                        "GET /api/v1/messages/2",
                        "GET /api/v1/missing-1",
                        "GET /api/v1/missing-2",
                        "GET /metrics",
                        "INVENTED /api/v1/missing-3")) {
            try (Client client = new Client(businessPort)) {
                client.send(target + " HTTP/1.1\r\nHost: node\r\n\r\n");
                assertTrue(client.receive().startsWith("HTTP/1.1 4"), target);
            }
        }
        try (Client client = new Client(managementPort)) {
            client.send("GET /metrics HTTP/1.1\r\nHost: node\r\n\r\n");
            String response = client.receive();
            assertTrue(response.startsWith("HTTP/1.1 200 "), response);
            assertTrue(response.contains("\r\nContent-Type: text/plain;version=0.0.4"), response);
        }

        // A client gets its response a moment before the request has ended.
        TestNode.await(() -> requests("method=\"other\",route=\"unknown\"") == 1);
        TestNode.await(() -> requests("method=\"GET\",route=\"unknown\"") == 3);
        TestNode.await(
                () -> requests("method=\"GET\",route=\"/api/v1/messages/{message_id}\"") == 2);
        assertEquals(
                3,
                metrics.scrape()
                        .lines()
                        .filter(line -> line.startsWith(REQUESTS + "{"))
                        .map(line -> line.replaceAll(",status=.*", ""))
                        .distinct()
                        .count());
    }

    private double requests(String labels) {
        return metrics.scrape()
                .lines()
                .filter(line -> line.startsWith(REQUESTS + "{" + labels))
                .mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' '))))
                .sum();
    }

    @Test
    void rejectsTooManyRequestsBeforeTheirBody() throws IOException {
        for (int i = 0; i < RequestGate.MAX_RUNNING; i++) {
            assertTrue(gate.enter());
        }
        try (Client client = new Client(businessPort)) {
            client.send(FIND);
            String rejected = client.receive();
            assertTrue(rejected.startsWith("HTTP/1.1 503 "), rejected);
            assertTrue(rejected.contains("\r\nRetry-After: 1\r\n"), rejected);
            assertTrue(rejected.contains("\"NODE_NOT_READY\""), rejected);
        }
        try (Client client = new Client(businessPort)) {
            client.send(
                    "POST /api/v1/messages HTTP/1.1\r\nHost: node\r\n"
                            + "Content-Type: application/json\r\nContent-Length: 100\r\n\r\n{");
            assertTrue(client.receive().startsWith("HTTP/1.1 503 "));
        } finally {
            for (int i = 0; i < RequestGate.MAX_RUNNING; i++) {
                gate.leave();
            }
        }
        try (Client client = new Client(businessPort)) {
            client.send(FIND);
            assertTrue(client.receive().startsWith("HTTP/1.1 404 "));
        }
    }

    private void requireTokens() {
        stop();
        // The other one no longer lets anything through.
        gate = new RequestGate();
        access =
                new ApiAccess(
                        new AccessTokens(List.of(BUSINESS_TOKEN)),
                        new AccessTokens(List.of("another-token-012345", ADMIN_TOKEN)),
                        Set.of(CONSOLE));
        start();
    }

    /** Sends a request without a body. */
    private static String answer(int port, String target, String... headers) throws IOException {
        try (Client client = new Client(port)) {
            StringBuilder request = new StringBuilder(target + " HTTP/1.1\r\nHost: node\r\n");
            for (String header : headers) {
                request.append(header).append("\r\n");
            }
            client.send(request + "\r\n");
            return client.receive();
        }
    }

    private static void assertStatus(int status, String response) {
        assertTrue(response.startsWith("HTTP/1.1 " + status + " "), response);
    }

    private static void assertUnauthorized(String response) {
        assertStatus(401, response);
        assertTrue(response.contains("\r\nWWW-Authenticate: Bearer\r\n"), response);
        assertTrue(response.contains("\r\nX-Request-Id: "), response);
        assertTrue(response.contains("\"UNAUTHORIZED\""), response);
    }

    @Test
    void eachApiHasItsOwnTokens() throws IOException {
        requireTokens();
        String business = "Authorization: Bearer " + BUSINESS_TOKEN;
        String admin = "Authorization: bearer " + ADMIN_TOKEN;
        String message = "GET /api/v1/messages/1";
        String cluster = "GET /admin/v1/cluster";
        assertStatus(404, answer(businessPort, message, business));
        assertStatus(200, answer(managementPort, cluster, admin));
        assertUnauthorized(answer(businessPort, message, admin));
        assertUnauthorized(answer(managementPort, cluster, business));
        for (String path : List.of("/admin/v1/missing", "/admin/v1/../../metrics", "/admin/v1//")) {
            assertUnauthorized(answer(managementPort, "GET " + path));
        }
        assertUnauthorized(answer(businessPort, "GET /api/v1/missing"));
        assertUnauthorized(answer(managementPort, "OPTIONS /admin/v1/cluster"));
        // Other spellings of the paths do not lead around the check.
        for (String path :
                List.of("//admin/v1/cluster", "/%61dmin/v1/cluster", "/admin;x/v1/cluster")) {
            assertStatus(404, answer(managementPort, "GET " + path));
        }
        for (String path : List.of("/health", "/metrics")) {
            assertStatus(200, answer(managementPort, "GET " + path));
        }
        assertStatus(503, answer(managementPort, "GET /ready"));
        String json = "application/json";
        assertAnswer(businessPort, "POST /api/v1/messages", json, "401");
        assertAnswer(managementPort, "POST /admin/v1/messages/redeliver", json, "401");
    }

    @Test
    void onlyKnownPagesCanUseTheAdminApi() throws IOException {
        requireTokens();
        String known = "Origin: " + CONSOLE;
        String unknown = "Origin: https://other.example";
        String allowed = "\r\nAccess-Control-Allow-Origin: " + CONSOLE + "\r\n";
        String token = "Authorization: Bearer " + ADMIN_TOKEN;
        String cluster = "GET /admin/v1/cluster";

        String page = answer(managementPort, cluster, known, token);
        assertStatus(200, page);
        assertTrue(page.contains(allowed), page);
        assertTrue(
                page.contains(
                        "\r\nAccess-Control-Expose-Headers:"
                                + " X-Request-Id, X-DelayMesh-Unsupported\r\n"),
                page);
        assertTrue(page.contains("\r\nVary: Origin\r\n"), page);
        assertFalse(page.contains("Allow-Credentials"), page);
        for (String error :
                List.of(
                        answer(managementPort, cluster, known),
                        answer(managementPort, "GET /admin/v1/missing", known, token),
                        answer(managementPort, "PUT /admin/v1/cluster", known, token))) {
            assertTrue(error.startsWith("HTTP/1.1 4"), error);
            assertTrue(error.contains(allowed), error);
            assertEquals(error.indexOf("\r\nVary: "), error.lastIndexOf("\r\nVary: "), error);
            assertTrue(error.contains("\r\nVary: Origin\r\n"), error);
            assertEquals(error.indexOf("Allow-Origin"), error.lastIndexOf("Allow-Origin"), error);
        }

        String other = answer(managementPort, cluster, unknown, token);
        assertStatus(200, other);
        assertFalse(other.contains("Access-Control"), other);
        String business = "Authorization: Bearer " + BUSINESS_TOKEN;
        assertFalse(
                answer(businessPort, "GET /api/v1/messages/1", known, business)
                        .contains("Access-Control"));
        assertFalse(answer(managementPort, "GET /health", known).contains("Access-Control"));
    }

    @Test
    void answersPreflightRequestsWithoutAToken() throws IOException {
        requireTokens();
        String method = "Access-Control-Request-Method: DELETE";
        String target = "OPTIONS /admin/v1/messages/1-1";
        String known = answer(managementPort, target, "Origin: " + CONSOLE, method);
        assertStatus(204, known);
        assertTrue(known.endsWith("\r\n\r\n"), known);
        assertTrue(known.contains("Access-Control-Allow-Origin: " + CONSOLE), known);
        assertTrue(known.contains("Access-Control-Allow-Methods: GET, POST, DELETE"), known);
        assertTrue(
                known.contains(
                        "Access-Control-Allow-Headers: Authorization, Content-Type, X-Request-Id"),
                known);
        String unknown = answer(managementPort, target, "Origin: https://other.example", method);
        assertStatus(204, unknown);
        assertFalse(unknown.contains("Access-Control"), unknown);
        assertFalse(
                answer(businessPort, "OPTIONS /api/v1/messages", "Origin: " + CONSOLE, method)
                        .contains("Access-Control"));
    }

    @Test
    void readsNoMoreThanTheLimitOfTheAdminApi() throws IOException {
        String target = "POST /admin/v1/messages/redeliver";
        assertAnswer(managementPort, target, "text/plain", "415");
        String json = "Content-Type: application/json";
        try (Client client = new Client(managementPort)) {
            client.send(target + " HTTP/1.1\r\nHost: node\r\n" + json + "\r\n");
            client.send("Content-Length: 16385\r\n\r\n" + " ".repeat(16_385));
            assertStatus(413, client.receive());
        }
        assertStatus(400, answer(managementPort, target, json, "Content-Length: 0"));
        for (String query : List.of("status=unknown", "from=x", "limit=0", "from=2&to=2")) {
            String response = answer(managementPort, "GET /admin/v1/messages?" + query);
            assertStatus(400, response);
            assertTrue(response.contains("\"INVALID_ARGUMENT\""), response);
        }
        String cursor = answer(managementPort, "GET /admin/v1/messages?cursor=x");
        assertStatus(400, cursor);
        assertTrue(cursor.contains("\"INVALID_CURSOR\""), cursor);
        String list = answer(managementPort, "GET /admin/v1/messages?status=failed");
        assertStatus(200, list);
        assertTrue(list.contains("\r\nX-DelayMesh-Unsupported: message-queries\r\n"), list);
    }

    @Test
    void logsWhatAdministratorsDo() throws IOException {
        try (RecordedLogs logs = new RecordedLogs();
                Client client = new Client(managementPort)) {
            client.send(
                    "POST /admin/v1/messages/redeliver HTTP/1.1\r\nHost: node\r\n"
                            + "X-Request-Id: r-1\r\nContent-Type: application/json\r\n"
                            + "Content-Length: 21\r\n\r\n{\"message_ids\":[\"x\"]}");
            assertStatus(200, client.receive());
            assertEquals(
                    Map.of(
                            "event",
                            "admin.redelivered",
                            "request_id",
                            "r-1",
                            "result",
                            "MESSAGE_NOT_FOUND",
                            "message_id",
                            "x"),
                    logs.of("admin.redelivered").getFirst().fields());
            client.send(
                    "POST /admin/v1/timewheels/shrink HTTP/1.1\r\nHost: node\r\n"
                            + "X-Request-Id: r-2\r\nContent-Type: application/json\r\n"
                            + "Content-Length: 16\r\n\r\n{\"node_count\":2}");
            assertStatus(409, client.receive());
            assertEquals(
                    Map.of(
                            "event",
                            "admin.shrunk",
                            "request_id",
                            "r-2",
                            "result",
                            "NODE_COUNT_MISMATCH",
                            "tw_ids",
                            List.of()),
                    logs.of("admin.shrunk").getFirst().fields());
        }
    }
}
