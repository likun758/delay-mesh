// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.delaymesh.common.MessageService;
import com.delaymesh.common.SubmitRequest;
import com.delaymesh.common.SubmitResult;
import com.delaymesh.spi.storage.CancelResult;
import com.delaymesh.spi.storage.MessageState;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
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

    private static final String REQUESTS = "delaymesh_http_request_duration_seconds_count";

    private final int managementPort = TestNode.freePort();
    private final int businessPort = TestNode.freePort();
    private final RequestGate gate = new RequestGate();
    private final NodeMetrics metrics =
            new NodeMetrics(true, Tracing.start(new TelemetrySettings(null, 0, true)));
    private final CountDownLatch finding = new CountDownLatch(1);
    private final CountDownLatch mayFind = new CountDownLatch(1);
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
}
