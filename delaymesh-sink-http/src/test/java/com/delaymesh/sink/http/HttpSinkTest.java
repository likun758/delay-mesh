// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.DeliveryResult.Type;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import okhttp3.ConnectionPool;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class HttpSinkTest {
    private static final long NOW = 1_750_000_000_000L;
    private static final String TRACE = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    /** Long enough for a busy computer. */
    private static final int LONG = 30_000;

    private record Context(Map<String, String> config) implements PluginContext {
        @Override
        public String clusterName() {
            return "test";
        }

        @Override
        public Clock clock() {
            return Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC);
        }
    }

    private final Map<String, List<String>> names = new ConcurrentHashMap<>();
    private final TestReceiver receiver = new TestReceiver();
    private final HttpSink sink = create(Map.of("allow-loopback", "true"));

    HttpSinkTest() throws IOException {}

    @AfterEach
    void close() throws IOException {
        sink.close();
        receiver.close();
    }

    private HttpSink create(Map<String, String> settings) {
        HttpSink created = new HttpSink(this::find);
        created.init(new Context(settings));
        return created;
    }

    private InetAddress[] find(String name) throws UnknownHostException {
        List<String> addresses = names.get(name);
        if (addresses == null) {
            throw new UnknownHostException(name);
        }
        return addresses.stream().map(Addresses::parse).toArray(InetAddress[]::new);
    }

    private static DeliveryRequest request(String payload) {
        return new DeliveryRequest("3-7", 2, NOW - 1_000, payload.getBytes(UTF_8), TRACE);
    }

    private DeliveryResult deliver(String url, int timeoutMs) {
        return sink.deliver(request("{}"), new HttpSinkConfig(url, null, null, timeoutMs));
    }

    private void assertDelivered(String code) {
        assertEquals(code, deliver(receiver.url(), LONG).errorCode());
    }

    private static String response(int status, String more) {
        return "HTTP/1.1 " + status + " Status\r\n" + more + "Content-Length: 0\r\n\r\n";
    }

    @Test
    void isFoundByTheServiceLoader() {
        Sink<?> found = ServiceLoader.load(Sink.class).findFirst().orElseThrow();
        assertInstanceOf(HttpSink.class, found);
        assertEquals("http", found.type());
        assertEquals(HttpSinkConfig.class, found.configType());
    }

    @ParameterizedTest
    @CsvSource({
        "200, SUCCESS",
        "204, SUCCESS",
        "299, SUCCESS",
        "101, PERMANENT_FAILURE",
        "300, PERMANENT_FAILURE",
        "302, PERMANENT_FAILURE",
        "308, PERMANENT_FAILURE",
        "400, PERMANENT_FAILURE",
        "401, PERMANENT_FAILURE",
        "407, PERMANENT_FAILURE",
        "408, RETRYABLE_FAILURE",
        "421, PERMANENT_FAILURE",
        "429, RETRYABLE_FAILURE",
        "500, RETRYABLE_FAILURE",
        "503, RETRYABLE_FAILURE",
        "599, RETRYABLE_FAILURE",
        "600, PERMANENT_FAILURE"
    })
    void theStatusDecides(int status, Type type) {
        // OkHttp would like to send the request again after some of them.
        receiver.reply =
                TestReceiver.text(response(status, "Location: /other\r\nRetry-After: 0\r\n"));
        DeliveryResult result = deliver(receiver.url(), LONG);
        assertEquals(type, result.type());
        assertEquals(type == Type.SUCCESS ? null : "HTTP_" + status, result.errorCode());
        assertEquals(1, receiver.requests.size());
    }

    @Test
    void statusesBeforeTheFinalOneAreIgnored() {
        receiver.reply =
                TestReceiver.text(
                        "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Hints\r\n\r\n"
                                + response(404, ""));
        assertDelivered("HTTP_404");
    }

    @ParameterizedTest
    @ValueSource(ints = {204, 205})
    void aStatusCountsAlsoIfTheResponseIsWrong(int status) {
        receiver.reply =
                TestReceiver.text("HTTP/1.1 " + status + " Status\r\nContent-Length: 1\r\n\r\na");
        assertDelivered(null);
        assertEquals(1, receiver.requests.size());
    }

    /** OkHttp reports the status first, and then fails with an exception that is unchecked. */
    @Test
    void aStatusCountsAlsoIfTheClientFails() {
        List<String> messages = new ArrayList<>();
        for (int status : new int[] {200, 404}) {
            receiver.reply =
                    TestReceiver.text(
                            "HTTP/1.1 " + status + " s3cret\r\nContent-Length: -5\r\n\r\n");
            messages.addAll(logOf(() -> assertDelivered(status == 200 ? null : "HTTP_404")));
        }
        assertEquals(2, receiver.requests.size());
        assertEquals(
                List.of(
                        "WARNING Unexpected exception while sending an HTTP request:"
                                + " [java.lang.IllegalArgumentException]",
                        "WARNING Unexpected exception while sending an HTTP request:"
                                + " [java.lang.IllegalArgumentException]"),
                messages);
    }

    /** Otherwise it would stay open until the time limit of the request. */
    @Test
    void theConnectionIsClosedIfTheClientFails() throws InterruptedException {
        receiver.reply = TestReceiver.text("HTTP/1.1 200 S\r\nContent-Length: -5\r\n\r\n");
        assertDelivered(null);
        assertTrue(receiver.ended.tryAcquire(5, TimeUnit.SECONDS));
    }

    @ParameterizedTest
    @ValueSource(strings = {"-12", "000", "001", "+99", "099"})
    void aStatusBelow100IsNotHttp(String status) {
        receiver.reply =
                TestReceiver.text("HTTP/1.1 " + status + " S\r\nContent-Length: 0\r\n\r\n");
        DeliveryResult result = deliver(receiver.url(), LONG);
        assertEquals(Type.RETRYABLE_FAILURE, result.type());
        assertEquals("HTTP_IO_ERROR", result.errorCode());
        assertEquals(1, receiver.requests.size());
    }

    /** Nobody listens at the port of the proxies, so that using one fails. */
    @ParameterizedTest
    @ValueSource(strings = {"http", "https", "socks"})
    void theProxiesOfTheSystemAreNotUsed(String proxy) throws IOException {
        // An empty list also sends requests for this computer to the proxy.
        String exceptions = proxy.equals("socks") ? "socksNonProxyHosts" : "http.nonProxyHosts";
        String prefix = proxy.equals("socks") ? "socksProxy" : proxy + ".proxy";
        try (ServerSocket withoutTls = TestReceiver.listen()) {
            Thread.ofPlatform().daemon().start(() -> answerWithoutTls(withoutTls));
            int closed;
            try (ServerSocket socket = TestReceiver.listen()) {
                closed = socket.getLocalPort();
            }
            System.setProperty(prefix + "Host", "127.0.0.1");
            System.setProperty(prefix + "Port", Integer.toString(closed));
            System.setProperty(exceptions, "");
            assertDelivered(null);
            // It has reached the server, which does not speak TLS.
            String url = "https://127.0.0.1:" + withoutTls.getLocalPort() + "/";
            assertEquals("HTTP_TLS_FAILED", deliver(url, LONG).errorCode());
        } finally {
            System.clearProperty(prefix + "Host");
            System.clearProperty(prefix + "Port");
            System.clearProperty(exceptions);
        }
    }

    /** What would need TLS, or minutes, to be seen from outside. */
    @Test
    void configuresTheClient() throws ReflectiveOperationException {
        NameResolver resolver = new NameResolver(this::find, new TargetPolicy(null, false));
        OkHttpClient client = HttpSink.createClient(resolver);
        resolver.close();
        assertEquals(List.of(Protocol.HTTP_1_1), client.protocols());
        // OkHttp does not show these.
        Field delegate = ConnectionPool.class.getDeclaredField("delegate");
        delegate.setAccessible(true);
        Object pool = delegate.get(client.connectionPool());
        assertEquals(200, read(pool, "maxIdleConnections"));
        assertEquals(Duration.ofMinutes(5).toNanos(), read(pool, "keepAliveDurationNs"));
    }

    private static Object read(Object object, String name) throws ReflectiveOperationException {
        Field field = object.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(object);
    }

    @Test
    void sendsTheMessage() {
        byte[] payload = new byte[64 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i * 31);
        }
        DeliveryResult result =
                sink.deliver(
                        new DeliveryRequest("3-7", 2, NOW - 1_000, payload, TRACE),
                        new HttpSinkConfig(
                                receiver.url() + "a?b=c%20d",
                                "PATCH",
                                Map.of("X-Order", "a\tb", "content-type", "image/png"),
                                LONG));
        assertEquals(DeliveryResult.success(), result);
        TestReceiver.Request request = receiver.requests.getFirst();
        assertEquals("PATCH /a?b=c%20d HTTP/1.1", request.line());
        assertArrayEquals(payload, request.body());
        Map<String, String> expected = new HashMap<>();
        expected.put("X-Order", "a\tb");
        expected.put("Content-Type", "image/png");
        expected.put("X-DelayMesh-Message-Id", "3-7");
        expected.put("X-DelayMesh-Attempt", "2");
        expected.put("X-DelayMesh-Deliver-At", "1749999999000");
        expected.put("X-DelayMesh-Timestamp", "1750000000000");
        expected.put("traceparent", TRACE);
        expected.forEach((name, value) -> assertEquals(List.of(value), request.values(name), name));
        assertEquals(List.of(), request.values("X-DelayMesh-Signature"));
    }

    @Test
    void usesDefaults() {
        sink.deliver(
                new DeliveryRequest("3-7", 1, NOW, new byte[0], null),
                new HttpSinkConfig(receiver.url(), null, null, null));
        TestReceiver.Request request = receiver.requests.getFirst();
        assertEquals("POST / HTTP/1.1", request.line());
        assertEquals(List.of("application/octet-stream"), request.values("Content-Type"));
        assertEquals(List.of(), request.values("traceparent"));
    }

    /** The example of the spec. */
    @Test
    void signsTheRequest() {
        HttpSink signing =
                create(Map.of("allow-loopback", "true", "signing-key", "example-signing-key"));
        signing.deliver(
                request("{\"order\":1}"), new HttpSinkConfig(receiver.url(), null, null, LONG));
        signing.close();
        assertEquals(
                List.of("v1=a7793944a9d2f21aa4d79d14ca8540ef31daaa6eeae48e0bdf7982333a0e26b9"),
                receiver.requests.getFirst().values("X-DelayMesh-Signature"));
    }

    @Test
    void connectionsAreUsedAgain() {
        // As long as a response may be without losing its connection.
        receiver.reply =
                TestReceiver.text(
                        "HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\n" + "a".repeat(65_536));
        for (int i = 0; i < 20; i++) {
            assertDelivered(null);
        }
        assertEquals(1, receiver.connections.get());
    }

    @Test
    void aResponseThatIsTooLongEndsTheConnection() {
        CountDownLatch closed = new CountDownLatch(1);
        receiver.reply =
                out -> {
                    out.write("HTTP/1.1 200 OK\r\n\r\n".getBytes(ISO_8859_1));
                    try {
                        while (true) {
                            out.write(new byte[8_192]);
                        }
                    } finally {
                        closed.countDown();
                    }
                };
        assertDelivered(null);
        assertDoesNotThrow(() -> closed.await());
        receiver.reply = TestReceiver.text(response(200, ""));
        assertDelivered(null);
        assertEquals(2, receiver.connections.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theBodyOfTheResponseDoesNotChangeTheResult(boolean ends) {
        CountDownLatch test = new CountDownLatch(1);
        receiver.reply =
                out -> {
                    out.write("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\na".getBytes(ISO_8859_1));
                    out.flush();
                    if (ends) {
                        throw new IOException("the connection is lost");
                    }
                    test.await();
                };
        // Long enough for the status to arrive, because the call ends with a timeout.
        assertEquals(DeliveryResult.success(), deliver(receiver.url(), 5_000));
        test.countDown();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "HTTP/1.1 2", "HTTP/1.1 200 OK\r\nContent", "nonsense\r\n\r\n"})
    void aRequestIsNotSentAgainIfTheConnectionIsLost(String start) {
        // An established connection, after whose loss clients like to try again.
        assertDelivered(null);
        receiver.reply =
                out -> {
                    out.write(start.getBytes(ISO_8859_1));
                    out.flush();
                    throw new IOException("the connection is lost");
                };
        assertDelivered("HTTP_IO_ERROR");
        assertEquals(2, receiver.requests.size());
    }

    @Test
    void theTimeIsLimited() {
        CountDownLatch test = new CountDownLatch(1);
        receiver.reply = out -> test.await();
        DeliveryResult result = deliver(receiver.url(), 500);
        assertEquals(Type.RETRYABLE_FAILURE, result.type());
        assertEquals("HTTP_TIMEOUT", result.errorCode());
        test.countDown();
    }

    @Test
    void theLookupCountsAsPartOfTheRequest() {
        CountDownLatch test = new CountDownLatch(1);
        HttpSink slow =
                new HttpSink(name -> {
                    assertDoesNotThrow(() -> test.await());
                    return new InetAddress[0];
                });
        slow.init(new Context(Map.of()));
        HttpSinkConfig config = new HttpSinkConfig("http://slow.test/", null, null, 100);
        assertEquals("HTTP_TIMEOUT", slow.deliver(request(""), config).errorCode());
        test.countDown();
        slow.close();
    }

    @Test
    void reportsWhyThereIsNoConnection() throws IOException {
        assertEquals("HTTP_DNS_FAILED", deliver("http://unknown.test/", LONG).errorCode());
        int closed;
        try (ServerSocket socket = TestReceiver.listen()) {
            closed = socket.getLocalPort();
        }
        String url = "http://127.0.0.1:" + closed + "/";
        assertEquals("HTTP_CONNECT_FAILED", deliver(url, LONG).errorCode());
        try (ServerSocket socket = TestReceiver.listen()) {
            Thread.ofPlatform().daemon().start(() -> answerWithoutTls(socket));
            url = "https://127.0.0.1:" + socket.getLocalPort() + "/";
            assertEquals("HTTP_TLS_FAILED", deliver(url, LONG).errorCode());
        }
    }

    private static void answerWithoutTls(ServerSocket server) {
        try (Socket socket = server.accept()) {
            socket.getOutputStream().write("this is not TLS\r\n".getBytes(ISO_8859_1));
            socket.getInputStream().transferTo(OutputStream.nullOutputStream());
        } catch (IOException e) {
            // The client has closed the connection.
        }
    }

    @Test
    void triesTheNextAddress() {
        names.put("two.test", List.of("::1", "127.0.0.1"));
        String url = "http://two.test:" + receiver.port() + "/";
        assertEquals(DeliveryResult.success(), deliver(url, LONG));
        assertEquals(
                List.of("two.test:" + receiver.port()),
                receiver.requests.getFirst().values("Host"));
    }

    @Test
    void checksWhatANameBelongsToNow() {
        String url = "http://changing.test:" + receiver.port() + "/";
        names.put("changing.test", List.of("127.0.0.1", "169.254.169.254"));
        DeliveryResult refused = deliver(url, LONG);
        assertEquals(Type.PERMANENT_FAILURE, refused.type());
        assertEquals("SINK_TARGET_NOT_ALLOWED", refused.errorCode());
        assertEquals(0, receiver.connections.get());
        names.put("changing.test", List.of("127.0.0.1"));
        assertEquals(DeliveryResult.success(), deliver(url, LONG));
        // The connection stays where it is, so that nothing has to be checked.
        names.put("changing.test", List.of("169.254.169.254"));
        assertEquals(DeliveryResult.success(), deliver(url, LONG));
        assertEquals(1, receiver.connections.get());
    }

    @Test
    void checksAddressesBeforeEachDelivery() {
        assertEquals(
                "SINK_TARGET_NOT_ALLOWED", deliver("http://169.254.169.254/", LONG).errorCode());
        assertEquals("INVALID_SINK_CONFIG", deliver("http://127.1/", LONG).errorCode());
    }

    private void assertInvalid(HttpSinkConfig config) {
        InvalidConfigException e =
                assertThrows(InvalidConfigException.class, () -> sink.validate(config));
        assertEquals(InvalidConfigException.class, e.getClass());
        assertFalse(e.getMessage().contains("s3cret"), e.getMessage());
    }

    @Test
    void refusesWrongFields() {
        String url = "http://example.com/";
        for (String method : List.of("GET", "post", "", "s3cret")) {
            assertInvalid(new HttpSinkConfig(url, method, null, null));
        }
        for (int timeout : new int[] {-1, 0, 99, 30_001}) {
            assertInvalid(new HttpSinkConfig(url, null, null, timeout));
        }
        for (String name :
                List.of(
                        "Host",
                        "content-length",
                        "Transfer-Encoding",
                        "CONNECTION",
                        "traceparent",
                        "Tracestate",
                        "x-delaymesh-a",
                        "",
                        "a b",
                        "a:",
                        "\u00e4")) {
            assertInvalid(new HttpSinkConfig(url, null, Map.of(name, "s3cret"), null));
        }
        for (String value : List.of("s3cret\n", "s3cret\r", "s3cret\u007f", "s3cret\u00e4")) {
            assertInvalid(new HttpSinkConfig(url, null, Map.of("a", value), null));
        }
        Map<String, String> missing = new HashMap<>();
        missing.put("a", null);
        assertInvalid(new HttpSinkConfig(url, null, missing, null));
    }

    @Test
    void acceptsTheLimits() {
        for (int timeout : new int[] {100, 30_000}) {
            assertDoesNotThrow(() ->
                    sink.validate(
                            new HttpSinkConfig(
                                    "http://example.com/",
                                    "PUT",
                                    Map.of("X-DelayMesh", "~ \t!", "a", ""),
                                    timeout)));
        }
    }

    @Test
    void theConfigurationShowsNothing() {
        HttpSinkConfig config =
                new HttpSinkConfig("http://s3cret/", "s3cret", Map.of("s3cret", "s3cret"), 1);
        assertFalse(config.toString().contains("s3cret"));
    }

    @Test
    void wrongSettingsPreventTheStart() {
        for (Map<String, String> settings :
                List.of(Map.of("allowed-hosts", "s3cret:1"), Map.of("allow-loopback", "s3cret"))) {
            IllegalArgumentException e =
                    assertThrows(IllegalArgumentException.class, () -> create(settings));
            assertTrue(e.getMessage().contains("DELAYMESH_SINK_HTTP_ALLOW"), e.getMessage());
            assertFalse(e.getMessage().contains("s3cret"), e.getMessage());
        }
    }

    /** The server also closes a sink whose start has failed. */
    @Test
    void canBeClosedWithoutAStart() {
        assertDoesNotThrow(() -> new HttpSink().close());
    }

    @Test
    void warnsOnlyIfThereIsNoList() {
        assertEquals(
                List.of(), logOf(() -> create(Map.of("allowed-hosts", "example.com")).close()));
        List<String> messages = logOf(() -> create(Map.of()).close());
        assertEquals(1, messages.size());
        assertTrue(messages.getFirst().startsWith("WARNING DELAYMESH_SINK_HTTP_ALLOWED_HOSTS "));
    }

    /** Returns what the sink has logged during an action in this thread. */
    private static List<String> logOf(Runnable action) {
        List<String> messages = new ArrayList<>();
        Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        messages.add(record.getLevel() + " " + record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        Logger logger = Logger.getLogger(HttpSink.class.getName());
        logger.addHandler(handler);
        try {
            action.run();
        } finally {
            logger.removeHandler(handler);
        }
        return messages;
    }
}
