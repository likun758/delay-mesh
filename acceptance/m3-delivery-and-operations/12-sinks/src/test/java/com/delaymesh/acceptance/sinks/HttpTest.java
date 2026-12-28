// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static com.delaymesh.acceptance.sinks.Sinks.assertResult;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.sink.http.HttpSinkConfig;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.DeliveryResult.Type;
import com.delaymesh.spi.Sink;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 1, 2, 5, 6 and 9 for HTTP. */
class HttpTest {
    private final Sink<HttpSinkConfig> sink = create(Map.of());
    private final Receiver receiver = new Receiver(Receiver.status(200));

    private static Sink<HttpSinkConfig> create(Map<String, String> more) {
        Map<String, String> settings = new java.util.HashMap<>(more);
        settings.put("allow-loopback", "true");
        return Sinks.create("http", HttpSinkConfig.class, settings);
    }

    @AfterEach
    void close() throws IOException {
        sink.close();
        receiver.close();
    }

    private DeliveryResult deliver(String url, Integer timeoutMs) {
        return Sinks.deliver(
                sink,
                Sinks.request("3-7", "{}".getBytes(UTF_8)),
                new HttpSinkConfig(url, null, null, timeoutMs));
    }

    @ParameterizedTest
    @CsvSource({
        "200, SUCCESS",
        "201, SUCCESS",
        "204, SUCCESS",
        "299, SUCCESS",
        "408, RETRYABLE_FAILURE",
        "429, RETRYABLE_FAILURE",
        "500, RETRYABLE_FAILURE",
        "503, RETRYABLE_FAILURE",
        "599, RETRYABLE_FAILURE",
        "300, PERMANENT_FAILURE",
        "301, PERMANENT_FAILURE",
        "307, PERMANENT_FAILURE",
        "400, PERMANENT_FAILURE",
        "401, PERMANENT_FAILURE",
        "404, PERMANENT_FAILURE",
        "407, PERMANENT_FAILURE",
        "421, PERMANENT_FAILURE"
    })
    void theStatusDecides(int status, Type type) {
        try (Receiver other = new Receiver(Receiver.status(200))) {
            receiver.answer(
                    Receiver.status(
                            status,
                            "Location: " + other.url(),
                            "Retry-After: 0",
                            "WWW-Authenticate: Basic",
                            "Proxy-Authenticate: Basic"));
            DeliveryResult result = deliver(receiver.url(), null);
            assertResult(type, type == Type.SUCCESS ? null : "HTTP_" + status, result);
            // Neither repeated nor followed.
            assertEquals(1, receiver.requests.size());
            assertEquals(0, other.connections.get());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /** OkHttp refuses these, although the receiver has accepted the message. */
    @ParameterizedTest
    @ValueSource(ints = {204, 205})
    void aBodyThatShouldNotBeThereDoesNotMatter(int status) {
        String text = "HTTP/1.1 " + status + " Status\r\nContent-Length: 5\r\n\r\nhello";
        receiver.answer(out -> out.write(text.getBytes(ISO_8859_1)));
        assertResult(Type.SUCCESS, null, deliver(receiver.url(), null));
        receiver.answer(Receiver.status(200));
        assertResult(Type.SUCCESS, null, deliver(receiver.url(), null));
        assertEquals(2, receiver.requests.size());
    }

    /** Longer than the limits that OkHttp has for each part of a request. */
    @Test
    void waitsForASlowReceiver() {
        receiver.answer(out -> {
            Thread.sleep(12_000);
            Receiver.status(200).write(out);
        });
        assertResult(Type.SUCCESS, null, deliver(receiver.url(), 30_000));
    }

    @Test
    void aSlowNameDoesNotHoldUpAnother() throws Exception {
        AtomicInteger lookups = new AtomicInteger();
        Names.set(
                "stuck.test",
                () -> {
                    lookups.incrementAndGet();
                    try {
                        Thread.sleep(5_000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return List.of("127.0.0.1");
                });
        Names.set("quick.test", "127.0.0.1");
        String port = ":" + receiver.port() + "/";
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<DeliveryResult>> stuck = new ArrayList<>();
            for (int i = 0; i < 250; i++) {
                stuck.add(threads.submit(() -> deliver("http://stuck.test" + port, 2_000)));
            }
            Thread.sleep(500);
            assertResult(Type.SUCCESS, null, deliver("http://quick.test" + port, 1_000));
            for (Future<DeliveryResult> result : stuck) {
                assertResult(Type.RETRYABLE_FAILURE, "HTTP_TIMEOUT", result.get());
            }
        }
        assertEquals(1, lookups.get());
    }

    @Test
    void sendsTheHeadersAndThePayload() {
        byte[] payload = new byte[64 * 1024];
        new Random(1).nextBytes(payload);
        DeliveryResult result =
                Sinks.deliver(
                        sink,
                        Sinks.request("3-7", payload),
                        new HttpSinkConfig(
                                receiver.url() + "a/b?c=d%20e",
                                "PUT",
                                Map.of("X-Order", "a b", "content-type", "image/png"),
                                1_000));
        assertResult(Type.SUCCESS, null, result);
        Receiver.Request request = receiver.requests.getFirst();
        assertEquals("PUT /a/b?c=d%20e HTTP/1.1", request.line());
        assertArrayEquals(payload, request.body());
        assertEquals("a b", request.header("X-Order"));
        assertEquals("image/png", request.header("Content-Type"));
        assertEquals("127.0.0.1:" + receiver.port(), request.header("Host"));
        assertEquals("3-7", request.header("X-DelayMesh-Message-Id"));
        assertEquals("2", request.header("X-DelayMesh-Attempt"));
        assertEquals("" + (Sinks.NOW - 1_000), request.header("X-DelayMesh-Deliver-At"));
        assertEquals("" + Sinks.NOW, request.header("X-DelayMesh-Timestamp"));
        assertEquals(Sinks.TRACE, request.header("traceparent"));
        assertNull(request.header("X-DelayMesh-Signature"), "there is no key");
    }

    @Test
    void usesTheDefaults() {
        deliver(receiver.url(), null);
        Receiver.Request request = receiver.requests.getFirst();
        assertEquals("POST / HTTP/1.1", request.line());
        assertEquals("application/octet-stream", request.header("Content-Type"));
    }

    /** The example of the spec, with which others can check their own code. */
    @Test
    void signsTheRequest() {
        try (Sink<HttpSinkConfig> signing = create(Map.of("signing-key", "example-signing-key"))) {
            Sinks.deliver(
                    signing,
                    Sinks.request("3-7", "{\"order\":1}".getBytes(UTF_8)),
                    new HttpSinkConfig(receiver.url(), null, null, null));
        }
        assertEquals(
                "v1=a7793944a9d2f21aa4d79d14ca8540ef31daaa6eeae48e0bdf7982333a0e26b9",
                receiver.requests.getFirst().header("X-DelayMesh-Signature"));
    }

    @Test
    void aMissingTraceIsNotSent() {
        sink.deliver(
                new com.delaymesh.spi.DeliveryRequest("3-7", 1, Sinks.NOW, new byte[0], null),
                new HttpSinkConfig(receiver.url(), null, null, null));
        assertNull(receiver.requests.getFirst().header("traceparent"));
        assertEquals(0, receiver.requests.getFirst().body().length);
    }

    @Test
    void reportsWhyThereWasNoResponse() throws IOException {
        assertResult(
                Type.RETRYABLE_FAILURE, "HTTP_DNS_FAILED", deliver("http://unknown.test/", null));
        int closed;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            closed = socket.getLocalPort();
        }
        assertResult(
                Type.RETRYABLE_FAILURE,
                "HTTP_CONNECT_FAILED",
                deliver("http://127.0.0.1:" + closed + "/", null));
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            Thread.ofVirtual().start(() -> answerWithoutTls(socket));
            assertResult(
                    Type.RETRYABLE_FAILURE,
                    "HTTP_TLS_FAILED",
                    deliver("https://127.0.0.1:" + socket.getLocalPort() + "/", 2_000));
        }
    }

    private static void answerWithoutTls(ServerSocket server) {
        try (Socket socket = server.accept()) {
            socket.getOutputStream().write("this is not TLS\r\n".getBytes(ISO_8859_1));
            // Until the client gives up, so that it does not see a lost connection instead.
            socket.getInputStream().transferTo(OutputStream.nullOutputStream());
        } catch (IOException e) {
            // The test has ended.
        }
    }

    /** The receiver may have handled the request, so that it is only sent again as a retry. */
    @ParameterizedTest
    @ValueSource(strings = {"", "HTTP/1.1 20", "HTTP/1.1 200 OK\r\nContent-Le", "nonsense\r\n\r\n"})
    void aLostConnectionIsNoReasonToSendAgain(String start) {
        // The connection is used already, which is when clients like to repeat.
        assertResult(Type.SUCCESS, null, deliver(receiver.url(), null));
        receiver.answer(out -> {
            out.write(start.getBytes(ISO_8859_1));
            out.flush();
            throw new IOException("the receiver ends");
        });
        assertResult(Type.RETRYABLE_FAILURE, "HTTP_IO_ERROR", deliver(receiver.url(), null));
        assertEquals(2, receiver.requests.size());
        receiver.answer(Receiver.status(200));
        assertResult(Type.SUCCESS, null, deliver(receiver.url(), null));
        assertEquals(3, receiver.requests.size());
    }

    @Test
    void theNextAddressIsTriedBeforeAnythingIsSent() {
        // Nobody listens on the first one.
        Names.set("two.test", "::1", "127.0.0.1");
        assertResult(Type.SUCCESS, null, deliver("http://two.test:" + receiver.port() + "/", null));
        assertEquals(1, receiver.requests.size());
    }

    private static long millis(Runnable action) {
        long start = System.nanoTime();
        action.run();
        return (System.nanoTime() - start) / 1_000_000;
    }

    private void timesOut(String url) {
        long took =
                millis(() ->
                        assertResult(Type.RETRYABLE_FAILURE, "HTTP_TIMEOUT", deliver(url, 1_000)));
        assertTrue(took >= 900 && took <= 2_500, () -> "took " + took + " ms");
    }

    /** The limit is the same for every part of the request. */
    @Test
    void theTimeIsLimited() {
        receiver.answer(out -> Thread.sleep(8_000));
        timesOut(receiver.url());
        // Never silent for long, but never complete either.
        receiver.answer(out -> drip(out, "HTTP/1.1 200 OK\r\nX: ", 8_000));
        timesOut(receiver.url());
        Names.set(
                "slow.test",
                () -> {
                    try {
                        Thread.sleep(8_000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return List.of("127.0.0.1");
                });
        timesOut("http://slow.test:" + receiver.port() + "/");
    }

    private static void drip(OutputStream out, String start, int millis) throws Exception {
        out.write(start.getBytes(ISO_8859_1));
        for (int i = 0; i < millis / 100; i++) {
            out.write('x');
            out.flush();
            Thread.sleep(100);
        }
    }

    /** What follows the status cannot change the result, nor take longer. */
    @ParameterizedTest
    @ValueSource(strings = {"endless", "slow", "broken"})
    void theBodyOfTheResponseDoesNotMatter(String kind) {
        String start = "HTTP/1.1 200 OK\r\nContent-Length: 1000000000\r\n\r\n";
        AtomicLong sent = new AtomicLong();
        receiver.answer(out -> {
            switch (kind) {
                case "endless" -> {
                    out.write(start.getBytes(ISO_8859_1));
                    byte[] block = new byte[8_192];
                    while (true) {
                        out.write(block);
                        sent.addAndGet(block.length);
                    }
                }
                case "slow" -> drip(out, start, 8_000);
                default -> {
                    out.write((start + "abc").getBytes(ISO_8859_1));
                    out.flush();
                    throw new IOException("the receiver ends");
                }
            }
        });
        long took = millis(() -> assertResult(Type.SUCCESS, null, deliver(receiver.url(), 1_000)));
        assertTrue(took <= 2_500, () -> "took " + took + " ms");
        // More than 64 KB, because the system also accepts data that nobody reads.
        assertTrue(sent.get() < 20_000_000, () -> "sent " + sent + " bytes");
    }

    @Test
    void connectionsAreUsedAgain() throws Exception {
        for (int i = 0; i < 50; i++) {
            deliver(receiver.url(), null);
        }
        assertEquals(1, receiver.connections.get());
        // Fewer than macOS lets wait for a server, and more than the 64 that OkHttp would allow for
        // calls of its own threads.
        receiver.answer(out -> {
            Thread.sleep(500);
            Receiver.status(200).write(out);
        });
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<DeliveryResult>> calls = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                calls.add(() -> deliver(receiver.url(), null));
            }
            long start = System.nanoTime();
            for (Future<DeliveryResult> result : threads.invokeAll(calls)) {
                assertResult(Type.SUCCESS, null, result.get());
            }
            long took = (System.nanoTime() - start) / 1_000_000;
            assertTrue(took < 2_000, () -> "took " + took + " ms");
        }
        assertEquals(150, receiver.requests.size());
        int first = receiver.connections.get();
        assertTrue(first <= 100);
        // They stay open.
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 100; i++) {
                threads.submit(() -> deliver(receiver.url(), null));
            }
        }
        int second = receiver.connections.get();
        assertTrue(second <= 110, () -> first + " connections, then " + second);
    }
}
