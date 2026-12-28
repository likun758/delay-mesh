// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static com.delaymesh.acceptance.sinks.Sinks.assertResult;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.sink.http.HttpSinkConfig;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.DeliveryResult.Type;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.TargetNotAllowedException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks 3 and 4, and what a configuration may contain. */
class HttpTargetTest {
    private static Sink<HttpSinkConfig> create(String allowed, boolean loopback) {
        Map<String, String> settings = new HashMap<>();
        if (allowed != null) {
            settings.put("allowed-hosts", allowed);
        }
        if (loopback) {
            settings.put("allow-loopback", "true");
        }
        return Sinks.create("http", HttpSinkConfig.class, settings);
    }

    private static HttpSinkConfig to(String url) {
        return new HttpSinkConfig(url, null, null, 1_000);
    }

    private static DeliveryResult deliver(Sink<HttpSinkConfig> sink, String url) {
        return Sinks.deliver(sink, Sinks.request("3-7", new byte[] {1}), to(url));
    }

    /** Nothing may be sent, whatever the settings are, and whether it was validated or not. */
    private static void refused(Sink<HttpSinkConfig> sink, String url) {
        assertThrows(TargetNotAllowedException.class, () -> sink.validate(to(url)), url);
        assertResult(Type.PERMANENT_FAILURE, "SINK_TARGET_NOT_ALLOWED", deliver(sink, url));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "169.254.169.254",
                "169.254.0.1",
                "0.0.0.0",
                "224.0.0.1",
                "239.255.255.255",
                "[fe80::1]",
                "[febf::1]",
                "[fd00:ec2::254]",
                "[::]",
                "[ff02::1]",
                "[::ffff:169.254.169.254]",
                "[::ffff:a9fe:a9fe]",
                "[::169.254.169.254]",
                "[64:ff9b::169.254.169.254]",
                "[2002:a9fe:a9fe::1]",
                "[64:ff9b:1::a00:1]"
            })
    void someAddressesAreNeverAllowed(String host) {
        for (String allowed : new String[] {null, "0.0.0.0/0,::/0"}) {
            try (Sink<HttpSinkConfig> sink = create(allowed, true)) {
                refused(sink, "http://" + host + "/");
                String name = "name-of-" + Math.abs(host.hashCode()) + ".test";
                Names.set(name, host.replaceAll("[\\[\\]]", ""));
                assertResult(
                        Type.PERMANENT_FAILURE,
                        "SINK_TARGET_NOT_ALLOWED",
                        deliver(sink, "http://" + name + "/"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1", "127.8.9.1", "[::1]", "[::ffff:127.0.0.1]"})
    void loopbackHasToBeAllowed(String host) throws Exception {
        try (Receiver receiver = new Receiver(Receiver.status(200));
                Sink<HttpSinkConfig> sink = create(null, false);
                Sink<HttpSinkConfig> listed = create("0.0.0.0/0,::/0,loop.test", false);
                Sink<HttpSinkConfig> allowed = create(null, true)) {
            String port = ":" + receiver.port() + "/";
            refused(sink, "http://" + host + port);
            refused(listed, "http://" + host + port);
            Names.set("loop.test", host.replaceAll("[\\[\\]]", ""));
            assertResult(
                    Type.PERMANENT_FAILURE,
                    "SINK_TARGET_NOT_ALLOWED",
                    deliver(listed, "http://loop.test" + port));
            assertDoesNotThrow(() -> allowed.validate(to("http://" + host + port)));
            assertEquals(0, receiver.connections.get());
        }
    }

    @Test
    void theIpv6LoopbackAddressCanBeListed() {
        try (Sink<HttpSinkConfig> sink = create("::1", true)) {
            assertDoesNotThrow(() -> sink.validate(to("http://[::1]/")));
        }
    }

    /** Clients take these for an address, so that no lookup of a name would notice them. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "2130706433",
                "127.1",
                "127.0.1",
                "0177.0.0.1",
                "0x7f.0.0.1",
                "0x7f000001",
                "127.0.0.1.",
                "256.1.1.1",
                "example.1",
                "example.com.",
                "169%2e254%2e169%2e254",
                "169\u3002254\u3002169\u3002254",
                "\uff11\uff16\uff19.254.169.254",
                "example.com\\@169.254.169.254",
                "b\u00fccher.example"
            })
    void otherSpellingsOfAnAddressAreInvalid(String host) throws Exception {
        try (Receiver receiver = new Receiver(Receiver.status(200));
                Sink<HttpSinkConfig> sink = create(null, true)) {
            HttpSinkConfig config = to("http://" + host + ":" + receiver.port() + "/");
            InvalidConfigException e =
                    assertThrows(InvalidConfigException.class, () -> sink.validate(config));
            assertFalse(e instanceof TargetNotAllowedException);
            assertFalse(e.getMessage().contains(host), e.getMessage());
            assertEquals(
                    Type.PERMANENT_FAILURE,
                    Sinks.deliver(sink, Sinks.request("3-7", new byte[0]), config).type());
            assertEquals(0, receiver.connections.get());
        }
    }

    /** The address that was checked is the one that is used. */
    @Test
    void aNameCannotChangeItsAddressAfterTheCheck() throws Exception {
        try (Receiver receiver = new Receiver(Receiver.status(200));
                Sink<HttpSinkConfig> sink = create("10.0.0.0/8", true)) {
            AtomicInteger lookups = new AtomicInteger();
            Names.set(
                    "changing.test",
                    () ->
                            lookups.incrementAndGet() % 2 == 1
                                    ? List.of("10.255.255.1")
                                    : List.of("127.0.0.1"));
            String url = "http://changing.test:" + receiver.port() + "/";
            assertDoesNotThrow(() -> sink.validate(to(url)));
            assertEquals(0, lookups.get(), "a submission does not wait for DNS");
            for (int i = 0; i < 4; i++) {
                deliver(sink, url);
            }
            assertEquals(0, receiver.connections.get());
            assertTrue(lookups.get() >= 4, "the answers were kept");
        }
    }

    @Test
    void everyAddressOfANameIsChecked() throws Exception {
        try (Receiver receiver = new Receiver(Receiver.status(200));
                Sink<HttpSinkConfig> sink = create("127.0.0.1", true)) {
            Names.set("both.test", "127.0.0.1", "10.0.0.1");
            assertResult(
                    Type.PERMANENT_FAILURE,
                    "SINK_TARGET_NOT_ALLOWED",
                    deliver(sink, "http://both.test:" + receiver.port() + "/"));
            assertEquals(0, receiver.connections.get());
            Names.set("one.test", "127.0.0.1");
            assertResult(
                    Type.SUCCESS, null, deliver(sink, "http://one.test:" + receiver.port() + "/"));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "example.com, example.com, true",
        "example.com, EXAMPLE.com, true",
        "Example.COM, example.com, true",
        "example.com, a.example.com, false",
        "*.example.com, a.example.com, true",
        "*.example.com, a.b.example.com, true",
        "*.example.com, example.com, false",
        "*.example.com, badexample.com, false",
        "*.example.com, example.com.evil.org, false",
        "'a.com, example.com', example.com, true",
        "10.1.2.3, 10.1.2.3, true",
        "10.1.2.3, 10.1.2.4, false",
        "10.1.0.0/16, 10.1.255.255, true",
        "10.1.0.0/16, 10.2.0.0, false",
        "10.1.0.0/15, 10.0.1.1, true",
        "10.1.0.0/16, [::ffff:10.1.2.3], true",
        "2001:db8::/33, [2001:db8:7fff::1], true",
        "2001:db8::/33, [2001:db8:8000::1], false",
        "10.0.0.0/8, [2001:db8::1], false",
        "64:ff9b::/96, [64:ff9b::10.0.0.1], false",
        "10.0.0.0/8, [64:ff9b::10.0.0.1], true",
        "example.com, 10.0.0.1, false",
        "10.0.0.0/8, example.com, true"
    })
    void theListDecidesWhenAMessageIsSubmitted(String allowed, String host, boolean accepted) {
        try (Sink<HttpSinkConfig> sink = create(allowed, false)) {
            HttpSinkConfig config = to("https://" + host + ":8443/a");
            if (accepted) {
                assertDoesNotThrow(() -> sink.validate(config));
            } else {
                assertThrows(TargetNotAllowedException.class, () -> sink.validate(config));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "10.0.0.0/33",
                "10.0.0/8",
                "2001:db8::/129",
                "a.*.com",
                "*",
                "http://example.com",
                "example.com:80",
                "a.com,,b.com",
                "10.0.0.0/x"
            })
    void aWrongListPreventsTheStart(String allowed) {
        assertThrows(RuntimeException.class, () -> create(allowed, false));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "ftp://example.com/",
                "example.com",
                "http://",
                "/a",
                "",
                "http://user@example.com/",
                "http://user:secret@example.com/",
                "http://example.com/#part",
                "http://example.com:70000/",
                "http://exa mple.com/"
            })
    void aWrongUrlIsRejected(String url) {
        invalid(new HttpSinkConfig(url, null, null, null), "secret");
    }

    @Test
    void otherWrongFieldsAreRejected() {
        String url = "http://example.com/";
        invalid(new HttpSinkConfig(null, null, null, null), "none");
        for (String method : List.of("GET", "DELETE", "post", "")) {
            invalid(new HttpSinkConfig(url, method, null, null), "none");
        }
        for (int timeout : new int[] {0, 99, 30_001, -1}) {
            invalid(new HttpSinkConfig(url, null, null, timeout), "none");
        }
        for (String name :
                List.of(
                        "host",
                        "Content-Length",
                        "TRANSFER-ENCODING",
                        "connection",
                        "Traceparent",
                        "tracestate",
                        "x-delaymesh-attempt",
                        "X-DelayMesh-Anything",
                        "a b",
                        "a:b",
                        "")) {
            invalid(new HttpSinkConfig(url, null, Map.of(name, "secret"), null), "secret");
        }
        for (String value : List.of("secret\r\nX: y", "secret\u0000", "secret\u00e9")) {
            invalid(new HttpSinkConfig(url, null, Map.of("X-A", value), null), "secret");
        }
    }

    private static void invalid(HttpSinkConfig config, String secret) {
        try (Sink<HttpSinkConfig> sink = create(null, false)) {
            InvalidConfigException e =
                    assertThrows(InvalidConfigException.class, () -> sink.validate(config));
            assertFalse(e instanceof TargetNotAllowedException);
            assertFalse(e.getMessage().contains(secret), e.getMessage());
        }
    }

    @Test
    void validFieldsAreAccepted() throws Exception {
        try (Sink<HttpSinkConfig> sink = create(null, false)) {
            for (String method : List.of("POST", "PUT", "PATCH")) {
                sink.validate(
                        new HttpSinkConfig(
                                "HTTP://Example.com/%7Ea?b#".replace("#", ""),
                                method,
                                Map.of("Authorization", "Bearer x\ty"),
                                100));
            }
            sink.validate(new HttpSinkConfig("https://10.0.0.1/", null, Map.of(), 30_000));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "http://Example.COM/a?b=c, http://example.com:80",
        "https://example.com, https://example.com:443",
        "http://example.com:8080/, http://example.com:8080"
    })
    void theDestinationIsTheServer(String url, String destination) {
        try (Sink<HttpSinkConfig> sink = create(null, false)) {
            assertEquals(destination, sink.destination(to(url)));
        }
    }
}
