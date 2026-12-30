// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.sinks;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.example.FailingSink;
import com.example.FileSink;
import com.example.SecondHttpSink;
import com.example.WronglyNamedSink;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Checks 10 and 11 with the server in its own process. */
class ServerTest {
    @TempDir private Path directory;

    private List<JsonNode> lines() throws IOException {
        JsonMapper json = JsonMapper.builder().build();
        return Files.readAllLines(directory.resolve("lines")).stream().map(json::readTree).toList();
    }

    @Test
    void aPluginUsesItsOwnLibraries() throws IOException {
        try (Server server = new Server(directory)) {
            server.plugin("example", FileSink.class);
            server.settings.put(
                    "DELAYMESH_SINK_EXAMPLE_FILE_OUTPUT_DIRECTORY", directory.toString());
            server.start().ready();
            Server.Reply reply = server.submit("example-file", "{\"file_name\": \"a\"}", "aGk=");
            JsonNode message = server.finished(reply);
            assertEquals("delivered", message.get("status").stringValue());
            assertEquals(400, server.submit("example-file", "{}", "aGk=").status());
            assertTrue(server.log().contains("The example is ready"), server::log);
            assertEquals(0, ended(server.stop(true)), server::log);

            List<JsonNode> lines = lines();
            JsonNode delivered =
                    lines.stream()
                            .filter(line -> line.get("method").stringValue().equals("deliver"))
                            .findFirst()
                            .orElseThrow();
            assertEquals(message.get("message_id"), delivered.get("id"));
            assertEquals("a", delivered.get("file").stringValue());
            assertEquals(Set.of("3.0.0"), values(lines, "jackson"));
            assertEquals(Set.of("true"), values(lines, "context"), lines::toString);
            assertTrue(
                    values(lines, "method")
                            .containsAll(
                                    Set.of("init", "validate", "destination", "deliver", "close")),
                    lines::toString);
        }
    }

    /** SIGTERM ends a process with 143 if it does not set another status. */
    private static int ended(int status) {
        return status == 143 ? 0 : status;
    }

    private static Set<String> values(List<JsonNode> lines, String field) {
        return lines.stream()
                .map(line -> line.get(field).stringValue())
                .collect(Collectors.toSet());
    }

    @ParameterizedTest
    @ValueSource(
            classes = {
                SecondHttpSink.class,
                WronglyNamedSink.class,
                FailingSink.class,
                Object.class
            })
    void aWrongPluginPreventsTheStart(Class<?> sink) throws IOException {
        try (Server server = new Server(directory)) {
            if (sink == Object.class) {
                Files.createDirectories(directory.resolve("plugins/the-wrong-one"));
            } else {
                server.plugin("the-wrong-one", sink);
            }
            server.start();
            assertNotEquals(0, server.stop(false));
            assertTrue(server.log().contains("the-wrong-one"), server::log);
        }
    }

    @Test
    void warnsWhenEveryTargetIsAllowed() throws IOException {
        try (Server server = new Server(directory)) {
            server.start().ready();
            for (String name :
                    List.of(
                            "DELAYMESH_SINK_HTTP_ALLOWED_HOSTS",
                            "DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP")) {
                assertEquals(
                        1,
                        server.log().lines().filter(line -> line.contains(name)).count(),
                        server::log);
            }
        }
    }

    @Test
    void deliversWithTheSettingsOfTheServer() throws IOException {
        try (Server server = new Server(directory);
                Receiver receiver = new Receiver(Receiver.status(200));
                ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            server.settings.put("DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK", "true");
            server.settings.put("DELAYMESH_SINK_SIGNING_KEY", "secret-signing-key");
            Path file = directory.resolve("client.properties");
            Files.writeString(
                    file,
                    """
                    security.protocol=SASL_PLAINTEXT
                    sasl.mechanism=PLAIN
                    sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
                      username="somebody" password="secret-password";
                    """);
            server.settings.put("DELAYMESH_SINK_KAFKA_CLIENT_CONFIG", file.toString());
            server.settings.put("DELAYMESH_LOG_LEVEL", "DEBUG");
            String kafka = "127.0.0.1:" + silent.getLocalPort();
            server.settings.put(
                    "DELAYMESH_SINK_KAFKA_ALLOWED_BOOTSTRAP", kafka + "," + Broker.secure());
            server.start().ready();

            String config =
                    """
                    {"url": "%ssecret-path?secret-query", "headers": {"Authorization": "secret-token"}}
                    """
                            .formatted(receiver.url());
            String payload = Base64.getEncoder().encodeToString("secret-payload".getBytes(UTF_8));
            JsonNode message = server.finished(server.submit("http", config, payload));
            assertEquals("delivered", message.get("status").stringValue());
            Receiver.Request request = receiver.requests.getFirst();
            assertEquals("secret-payload", new String(request.body(), UTF_8));
            assertEquals(
                    message.get("message_id").stringValue(),
                    request.header("X-DelayMesh-Message-Id"));
            assertTrue(request.header("X-DelayMesh-Signature").matches("v1=[0-9a-f]{64}"));
            assertTrue(
                    request.header("traceparent") == null
                            || request.header("traceparent").matches("00-[0-9a-f-]{52}"));

            receiver.answer(Receiver.status(404, "X-Reason: secret-reason"));
            message = server.finished(server.submit("http", config, payload));
            assertEquals("failed", message.get("status").stringValue());
            assertTrue(message.toString().contains("HTTP_404"), message::toString);
            assertFalse(message.toString().contains("secret"), message::toString);

            Server.Reply refused =
                    server.submit(
                            "http", "{\"url\": \"http://169.254.169.254/secret-path\"}", payload);
            assertEquals(400, refused.status());
            assertFalse(refused.body().toString().contains("secret"));
            Server.Reply failing =
                    server.submit(
                            "kafka",
                            """
                            {"bootstrap_servers": "%s", "topic": "secret-topic", "key": "secret-key"}
                            """
                                    .formatted(kafka),
                            payload);
            JsonNode[] retried = {null};
            Server.until(
                    20,
                    () -> {
                        retried[0] = server.find(failing);
                        return retried[0].toString().contains("KAFKA_TIMEOUT");
                    });
            assertFalse(retried[0].toString().contains("secret"), retried[0]::toString);
            // This makes the client of Kafka log an error with the address.
            message =
                    server.finished(
                            server.submit(
                                    "kafka",
                                    """
                                    {"bootstrap_servers": "%s", "topic": "secret-topic"}
                                    """
                                            .formatted(Broker.secure()),
                                    payload));
            assertTrue(message.toString().contains("KAFKA_AUTH_FAILED"), message::toString);
            server.stop(true);
            for (String line : server.log().lines().toList()) {
                assertFalse(line.contains("secret-"), line);
                assertFalse(line.contains(payload), line);
                assertFalse(line.contains(kafka) || line.contains(Broker.secure()), line);
            }
        }
    }
}
