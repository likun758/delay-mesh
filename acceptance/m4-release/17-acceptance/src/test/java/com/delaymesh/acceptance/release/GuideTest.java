// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.release;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The receiver and the plugin that are printed in docs/guide. */
class GuideTest {
    private static final Path GUIDE =
            Path.of(
                    Objects.requireNonNull(
                            System.getenv("DELAYMESH_ACCEPTANCE_GUIDE"), "no files of the guide"));
    private static final String KEY = "signing-key-for-the-acceptance";

    private static void run(Path directory, List<String> command)
            throws IOException, InterruptedException {
        Path log = Files.createTempFile("guide", ".log");
        Process process =
                new ProcessBuilder(command)
                        .directory(directory.toFile())
                        .redirectErrorStream(true)
                        .redirectOutput(log.toFile())
                        .start();
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), "it does not end");
        assertEquals(0, process.exitValue(), Files.readString(log));
        Files.delete(log);
    }

    private static List<Path> files(Path directory) throws IOException {
        try (Stream<Path> files = Files.walk(directory)) {
            return files.filter(Files::isRegularFile).toList();
        }
    }

    private static int post(int port, String id, long timestamp, String signature) {
        HttpRequest.Builder request =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders"))
                        .header("X-DelayMesh-Message-Id", id)
                        .header("X-DelayMesh-Attempt", "1")
                        .header("X-DelayMesh-Timestamp", Long.toString(timestamp))
                        .POST(BodyPublishers.ofString("content"));
        if (signature != null) {
            request.header("X-DelayMesh-Signature", signature);
        }
        return Node.send(request).statusCode();
    }

    private static String sign(String id, long timestamp, String body)
            throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(KEY.getBytes(UTF_8), "HmacSHA256"));
        byte[] text = (id + "." + timestamp + "." + body).getBytes(UTF_8);
        return "v1=" + HexFormat.of().formatHex(mac.doFinal(text));
    }

    private static void refuses(int status) {
        assertTrue(status >= 400 && status < 500, () -> "answered " + status);
    }

    @Test
    void theReceiverProcessesEachMessageOnce(@TempDir Path directory) throws Exception {
        int port = Services.freePort();
        Path output = directory.resolve("output");
        ProcessBuilder builder =
                new ProcessBuilder("node", GUIDE.resolve("receiver.mjs").toString())
                        .redirectErrorStream(true)
                        .redirectOutput(Redirect.to(output.toFile()));
        builder.environment().put("PORT", "" + port);
        builder.environment().put("SIGNING_KEY", KEY);
        Process receiver = builder.start();
        try (Node node =
                new Node(Node.cluster(), "guide")
                        .with("DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK", "true")
                        .with("DELAYMESH_SINK_HTTP_ALLOWED_HOSTS", "127.0.0.1")
                        .with("DELAYMESH_SINK_SIGNING_KEY", KEY)
                        .start()
                        .ready()) {
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                String id = node.send(1, "{\"url\": \"http://127.0.0.1:" + port + "/orders\"}");
                Waiting.until(20, () -> node.status(id).equals("delivered"));
                expected.add("processed " + id);
            }
            long now = System.currentTimeMillis();
            for (int i = 0; i < 3; i++) {
                int status = post(port, "1-again", now, sign("1-again", now, "content"));
                assertEquals(2, status / 100, () -> "answered " + status);
            }
            expected.add("processed 1-again");
            refuses(post(port, "1-wrong", now, sign("1-wrong", now, "other")));
            refuses(post(port, "1-wrong", now, sign("1-other", now, "content")));
            refuses(post(port, "1-wrong", now, "v1=00"));
            refuses(post(port, "1-wrong", now, null));
            long old = now - 6 * 60_000;
            refuses(post(port, "1-old", old, sign("1-old", old, "content")));
            long early = now + 6 * 60_000;
            refuses(post(port, "1-early", early, sign("1-early", early, "content")));
            // One that has been refused can still be processed.
            assertEquals(2, post(port, "1-old", now, sign("1-old", now, "content")) / 100);
            expected.add("processed 1-old");
            assertTrue(receiver.isAlive());
            assertEquals(
                    expected,
                    Files.readAllLines(output).stream()
                            .filter(line -> line.startsWith("processed "))
                            .toList());
        } finally {
            receiver.destroyForcibly().waitFor();
        }
    }

    @Test
    void thePluginCanBeBuiltAndInstalled(@TempDir Path directory) throws Exception {
        Path tools = Path.of(System.getProperty("java.home"), "bin");
        Path sources = GUIDE.resolve("plugin/src/main/java");
        Path resources = GUIDE.resolve("plugin/src/main/resources");
        Path classes = Files.createDirectory(directory.resolve("classes"));
        List<String> compile =
                new ArrayList<>(
                        List.of(
                                tools.resolve("javac").toString(),
                                "--release",
                                "21",
                                "-Xlint:all",
                                // The JARs name others in their manifests that are not needed.
                                "-Xlint:-path,-processing,-classfile",
                                "-Werror",
                                "-cp",
                                Node.HOME + "/lib/*",
                                "-d",
                                classes.toString()));
        files(sources).stream()
                .map(Path::toString)
                .filter(name -> name.endsWith(".java"))
                .forEach(compile::add);
        run(directory, compile);

        Path home = directory.resolve("home");
        run(directory, List.of("cp", "-R", Node.HOME, home.toString()));
        Path plugin = Files.createDirectories(home.resolve("plugins/example"));
        run(
                directory,
                List.of(
                        tools.resolve("jar").toString(),
                        "--create",
                        "--file",
                        plugin.resolve("example.jar").toString(),
                        "-C",
                        classes.toString(),
                        ".",
                        "-C",
                        resources.toString(),
                        "."));

        try (Node node = new Node(Node.cluster(), "without").home(home).start()) {
            assertTrue(node.exit(40) != 0, "starts without the setting of the plugin");
        }
        Path target = Files.createDirectory(directory.resolve("target"));
        try (Node node =
                new Node(Node.cluster(), "plugin")
                        .home(home)
                        .with("DELAYMESH_SINK_EXAMPLE_DIRECTORY", target.toString())
                        .start()
                        .ready()) {
            for (String config :
                    List.of("{\"name\": \"../orders\"}", "{\"name\": \"Orders\"}", "{}")) {
                Node.Reply reply = submit(node, config);
                assertEquals(400, reply.status(), config);
                assertEquals("INVALID_SINK_CONFIG", Node.text(reply.body(), "code"), config);
            }
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                String id = submit(node, "{\"name\": \"orders-1\"}").id();
                Waiting.until(20, () -> node.status(id).equals("delivered"));
                ids.add(id);
            }
            assertEquals(ids, Files.readAllLines(target.resolve("orders-1")));
            assertEquals(1, files(directory.resolve("target")).size());
        }
    }

    private static Node.Reply submit(Node node, String config) {
        return node.submit(
                """
                {"delay_seconds": 1, "sink_type": "example", "sink_config": %s, "payload": "aGk="}
                """
                        .formatted(config));
    }
}
