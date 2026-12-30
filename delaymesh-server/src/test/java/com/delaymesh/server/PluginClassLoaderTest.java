// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.delaymesh.server.example.ExampleConfig;
import com.delaymesh.server.example.ExampleSink;
import com.delaymesh.spi.Sink;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;

class PluginClassLoaderTest {
    private static final String SERVICE = "META-INF/services/com.delaymesh.test.Service";
    private static final String BOTH = "both.txt";
    private static final String ONLY_SERVER = "server.txt";

    @TempDir private Path directory;
    private URLClassLoader server;
    private PluginClassLoader plugin;

    @BeforeEach
    void create() throws IOException {
        Path serverJar =
                new PluginJar()
                        .add(SERVICE, "server")
                        .add(BOTH, "server")
                        .add(ONLY_SERVER, "server")
                        .write(directory.resolve("server.jar"));
        // With copies of the shared classes, as if somebody had packed too much.
        Path pluginJar =
                new PluginJar()
                        .add(ExampleSink.class)
                        .add(Sink.class)
                        .add(Logger.class)
                        .add(BOTH, "plugin")
                        .write(directory.resolve("plugin.jar"));
        server = new URLClassLoader(urls(serverJar), PluginClassLoaderTest.class.getClassLoader());
        plugin = new PluginClassLoader("example", List.of(urls(pluginJar)), server);
    }

    private static URL[] urls(Path jar) throws IOException {
        return new URL[] {jar.toUri().toURL()};
    }

    @AfterEach
    void close() throws IOException {
        plugin.close();
        server.close();
    }

    @Test
    void ownClassesComeFirst() throws ClassNotFoundException {
        Class<?> own = plugin.loadClass(ExampleSink.class.getName());
        assertNotSame(ExampleSink.class, own);
        assertSame(plugin, own.getClassLoader());
        assertSame(own, plugin.loadClass(ExampleSink.class.getName()));
    }

    @Test
    void sharedClassesComeFromTheServer() throws ClassNotFoundException {
        for (Class<?> shared : List.of(Sink.class, Logger.class, String.class)) {
            assertSame(shared, plugin.loadClass(shared.getName()));
        }
        assertSame(java.sql.Driver.class, plugin.loadClass("java.sql.Driver"));
    }

    @Test
    void otherClassesComeFromTheServer() throws ClassNotFoundException {
        assertSame(ExampleConfig.class, plugin.loadClass(ExampleConfig.class.getName()));
        assertThrows(ClassNotFoundException.class, () -> plugin.loadClass("com.example.Missing"));
    }

    private String read(URL resource) throws IOException {
        try (InputStream in = resource.openStream()) {
            return new String(in.readAllBytes(), UTF_8);
        }
    }

    @Test
    void ownResourcesComeFirst() throws IOException {
        assertEquals("plugin", read(plugin.getResource(BOTH)));
        List<URL> all = Collections.list(plugin.getResources(BOTH));
        assertEquals(2, all.size());
        assertEquals("plugin", read(all.getFirst()));
        assertEquals("server", read(plugin.getResource(ONLY_SERVER)));
    }

    @Test
    void servicesOfTheServerAreNotVisible() throws IOException {
        assertNotNull(server.getResource(SERVICE));
        assertNull(plugin.getResource(SERVICE));
        assertEquals(List.of(), Collections.list(plugin.getResources(SERVICE)));
    }
}
