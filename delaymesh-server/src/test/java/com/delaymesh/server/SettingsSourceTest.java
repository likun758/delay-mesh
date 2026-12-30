// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.ByteArrayResource;

/** With the same kinds of sources as in a node: overrides, the environment and a file. */
class SettingsSourceTest {
    private static final String PASSWORD = " a${b}${c:d}\\${e} ";
    private static final String FILE =
            """
            DELAYMESH_HTTP_PORT: 1234
            DELAYMESH_GRPC_PORT: 5678
            DELAYMESH_CLUSTER_NAME: file
            DELAYMESH_NODE_ID: ${HOME}
            DELAYMESH_REDIS_PASSWORD: ' a${b}${c:d}\\${e} '
            DELAYMESH_SINK_TEST_SECRET: ' ${b'
            DELAYMESH_SINK_TEST_MAX_SIZE: 5
            """;

    private final StandardEnvironment environment = new StandardEnvironment();
    private SettingsSource source;

    @BeforeEach
    void create() throws IOException {
        MutablePropertySources sources = environment.getPropertySources();
        sources.replace(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(
                        StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        Map.of(
                                "DELAYMESH_CLUSTER_NAME", "environment",
                                "DELAYMESH_GRPC_PORT", "6789",
                                "DELAYMESH_ETCD_PASSWORD", PASSWORD)));
        new YamlPropertySourceLoader()
                .load("file", new ByteArrayResource(FILE.getBytes(StandardCharsets.UTF_8)))
                .forEach(sources::addLast);
        ConfigurationPropertySources.attach(environment);
        source =
                SettingsSource.of(
                        environment,
                        Map.of(
                                "DELAYMESH_CLUSTER_NAME", " override ",
                                "DELAYMESH_LOG_LEVEL", " ",
                                "DELAYMESH_ADVERTISED_HOST", "${HOME"));
    }

    @Test
    void replacesNoPlaceholders() {
        assertEquals("${HOME", source.get("DELAYMESH_ADVERTISED_HOST"));
        assertEquals("${HOME}", source.get("DELAYMESH_NODE_ID"));
        assertEquals(PASSWORD, source.getExactly("DELAYMESH_ETCD_PASSWORD"));
        assertEquals(PASSWORD, source.getExactly("DELAYMESH_REDIS_PASSWORD"));
        assertEquals(
                Map.of("secret", " ${b", "max-size", "5"), source.ofSink("test", List.of("test")));
    }

    @Test
    void takesTheFirstSource() {
        assertEquals("override", source.get("DELAYMESH_CLUSTER_NAME"));
        assertEquals("6789", source.get("DELAYMESH_GRPC_PORT"));
        assertEquals("1234", source.get("DELAYMESH_HTTP_PORT"));
    }

    @Test
    void blankSettingsAreMissing() {
        assertNull(source.get("DELAYMESH_LOG_LEVEL"));
        assertNull(source.getExactly("DELAYMESH_LOG_LEVEL"));
        assertNull(source.get("DELAYMESH_REDIS_NODES"));
    }

    @Test
    void aSettingBelongsToTheLongestType() {
        SettingsSource sinks =
                TestSettings.source(
                        Map.of(
                                "DELAYMESH_SINK_A_SIZE", "1",
                                "DELAYMESH_SINK_A_B_SIZE", "2",
                                "DELAYMESH_SINK_A_B_C_MAX_SIZE", "3",
                                "DELAYMESH_SINK_AB_SIZE", "4"));
        List<String> types = List.of("a", "a-b", "a-b-c");
        assertEquals(Map.of("size", "1"), sinks.ofSink("a", types));
        assertEquals(Map.of("size", "2"), sinks.ofSink("a-b", types));
        assertEquals(Map.of("max-size", "3"), sinks.ofSink("a-b-c", types));
        assertEquals(
                Map.of("size", "2", "c-max-size", "3"), sinks.ofSink("a-b", List.of("a", "a-b")));
    }

    @Test
    void onlyTheHttpSinkGetsTheSigningKey() {
        SettingsSource sinks =
                TestSettings.source(
                        Map.of(
                                "DELAYMESH_SINK_SIGNING_KEY", " s3cret ",
                                "DELAYMESH_SINK_SIGNING_SIZE", "1"));
        List<String> types = List.of("http", "kafka", "signing");
        assertEquals(Map.of("signing-key", " s3cret "), sinks.ofSink("http", types));
        assertEquals(Map.of(), sinks.ofSink("kafka", types));
        assertEquals(Map.of("size", "1"), sinks.ofSink("signing", types));
    }
}
