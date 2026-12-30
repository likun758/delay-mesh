// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ProducerSettingsTest {
    @TempDir private Path directory;

    private Map<String, Object> read(String content, boolean isRestricted) throws IOException {
        Path file = directory.resolve("client.properties");
        Files.writeString(file, content);
        return ProducerSettings.read(file.toString(), isRestricted);
    }

    private static void assertSafe(Map<String, Object> settings) {
        assertEquals("all", settings.get("acks"));
        assertEquals(true, settings.get("enable.idempotence"));
        assertEquals(3_000, settings.get("max.block.ms"));
        assertEquals(3_000, settings.get("request.timeout.ms"));
        assertEquals(5_000, settings.get("delivery.timeout.ms"));
    }

    @Test
    void theFileIsOptional() {
        assertSafe(ProducerSettings.read(null, false));
    }

    @Test
    void addsTheParametersOfTheFile() throws IOException {
        Map<String, Object> settings =
                read("# A comment\nlinger.ms = 2000\ncompression.type: lz4\n", false);
        assertSafe(settings);
        assertEquals("2000", settings.get("linger.ms"));
        assertEquals("lz4", settings.get("compression.type"));
    }

    private void assertRefused(String content, boolean isRestricted, String name) {
        IllegalArgumentException e =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> read("client.id=s3cret\n" + content, isRestricted));
        assertTrue(e.getMessage().endsWith(": " + name), e.getMessage());
        assertTrue(e.getMessage().contains("DELAYMESH_SINK_KAFKA_CLIENT_CONFIG"));
        assertFalse(e.getMessage().contains("s3cret"), e.getMessage());
        assertNull(e.getCause());
    }

    @ParameterizedTest
    @CsvSource({
        "acks, all",
        "enable.idempotence, true",
        "max.block.ms, 3000",
        "request.timeout.ms, 3000",
        "delivery.timeout.ms, 5000",
        "key.serializer, s3cret",
        "value.serializer, s3cret",
        "bootstrap.servers, s3cret:1",
        "bootstrap.resolve.timeout.ms, 0",
        "transactional.id, s3cret",
        "retries, 0",
        "max.in.flight.requests.per.connection, 6",
        "linger.ms, 2001",
        "linger.ms, s3cret",
        "compression.type, s3cret"
    })
    void refusesWhatWouldBreakADelivery(String name, String value) {
        assertRefused(name + "=" + value, true, name);
    }

    @ParameterizedTest
    @ValueSource(strings = {"sasl.jaas.config", "sasl.mechanism", "ssl.keystore.location"})
    void aLoginNeedsAList(String name) throws IOException {
        assertRefused(name + "=s3cret", false, name);
        assertEquals("s3cret", read(name + "=s3cret", true).get(name));
    }

    @Test
    void theFileMustBeReadable() {
        String missing = directory.resolve("missing").toString();
        assertThrows(IllegalArgumentException.class, () -> ProducerSettings.read(missing, true));
        assertThrows(
                IllegalArgumentException.class,
                () -> ProducerSettings.read(directory.toString(), true));
    }
}
