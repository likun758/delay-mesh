// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.delaymesh.spi.DeliveryResult;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.Test;

class ProducerFactoryTest {
    private final List<Map<String, Object>> created = new ArrayList<>();

    private ProducerFactory factory(String allowed) {
        return new ProducerFactory(
                Map.of("acks", "all"),
                new ServerPolicy(allowed == null ? null : BootstrapServers.parse(allowed)),
                ProducerFactoryTest::find,
                settings -> {
                    created.add(settings);
                    return new MockProducer<>();
                });
    }

    /** The names contain their addresses, with x instead of dots. */
    private static InetAddress[] find(String name) throws UnknownHostException {
        if (name.equals("unknown")) {
            throw new UnknownHostException(name);
        }
        return Arrays.stream(name.split("-"))
                .skip(1)
                .map(address -> Addresses.parse(address.replace('x', '.')))
                .toArray(InetAddress[]::new);
    }

    private static DeliveryResult failure(ProducerFactory factory, String servers) {
        return assertThrows(
                        SendFailedException.class,
                        () -> factory.create(BootstrapServers.parse(servers)))
                .result();
    }

    @Test
    void addsTheServers() {
        factory(null).create(BootstrapServers.parse("n-10x0x0x1:2,unknown:1,10.0.0.2:3"));
        assertEquals(
                List.of(
                        Map.of(
                                "acks",
                                "all",
                                "bootstrap.servers",
                                "10.0.0.2:3,n-10x0x0x1:2,unknown:1")),
                created);
    }

    @Test
    void checksEveryAddress() {
        for (String servers :
                List.of("n-10x0x0x1-169x254x0x1:1", "n-10x0x0x1:1,m-127x0x0x1:1", "127.0.0.1:1")) {
            assertEquals("SINK_TARGET_NOT_ALLOWED", failure(factory(null), servers).errorCode());
        }
        String listed = "n-169x254x0x1:1";
        assertEquals("SINK_TARGET_NOT_ALLOWED", failure(factory(listed), listed).errorCode());
        assertEquals(List.of(), created);
        factory("n-127x0x0x1:1").create(BootstrapServers.parse("n-127x0x0x1:1"));
        assertEquals(1, created.size());
    }

    @Test
    void needsAnAddress() {
        assertSame(KafkaResults.UNAVAILABLE, failure(factory(null), "unknown:1,unknown:2"));
        assertSame(KafkaResults.UNAVAILABLE, failure(factory(null), "none:1"));
        assertEquals(List.of(), created);
    }

    /**
     * With the real client, which looks up the name once more. DNS cannot even ask for a name with
     * a part this long. Others are not safe: some networks have an address for every name.
     */
    @Test
    void aNameMayDisappearBeforeTheClientLooksItUp() {
        ProducerFactory factory =
                new ProducerFactory(
                        ProducerSettings.read(null, false),
                        new ServerPolicy(null),
                        name -> new InetAddress[] {Addresses.parse("10.0.0.1")},
                        KafkaProducer::new);
        String name = "a".repeat(64);
        BootstrapServers servers =
                new BootstrapServers(
                        List.of(new BootstrapServers.Server(name + ":1", new Host(name, null))));
        SendFailedException e =
                assertThrows(SendFailedException.class, () -> factory.create(servers));
        assertSame(KafkaResults.UNAVAILABLE, e.result());
    }

    @Test
    void theNumberOfOpenProducersIsLimited() {
        ProducerFactory factory = factory(null);
        BootstrapServers servers = BootstrapServers.parse("10.0.0.1:1");
        List<Producer<byte[], byte[]>> open = new ArrayList<>();
        for (int i = 0; i < ProducerFactory.MAX_OPEN; i++) {
            open.add(factory.create(servers));
        }
        assertSame(KafkaResults.BUSY, failure(factory, "10.0.0.1:1"));
        open.forEach(factory::close);
        factory.awaitClosed(Duration.ofSeconds(60));
        assertTrue(open.stream().allMatch(producer -> ((MockProducer<?, ?>) producer).closed()));
        // Nothing can be opened again.
        assertSame(KafkaResults.BUSY, failure(factory, "10.0.0.1:1"));
    }

    @Test
    void aProducerThatWasNotCreatedDoesNotCount() {
        ProducerFactory factory =
                new ProducerFactory(
                        Map.of(),
                        new ServerPolicy(null),
                        ProducerFactoryTest::find,
                        settings -> {
                            throw new IllegalStateException("not created");
                        });
        BootstrapServers servers = BootstrapServers.parse("10.0.0.1:1");
        for (int i = 0; i < 2 * ProducerFactory.MAX_OPEN; i++) {
            assertThrows(IllegalStateException.class, () -> factory.create(servers));
        }
    }
}
