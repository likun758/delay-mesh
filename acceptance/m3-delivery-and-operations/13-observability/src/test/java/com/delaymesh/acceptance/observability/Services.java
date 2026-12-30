// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** One Redis and one ETCD server for all tests. Each test uses a cluster of its own. */
final class Services {
    /** Below the ports for outgoing connections, and different when tests run side by side. */
    private static final AtomicInteger NEXT_PORT =
            new AtomicInteger(ThreadLocalRandom.current().nextInt(10_000, 30_000));

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:8.12.2").withExposedPorts(6379);
    private static final GenericContainer<?> ETCD =
            new GenericContainer<>("quay.io/coreos/etcd:v3.7.5")
                    .withCreateContainerCmdModifier(command -> command.withEntrypoint("etcd"))
                    .withCommand(
                            "--listen-client-urls=http://0.0.0.0:2379",
                            "--advertise-client-urls=http://127.0.0.1:2379")
                    .withExposedPorts(2379)
                    .waitingFor(Wait.forLogMessage("(?s).*ready to serve client requests.*", 1));

    static {
        Stream.of(REDIS, ETCD).parallel().forEach(GenericContainer::start);
    }

    private Services() {}

    static int redisPort() {
        return REDIS.getMappedPort(6379);
    }

    static int etcdPort() {
        return ETCD.getMappedPort(2379);
    }

    /** Makes the storage believe that each time wheel of a cluster has a later Leader. */
    static void raiseEpochs(String cluster, int timeWheels) {
        String keys = redis("--scan", "--pattern", "*" + cluster + "*}:epoch");
        assertEquals(timeWheels, keys.lines().count(), keys);
        keys.lines().forEach(key -> assertEquals("OK", redis("SET", key, "1000000").strip()));
    }

    private static String redis(String... arguments) {
        String[] command =
                Stream.concat(Stream.of("redis-cli"), Stream.of(arguments)).toArray(String[]::new);
        try {
            return REDIS.execInContainer(command).getStdout();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Returns a port that the system does not give to an outgoing connection before its use. */
    static int freePort() {
        while (true) {
            int port = NEXT_PORT.getAndIncrement();
            try {
                new ServerSocket(port, 1, null).close();
                // Another program may use it on this address only.
                new ServerSocket(port, 1, InetAddress.getLoopbackAddress()).close();
                return port;
            } catch (IOException e) {
                // Something else uses this port: try the next one.
            }
        }
    }
}
