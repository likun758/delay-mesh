// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.m1;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdStore;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import org.testcontainers.containers.Container.ExecResult;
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
        REDIS.start();
        ETCD.start();
        // The first operation also loads the client, which can take longer than its limit.
        try (EtcdStore etcd = etcd("first")) {
            Waiting.until(60, () -> canRead(etcd));
        }
    }

    private Services() {}

    private static boolean canRead(EtcdStore etcd) {
        try {
            etcd.readAll();
            return true;
        } catch (EtcdException e) {
            return false;
        }
    }

    /** Turns on AOF, gives Redis a follower, and deletes everything. */
    static void emptyRedisWithFollower() {
        Follower.CONTAINER.isRunning();
        redis("CONFIG", "SET", "appendonly", "yes");
        redis("FLUSHALL");
        Waiting.until(60, () -> redis("INFO", "replication").contains("state=online"));
    }

    private static String redis(String... arguments) {
        List<String> command = new ArrayList<>(List.of("redis-cli"));
        command.addAll(List.of(arguments));
        try {
            ExecResult result = REDIS.execInContainer(command.toArray(String[]::new));
            if (result.getExitCode() != 0) {
                throw new IllegalStateException(result.getStderr());
            }
            return result.getStdout();
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Only started by the measurements. */
    private static final class Follower {
        private static final GenericContainer<?> CONTAINER =
                new GenericContainer<>("redis:8.12.2")
                        .withExposedPorts(6379)
                        .withCommand("redis-server", "--replicaof", address(), "6379");

        static {
            CONTAINER.start();
        }

        private static String address() {
            return REDIS.getContainerInfo()
                    .getNetworkSettings()
                    .getNetworks()
                    .values()
                    .iterator()
                    .next()
                    .getIpAddress();
        }
    }

    static int redisPort() {
        return REDIS.getMappedPort(6379);
    }

    static int etcdPort() {
        return ETCD.getMappedPort(2379);
    }

    static EtcdStore etcd(String cluster) {
        return EtcdStore.create(
                new EtcdConfig(List.of("http://127.0.0.1:" + etcdPort()), null, null), cluster);
    }

    /**
     * Returns a port that is free, and that the system does not give to an outgoing connection
     * before the node uses it.
     */
    static int freePort() {
        while (true) {
            int port = NEXT_PORT.getAndIncrement();
            try {
                requireFree(port, null);
                // Another program may use it on this address only.
                requireFree(port, InetAddress.getLoopbackAddress());
                return port;
            } catch (IOException e) {
                // Something else uses this port: try the next one.
            }
        }
    }

    private static void requireFree(int port, InetAddress address) throws IOException {
        new ServerSocket(port, 1, address).close();
    }
}
