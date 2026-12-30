// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.storage.redis.RedisStoragePlugin;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** One Redis and one ETCD server for all tests. Each test uses a cluster of its own. */
final class Services {
    /** Below the ports for outgoing connections, and different when tests run side by side. */
    private static final AtomicInteger NEXT_PORT =
            new AtomicInteger(ThreadLocalRandom.current().nextInt(10_000, 30_000));

    private static final GenericContainer<?> REDIS = newRedis();
    private static final GenericContainer<?> ETCD = newEtcd();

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

    static GenericContainer<?> newRedis() {
        return new GenericContainer<>("redis:8.12.2").withExposedPorts(6379);
    }

    static GenericContainer<?> newEtcd() {
        return new GenericContainer<>("quay.io/coreos/etcd:v3.7.5")
                .withCreateContainerCmdModifier(command -> command.withEntrypoint("etcd"))
                .withCommand(
                        "--listen-client-urls=http://0.0.0.0:2379",
                        "--advertise-client-urls=http://127.0.0.1:2379")
                .withExposedPorts(2379)
                .waitingFor(Wait.forLogMessage("(?s).*ready to serve client requests.*", 1));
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

    /** Direct access to the messages of a cluster. */
    static StoragePlugin storage(String cluster) {
        StoragePlugin storage = new RedisStoragePlugin();
        storage.init(
                new PluginContext() {
                    @Override
                    public String clusterName() {
                        return cluster;
                    }

                    @Override
                    public Map<String, String> config() {
                        return Map.of("nodes", "127.0.0.1:" + redisPort());
                    }

                    @Override
                    public Clock clock() {
                        return Clock.systemUTC();
                    }
                });
        return storage;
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
