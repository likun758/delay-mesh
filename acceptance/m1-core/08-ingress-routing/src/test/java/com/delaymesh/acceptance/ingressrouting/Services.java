// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import com.delaymesh.cluster.etcd.EtcdConfig;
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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** One Redis and one ETCD server for all tests. Each test uses a cluster of its own. */
final class Services {
    private static final GenericContainer<?> REDIS = newRedis();
    private static final GenericContainer<?> ETCD = newEtcd();

    static {
        REDIS.start();
        ETCD.start();
    }

    private Services() {}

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

    static int freePort() {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
