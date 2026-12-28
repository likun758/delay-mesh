// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/** Redis and ETCD for one test class. */
final class TestServices implements AutoCloseable {
    private final GenericContainer<?> redis =
            new GenericContainer<>(DockerImageName.parse("redis:8.12.2")).withExposedPorts(6379);
    private final GenericContainer<?> etcd =
            new GenericContainer<>(DockerImageName.parse("quay.io/coreos/etcd:v3.7.5"))
                    .withExposedPorts(2379)
                    .withCommand(
                            "etcd",
                            "--listen-client-urls=http://0.0.0.0:2379",
                            "--advertise-client-urls=http://127.0.0.1:2379")
                    .waitingFor(Wait.forHttp("/health").forPort(2379));

    TestServices() {
        try {
            redis.start();
            etcd.start();
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    String redisNode() {
        return redis.getHost() + ":" + redis.getMappedPort(6379);
    }

    String etcdEndpoint() {
        return "http://" + etcd.getHost() + ":" + etcd.getMappedPort(2379);
    }

    /** Redis keeps its connections, but does not answer any more. */
    void pauseRedis() {
        DockerClientFactory.instance().client().pauseContainerCmd(redis.getContainerId()).exec();
    }

    void unpauseRedis() {
        DockerClientFactory.instance().client().unpauseContainerCmd(redis.getContainerId()).exec();
    }

    void stopEtcd() {
        etcd.stop();
    }

    @Override
    public void close() {
        redis.stop();
        etcd.stop();
    }
}
