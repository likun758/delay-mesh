// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.ingressrouting;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;

/** A Redis and an ETCD server that nobody can use without a password. */
final class SecuredServices implements AutoCloseable {
    static final String USER = "delaymesh-user";

    private final GenericContainer<?> redis;
    private final GenericContainer<?> etcd = Services.newEtcd();

    SecuredServices(String redisPassword, String etcdPassword) {
        redis =
                Services.newRedis()
                        .withCommand(
                                "redis-server",
                                "--user",
                                USER,
                                "on",
                                ">" + redisPassword,
                                "~*",
                                "&*",
                                "+@all",
                                "--user",
                                "default",
                                "off");
        redis.start();
        etcd.start();
        control("user", "add", "root:" + etcdPassword);
        control("user", "grant-role", "root", "root");
        control("auth", "enable");
    }

    private void control(String... arguments) {
        String[] command = new String[arguments.length + 1];
        command[0] = "etcdctl";
        System.arraycopy(arguments, 0, command, 1, arguments.length);
        try {
            ExecResult result = etcd.execInContainer(command);
            assertEquals(0, result.getExitCode(), result::getStderr);
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    int redisPort() {
        return redis.getMappedPort(6379);
    }

    int etcdPort() {
        return etcd.getMappedPort(2379);
    }

    @Override
    public void close() {
        redis.stop();
        etcd.stop();
    }
}
