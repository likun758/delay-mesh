// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.etcdmetadata;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.github.dockerjava.api.DockerClient;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.options.CompactOption;
import io.etcd.jetcd.options.GetOption;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** One ETCD server that keeps its port and its data when it restarts, and direct access to it. */
final class EtcdServer implements AutoCloseable {
    static final String OLDEST = "v3.4.45";
    static final String LATEST = "v3.7.5";

    /** Below the ports that Linux and macOS use for outgoing connections. */
    private static final AtomicInteger NEXT_PORT =
            new AtomicInteger(ThreadLocalRandom.current().nextInt(10_000, 30_000));

    private final int port;
    private final GenericContainer<?> container;
    private final Client client;

    EtcdServer(String version) {
        port = freePort();
        container =
                new GenericContainer<>("quay.io/coreos/etcd:" + version)
                        .withCreateContainerCmdModifier(command -> command.withEntrypoint("etcd"))
                        .withCommand(
                                "--data-dir=/etcd-data",
                                "--listen-client-urls=http://0.0.0.0:2379",
                                "--advertise-client-urls=http://127.0.0.1:" + port)
                        .waitingFor(
                                Wait.forLogMessage("(?s).*ready to serve client requests.*", 1));
        container.setPortBindings(List.of("127.0.0.1:" + port + ":2379"));
        container.start();
        loadClient();
        client = Client.builder().endpoints(address()).build();
    }

    /**
     * Loads the classes of the client, which can take longer than the limit of a store. The
     * connection is closed again, because all clients share the threads of gRPC, which end only
     * together with the last connection.
     */
    private void loadClient() {
        try (Client first = Client.builder().endpoints(address()).build()) {
            get(first.getKVClient().get(bytes("none")));
        }
    }

    static String newClusterName() {
        return "test-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /** Returns a port that the system does not give to an outgoing connection before its use. */
    private static int freePort() {
        while (true) {
            int port = NEXT_PORT.getAndIncrement();
            try {
                new ServerSocket(port, 1, InetAddress.getLoopbackAddress()).close();
                return port;
            } catch (IOException e) {
                // Something else uses this port: try the next one.
            }
        }
    }

    int port() {
        return port;
    }

    private String address() {
        return "http://127.0.0.1:" + port;
    }

    EtcdStore open(String cluster) {
        return open(cluster, port);
    }

    static EtcdStore open(String cluster, int port) {
        return EtcdStore.create(
                new EtcdConfig(List.of("http://127.0.0.1:" + port), null, null), cluster);
    }

    static String prefix(String cluster) {
        return "/delaymesh/" + cluster + "/";
    }

    private static ByteSequence bytes(String text) {
        return ByteSequence.from(text, UTF_8);
    }

    static <T> T get(CompletableFuture<T> future) {
        try {
            return future.get(20, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Writes a complete key and returns the revision. */
    long put(String key, String value) {
        return get(client.getKVClient().put(bytes(key), bytes(value))).getHeader().getRevision();
    }

    long delete(String key) {
        return get(client.getKVClient().delete(bytes(key))).getHeader().getRevision();
    }

    /** Returns the values of all keys with the prefix, without the prefix. */
    Map<String, String> read(String prefix) {
        Map<String, String> found = new TreeMap<>();
        GetOption option = GetOption.builder().isPrefix(true).build();
        for (KeyValue entry : get(client.getKVClient().get(bytes(prefix), option)).getKvs()) {
            found.put(
                    entry.getKey().toString(UTF_8).substring(prefix.length()),
                    entry.getValue().toString(UTF_8));
        }
        return found;
    }

    void compact(long revision) {
        CompactOption option = CompactOption.builder().withCompactPhysical(true).build();
        get(client.getKVClient().compact(revision, option));
    }

    void revoke(long lease) {
        get(client.getLeaseClient().revoke(lease));
    }

    /** Runs etcdctl inside the container. */
    void control(String... arguments) {
        try {
            List<String> command = new java.util.ArrayList<>(List.of("etcdctl"));
            command.addAll(List.of(arguments));
            var result = container.execInContainer(command.toArray(new String[0]));
            if (result.getExitCode() != 0) {
                throw new IllegalStateException(result.getStderr());
            }
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    void stop() {
        docker().killContainerCmd(container.getContainerId()).exec();
    }

    void startAgain() {
        docker().startContainerCmd(container.getContainerId()).exec();
    }

    private DockerClient docker() {
        return container.getDockerClient();
    }

    @Override
    public void close() {
        client.close();
        container.stop();
    }
}
