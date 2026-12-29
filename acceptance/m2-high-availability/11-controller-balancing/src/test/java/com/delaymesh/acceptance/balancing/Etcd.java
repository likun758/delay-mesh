// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.balancing;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.cluster.etcd.EtcdStore;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.KeyValue;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.options.DeleteOption;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchResponse;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** One ETCD server for all tests, and direct access to it. */
final class Etcd {
    private static final GenericContainer<?> CONTAINER =
            new GenericContainer<>("quay.io/coreos/etcd:v3.7.5")
                    .withCreateContainerCmdModifier(command -> command.withEntrypoint("etcd"))
                    .withCommand(
                            "--listen-client-urls=http://0.0.0.0:2379",
                            "--advertise-client-urls=http://127.0.0.1:2379")
                    .withExposedPorts(2379)
                    .waitingFor(Wait.forLogMessage("(?s).*ready to serve client requests.*", 1));
    private static final Client CLIENT;

    static {
        CONTAINER.start();
        CLIENT = Client.builder().endpoints("http://127.0.0.1:" + port()).build();
        // Also loads the classes of the client, which can take longer than the limit of a store.
        entries("none");
    }

    private Etcd() {}

    static int port() {
        return CONTAINER.getMappedPort(2379);
    }

    static EtcdStore open(String cluster, int port) {
        return EtcdStore.create(
                new EtcdConfig(List.of("http://127.0.0.1:" + port), null, null), cluster);
    }

    static ByteSequence bytes(String text) {
        return ByteSequence.from(text, UTF_8);
    }

    private static <T> T get(CompletableFuture<T> future) {
        try {
            return future.get(20, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static List<KeyValue> entries(String prefix) {
        GetOption option = GetOption.builder().isPrefix(true).build();
        return get(CLIENT.getKVClient().get(bytes(prefix), option)).getKvs();
    }

    static Map<String, String> read(String prefix) {
        return values(prefix, entries(prefix));
    }

    /** What was there right after the latest change of a key. */
    static Map<String, String> readWhenChanged(String prefix, String key) {
        long revision =
                get(CLIENT.getKVClient().get(bytes(prefix + key)))
                        .getKvs()
                        .getFirst()
                        .getModRevision();
        GetOption option = GetOption.builder().isPrefix(true).withRevision(revision).build();
        return values(prefix, get(CLIENT.getKVClient().get(bytes(prefix), option)).getKvs());
    }

    private static Map<String, String> values(String prefix, List<KeyValue> entries) {
        Map<String, String> found = new TreeMap<>();
        for (KeyValue entry : entries) {
            found.put(
                    entry.getKey().toString(UTF_8).substring(prefix.length()),
                    entry.getValue().toString(UTF_8));
        }
        return found;
    }

    static long revision() {
        return get(CLIENT.getKVClient().get(bytes("none"))).getHeader().getRevision();
    }

    static void put(String key, String value) {
        get(CLIENT.getKVClient().put(bytes(key), bytes(value)));
    }

    static void deleteAll(String prefix) {
        DeleteOption option = DeleteOption.builder().isPrefix(true).build();
        get(CLIENT.getKVClient().delete(bytes(prefix), option));
    }

    /** Ends the lease of a key, as if it had expired. */
    static void expire(String key) {
        for (KeyValue entry : entries(key)) {
            if (entry.getKey().toString(UTF_8).equals(key)) {
                get(CLIENT.getLeaseClient().revoke(entry.getLease()));
            }
        }
    }

    static Watch.Watcher watch(String prefix, long revision, Consumer<WatchResponse> consumer) {
        WatchOption option =
                WatchOption.builder()
                        .isPrefix(true)
                        .withPrevKV(true)
                        .withRevision(revision)
                        .build();
        return CLIENT.getWatchClient().watch(bytes(prefix), option, consumer);
    }
}
