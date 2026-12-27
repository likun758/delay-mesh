// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.storage.redis;

import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.github.dockerjava.api.DockerClient;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.sync.RedisCommands;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * All Redis processes of a deployment in one container. The ports are the same inside and outside,
 * because Cluster and Sentinel tell clients the addresses to connect to.
 */
final class RedisServers implements AutoCloseable {
    static final String OLDEST = "redis:5.0";
    static final String LATEST = "redis:8.12.2";
    static final String UNSUPPORTED = "redis:4.0";

    static final String PASSWORD = "secret-of-the-tests";

    /** In a cluster with three masters, each of them gets one of these time wheels. */
    static final Map<String, String> HASH_TAGS = Map.of("1", "a", "2", "b", "3", "c");

    private static final String MASTER_NAME = "orders";
    private static final String AUTH =
            " --requirepass " + PASSWORD + " --masterauth " + PASSWORD + " ";

    /**
     * Redis requires a confirmation that only trusted hosts can reach the unencrypted bus of the
     * cluster. Its ports are not published, and the servers only exist during a test.
     */
    private static final String CLUSTER =
            AUTH
                    + "--cluster-enabled yes --cluster-node-timeout 2000"
                    + " --cluster-announce-ip 127.0.0.1 --cluster-bus-port-protected-mode no"
                    + " --cluster-config-file nodes-";

    private static final String READY = "All servers are ready";

    private final RedisMode mode;
    private final List<Integer> ports;
    private final GenericContainer<?> container;
    private final RedisClient client = RedisClient.create();

    private RedisServers(RedisMode mode, String image, List<Integer> ports, String script) {
        this.mode = mode;
        this.ports = ports;
        container =
                new GenericContainer<>(image)
                        .withCreateContainerCmdModifier(command -> command.withEntrypoint("sh"))
                        .withCommand("-c", script + "echo '" + READY + "'\nwait")
                        .waitingFor(Wait.forLogMessage(".*" + READY + ".*", 1));
        container.setPortBindings(ports.stream().map(p -> "127.0.0.1:" + p + ":" + p).toList());
        container.start();
    }

    /** One server, which keeps its data when it is stopped. */
    static RedisServers standalone(String image) {
        return standalone(image, "");
    }

    static RedisServers standalone(String image, String options) {
        List<Integer> ports = freePorts(1);
        int port = ports.getFirst();
        return new RedisServers(
                RedisMode.STANDALONE,
                image,
                ports,
                server(port, AUTH + "--appendonly yes " + options) + until(port, "ping", "PONG"));
    }

    /** Three masters, each with the given number of replicas. */
    static RedisServers cluster(int replicas) {
        List<Integer> ports = freePorts(3 * (1 + replicas));
        StringBuilder script = new StringBuilder();
        for (int port : ports) {
            script.append(server(port, CLUSTER + port));
        }
        ports.forEach(port -> script.append(until(port, "ping", "PONG")));
        script.append("redis-cli -a " + PASSWORD + " --cluster create");
        ports.forEach(port -> script.append(" 127.0.0.1:").append(port));
        script.append(" --cluster-yes --cluster-replicas ").append(replicas).append("\n");
        ports.forEach(port -> script.append(until(port, "cluster info", "cluster_state:ok")));
        if (replicas > 0) {
            ports.forEach(port ->
                    script.append(
                            until(
                                    port,
                                    "info replication",
                                    "connected_slaves:1\\|link_status:up")));
        }
        return new RedisServers(RedisMode.CLUSTER, LATEST, ports, script.toString());
    }

    /** A cluster of one server, which tells clients to connect to another port. */
    static RedisServers clusterBehind(int port, int announcedPort) {
        return new RedisServers(
                RedisMode.CLUSTER,
                LATEST,
                List.of(port),
                server(port, CLUSTER + port + " --cluster-announce-port " + announcedPort)
                        + until(port, "ping", "PONG")
                        + (cli(port, "cluster addslotsrange 0 16383") + "\n")
                        + until(port, "cluster info", "cluster_state:ok"));
    }

    static int freePort() {
        return freePorts(1).getFirst();
    }

    /** A master, a replica and a Sentinel, in the order of their ports. */
    static RedisServers sentinel() {
        List<Integer> ports = freePorts(3);
        int master = ports.get(0);
        int replica = ports.get(1);
        int sentinel = ports.get(2);
        String options = AUTH + "--replica-announce-ip 127.0.0.1";
        String config =
                String.join(
                        "\\n",
                        "port " + sentinel,
                        "sentinel monitor " + MASTER_NAME + " 127.0.0.1 " + master + " 1",
                        "sentinel auth-pass " + MASTER_NAME + " " + PASSWORD,
                        "sentinel down-after-milliseconds " + MASTER_NAME + " 2000",
                        "");
        return new RedisServers(
                RedisMode.SENTINEL,
                LATEST,
                ports,
                server(master, options)
                        + server(replica, options + " --replicaof 127.0.0.1 " + master)
                        + until(replica, "info replication", "master_link_status:up")
                        + ("printf '" + config + "' > sentinel.conf\n")
                        + "redis-server sentinel.conf --sentinel &\n"
                        + ("until redis-cli -p " + sentinel)
                        + " info sentinel | grep -q slaves=1; do sleep 0.1; done\n");
    }

    private static String server(int port, String options) {
        return "redis-server --protected-mode no --save '' --port " + port + options + " &\n";
    }

    private static String until(int port, String command, String expected) {
        return "until "
                + cli(port, command)
                + (" | grep -q '" + expected)
                + "'; do sleep 0.1; done\n";
    }

    private static String cli(int port, String command) {
        return "redis-cli -p " + port + " -a " + PASSWORD + " " + command;
    }

    /** Below the range from which systems choose the ports of outgoing connections. */
    private static List<Integer> freePorts(int count) {
        List<Integer> ports = new ArrayList<>();
        while (ports.size() < count) {
            int port = ThreadLocalRandom.current().nextInt(20_000, 32_000);
            if (!ports.contains(port) && isFree(port)) {
                ports.add(port);
            }
        }
        return ports;
    }

    private static boolean isFree(int port) {
        try (ServerSocket socket = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
            return socket.isBound();
        } catch (IOException e) {
            return false;
        }
    }

    int port(int index) {
        return ports.get(index);
    }

    /** The settings of the plugin. */
    Map<String, String> config() {
        List<Integer> nodes = mode == RedisMode.SENTINEL ? ports.subList(2, 3) : ports;
        return Map.of(
                "mode",
                mode.name().toLowerCase(Locale.ROOT),
                "nodes",
                nodes.stream().map(port -> "127.0.0.1:" + port).collect(Collectors.joining(",")),
                "password",
                PASSWORD,
                "sentinel-master",
                MASTER_NAME);
    }

    /** Connects directly to a server, until this object is closed. */
    RedisCommands<String, String> commands(int index) {
        return client.connect(
                        RedisURI.builder()
                                .withHost("127.0.0.1")
                                .withPort(ports.get(index))
                                .withPassword(PASSWORD.toCharArray())
                                .withTimeout(Duration.ofSeconds(10))
                                .build())
                .sync();
    }

    /**
     * Returns whether a server has this role. False if it does not answer, because Sentinel closes
     * all connections of a master that it replaces.
     */
    boolean hasRole(int index, String role) {
        return execute(cli(ports.get(index), "info replication")).contains("role:" + role);
    }

    /** Ends all processes at once, without closing the container. */
    void kill() {
        docker().killContainerCmd(container.getContainerId()).exec();
    }

    void startAgain() {
        docker().startContainerCmd(container.getContainerId()).exec();
    }

    void pause() {
        docker().pauseContainerCmd(container.getContainerId()).exec();
    }

    void resume() {
        docker().unpauseContainerCmd(container.getContainerId()).exec();
    }

    /** Ends one server. */
    void stopServer(int index) {
        execute(cli(ports.get(index), "shutdown nosave"));
    }

    /** Lets the replica take over from a master that keeps running. */
    void failOver() {
        execute("redis-cli -p " + ports.get(2) + " sentinel failover " + MASTER_NAME);
    }

    private String execute(String command) {
        try {
            return container.execInContainer("sh", "-c", command).getStdout();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private DockerClient docker() {
        return container.getDockerClient();
    }

    @Override
    public void close() {
        client.shutdown(Duration.ZERO, Duration.ofSeconds(2));
        container.stop();
    }

    static String newClusterName() {
        return "test-" + UUID.randomUUID();
    }

    /** Opens a plugin. */
    static RedisStoragePlugin open(Map<String, String> config, String clusterName, Clock clock) {
        RedisStoragePlugin plugin = new RedisStoragePlugin();
        plugin.init(new Context(clusterName, new HashMap<>(config), clock));
        return plugin;
    }

    /** Opens a plugin with a new cluster name and {@link #HASH_TAGS time wheels} in epoch 1. */
    RedisStoragePlugin openWithTimeWheels() {
        RedisStoragePlugin plugin = open(config(), newClusterName(), Clock.systemUTC());
        HASH_TAGS.forEach((twId, hashTag) -> {
            plugin.saveTimeWheel(new TimeWheelMeta(twId, hashTag), 4);
            plugin.takeOver(twId, 1);
        });
        return plugin;
    }

    record Context(String clusterName, Map<String, String> config, Clock clock)
            implements PluginContext {}
}
