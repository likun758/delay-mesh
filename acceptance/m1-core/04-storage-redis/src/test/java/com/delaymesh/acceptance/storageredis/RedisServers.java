// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.storageredis;

import com.delaymesh.spi.storage.StoragePlugin;
import com.github.dockerjava.api.DockerClient;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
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
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * One container with all processes of a Redis deployment. They use the same ports inside and
 * outside, so that the addresses that Cluster and Sentinel report are valid for the tests, and that
 * a server has the same address after a restart.
 */
final class RedisServers implements AutoCloseable {
    static final String PASSWORD = "password-Kv93";

    /** The port of the cluster bus is not published, so that only the container can reach it. */
    private static final String CLUSTER =
            "--requirepass "
                    + PASSWORD
                    + " --masterauth "
                    + PASSWORD
                    + " --cluster-enabled yes"
                    + " --cluster-announce-ip 127.0.0.1 --cluster-bus-port-protected-mode no";

    private static final String READY = "All servers are ready";

    private final GenericContainer<?> container;
    private final String mode;
    private final List<Integer> ports;
    private final RedisClient client = RedisClient.create();

    private RedisServers(String mode, String image, List<Integer> ports, String script) {
        this.mode = mode;
        this.ports = ports;
        container =
                new GenericContainer<>(image)
                        .withCreateContainerCmdModifier(command -> command.withEntrypoint("sh"))
                        .withCommand("-c", script + "\necho '" + READY + "'\nwait")
                        .waitingFor(Wait.forLogMessage(".*" + READY + ".*", 1));
        container.setPortBindings(ports.stream().map(p -> "127.0.0.1:" + p + ":" + p).toList());
    }

    /** A single server that keeps its data when its process is killed. */
    static RedisServers standalone(String image) {
        int port = freePorts(1).getFirst();
        return start(
                new RedisServers(
                        "standalone",
                        image,
                        List.of(port),
                        server(
                                        port,
                                        "--requirepass "
                                                + PASSWORD
                                                + " --appendonly yes --appendfsync no")
                                + ready(port)));
    }

    /** Three masters without replicas. */
    static RedisServers cluster(String image) {
        return cluster(image, 3, "", "");
    }

    private static RedisServers cluster(String image, int count, String option, String settings) {
        List<Integer> ports = freePorts(count);
        StringBuilder script = new StringBuilder();
        for (int port : ports) {
            script.append(
                    server(
                            port,
                            CLUSTER + settings + " --cluster-config-file nodes-" + port + ".conf"));
        }
        ports.forEach(port -> script.append(ready(port)));
        script.append("redis-cli -a ").append(PASSWORD).append(" --cluster create");
        ports.forEach(port -> script.append(" 127.0.0.1:").append(port));
        script.append(option).append(" --cluster-yes\n");
        ports.forEach(port -> script.append(clusterReady(port)));
        if (!option.isEmpty()) {
            for (int port : ports) {
                script.append("until ")
                        .append(cli(port))
                        .append("info replication | grep -qE")
                        .append(" 'connected_slaves:1|link_status:up'; do sleep 0.1; done\n");
            }
        }
        return start(new RedisServers("cluster", image, ports, script.toString()));
    }

    /** A cluster of one server, which tells its clients to connect to another port. */
    static RedisServers clusterBehind(String image, int announcedPort) {
        int port = freePorts(1).getFirst();
        return start(
                new RedisServers(
                        "cluster",
                        image,
                        List.of(port),
                        server(port, CLUSTER + " --cluster-announce-port " + announcedPort)
                                + ready(port)
                                + cli(port)
                                + "cluster addslotsrange 0 16383\n"
                                + clusterReady(port)));
    }

    /** Three masters with one replica each. */
    static RedisServers clusterWithReplicas(String image) {
        return cluster(image, 6, " --cluster-replicas 1", " --cluster-node-timeout 2000");
    }

    /** A master, a replica and one Sentinel, whose addresses are the ports 0, 1 and 2. */
    static RedisServers sentinel(String image) {
        List<Integer> ports = freePorts(3);
        String auth = " --requirepass " + PASSWORD + " --masterauth " + PASSWORD;
        String announce = " --replica-announce-ip 127.0.0.1";
        String config =
                String.join(
                        "\\n",
                        "port " + ports.get(2),
                        "sentinel monitor orders 127.0.0.1 " + ports.get(0) + " 1",
                        "sentinel auth-pass orders " + PASSWORD,
                        "sentinel down-after-milliseconds orders 2000",
                        "sentinel failover-timeout orders 10000");
        String script =
                server(ports.get(0), auth + announce)
                        + server(
                                ports.get(1),
                                auth + announce + " --replicaof 127.0.0.1 " + ports.get(0))
                        + ready(ports.get(0))
                        + ready(ports.get(1))
                        + "until "
                        + cli(ports.get(1))
                        + "info replication | grep -q master_link_status:up; do sleep 0.1; done\n"
                        + "printf '"
                        + config
                        + "\\n' > sentinel.conf\n"
                        + "redis-server sentinel.conf --sentinel &\n"
                        + "until redis-cli -p "
                        + ports.get(2)
                        + " info sentinel | grep -q slaves=1; do sleep 0.1; done\n";
        return start(new RedisServers("sentinel", image, ports, script));
    }

    private static RedisServers start(RedisServers servers) {
        servers.container.start();
        return servers;
    }

    private static String server(int port, String options) {
        return "redis-server --port "
                + port
                + " --protected-mode no --save '' --appendfilename "
                + port
                + ".aof "
                + options
                + " &\n";
    }

    private static String ready(int port) {
        return "until " + cli(port) + "ping | grep -q PONG; do sleep 0.1; done\n";
    }

    private static String clusterReady(int port) {
        return "until "
                + cli(port)
                + "cluster info | grep -q cluster_state:ok; do sleep 0.1; done\n";
    }

    private static String cli(int port) {
        return "redis-cli -p " + port + " -a " + PASSWORD + " ";
    }

    /** Below the range from which systems choose the ports of outgoing connections. */
    private static List<Integer> freePorts(int count) {
        List<Integer> ports = new ArrayList<>();
        while (ports.size() < count) {
            int port = ThreadLocalRandom.current().nextInt(20_000, 32_000);
            try (ServerSocket socket =
                    new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
                if (!ports.contains(socket.getLocalPort())) {
                    ports.add(socket.getLocalPort());
                }
            } catch (IOException e) {
                // In use: try another one.
            }
        }
        return ports;
    }

    int port() {
        return ports.getFirst();
    }

    /** Returns the settings of the plugin. */
    Map<String, String> config() {
        List<Integer> nodes = mode.equals("sentinel") ? List.of(ports.get(2)) : ports;
        return Map.of(
                "sentinel-master",
                "orders",
                "mode",
                mode,
                "nodes",
                nodes.stream().map(p -> "127.0.0.1:" + p).collect(Collectors.joining(",")),
                "password",
                PASSWORD);
    }

    /** Connects directly to one of the servers. The connection ends with this object. */
    RedisCommands<String, String> commands(int index) {
        return connect(index).sync();
    }

    StatefulRedisConnection<String, String> connect(int index) {
        return client.connect(
                RedisURI.builder()
                        .withHost("127.0.0.1")
                        .withPort(ports.get(index))
                        .withPassword(PASSWORD.toCharArray())
                        .withTimeout(Duration.ofSeconds(20))
                        .build());
    }

    List<RedisCommands<String, String>> allCommands() {
        List<RedisCommands<String, String>> all = new ArrayList<>();
        for (int i = 0; i < ports.size(); i++) {
            all.add(commands(i));
        }
        return all;
    }

    void stop() {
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

    /** Returns the port of the server of a cluster that has the given slot. */
    int masterOf(int slot) {
        // Any server that is still running knows it.
        String nodes = "";
        for (int port : ports) {
            nodes = execute("sh", "-c", cli(port) + "cluster nodes");
            if (nodes.contains("master")) {
                break;
            }
        }
        for (String node : nodes.lines().toList()) {
            String[] fields = node.split(" ");
            if (!fields[2].contains("master") || fields[2].contains("fail")) {
                continue;
            }
            for (int i = 8; i < fields.length; i++) {
                String[] range = fields[i].split("-");
                if (Integer.parseInt(range[0]) <= slot
                        && slot <= Integer.parseInt(range[range.length - 1])) {
                    return Integer.parseInt(fields[1].replaceAll(".*:(\\d+)@.*", "$1"));
                }
            }
        }
        // Between the failure and the promotion of the replica.
        throw new RedisException("no server has the slot");
    }

    /** Ends only the process that uses the given port. */
    void stopServer(int port) {
        execute("sh", "-c", cli(port) + "shutdown nosave");
    }

    private String execute(String... command) {
        try {
            return container.execInContainer(command).getStdout();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** Lets the replica take over, which needs a few seconds. */
    void failOver() {
        String output =
                execute(
                        "redis-cli",
                        "-p",
                        ports.get(2).toString(),
                        "sentinel",
                        "failover",
                        "orders");
        if (!output.contains("OK")) {
            throw new IllegalStateException("no failover: " + output);
        }
    }

    private DockerClient docker() {
        return container.getDockerClient();
    }

    @Override
    public void close() {
        client.shutdown(Duration.ZERO, Duration.ofSeconds(5));
        container.stop();
    }

    /** Finds the plugin like the server does. It has not been initialized. */
    static StoragePlugin newPlugin() {
        return ServiceLoader.load(StoragePlugin.class).stream()
                .map(ServiceLoader.Provider::get)
                .filter(plugin -> plugin.type().equals("redis"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("the plugin is not registered"));
    }

    static String newClusterName() {
        return "acceptance-" + UUID.randomUUID();
    }

    static StoragePlugin open(Map<String, String> config, String clusterName, Clock clock) {
        StoragePlugin plugin = newPlugin();
        plugin.init(new Context(clusterName, new HashMap<>(config), clock));
        return plugin;
    }
}
