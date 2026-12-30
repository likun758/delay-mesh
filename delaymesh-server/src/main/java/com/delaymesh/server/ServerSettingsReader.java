// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import com.delaymesh.api.AccessTokens;
import com.delaymesh.api.ApiAccess;
import com.delaymesh.cluster.ClusterConfig;
import com.delaymesh.cluster.etcd.EtcdConfig;
import com.delaymesh.delivery.DeliveryConfig;
import com.delaymesh.timewheel.TimeWheelConfig;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Reads and checks all settings, so that all problems are reported at once. */
final class ServerSettingsReader {
    private static final Pattern CLUSTER_NAME = Pattern.compile("[a-z0-9-]{1,32}");
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9._-]{1,128}");
    private static final Pattern HOST = Pattern.compile("[^\\s/:@]{1,253}");
    private static final Pattern NODE = Pattern.compile("[^\\s/:@]+:([0-9]{1,5})");
    private static final Pattern NUMBER = Pattern.compile("[0-9]{1,18}");
    private static final Pattern RETENTION = Pattern.compile("([0-9]{1,9})([smhd])");
    private static final Pattern RATIO = Pattern.compile("[0-9]*\\.?[0-9]+([eE]-?[0-9]{1,2})?");

    /** Visible ASCII characters except the comma, which separates tokens. */
    private static final Pattern TOKEN = Pattern.compile("[!-+\\--~]{16,256}");

    /** Without anything that browsers leave out, such as a path or a user name. */
    private static final Pattern ORIGIN =
            Pattern.compile("(https?)://([a-z0-9._-]+|\\[[0-9a-f:.]+])(?::([0-9]{1,5}))?");

    private static final Set<String> REDIS_MODES = Set.of("standalone", "sentinel", "cluster");
    private static final Set<String> LOG_LEVELS = Set.of("TRACE", "DEBUG", "INFO", "WARN", "ERROR");
    private static final double DEFAULT_SAMPLING_RATIO = 0.1;
    private static final int MAX_PORT = 65_535;
    private static final int MAX_TIME_WHEELS = 64;
    private static final int MAX_DELIVERIES = 100_000;
    private static final Duration MAX_RETENTION = Duration.ofDays(365);

    private final SettingsSource source;
    private final List<String> problems = new ArrayList<>();

    ServerSettingsReader(SettingsSource source) {
        this.source = source;
    }

    ServerSettings read() {
        int httpPort = port("DELAYMESH_HTTP_PORT", 8080);
        int managementPort = port("DELAYMESH_MANAGEMENT_PORT", 8081);
        int grpcPort = port("DELAYMESH_GRPC_PORT", 9080);
        if (httpPort == managementPort || httpPort == grpcPort || managementPort == grpcPort) {
            problems.add(
                    "DELAYMESH_HTTP_PORT, DELAYMESH_MANAGEMENT_PORT and DELAYMESH_GRPC_PORT"
                            + " must be different");
        }
        ClusterConfig cluster = readCluster(grpcPort);
        EtcdConfig etcd = readEtcd();
        Map<String, String> redis = readRedis();
        TimeWheelConfig timeWheels =
                new TimeWheelConfig(
                        number("DELAYMESH_TIMEWHEEL_MAX_ENTRIES", 2_000_000, Long.MAX_VALUE),
                        number("DELAYMESH_TIMEWHEEL_MAX_PENDING", 500_000, Long.MAX_VALUE));
        DeliveryConfig delivery =
                new DeliveryConfig(
                        (int) number("DELAYMESH_DELIVERY_MAX_INFLIGHT", 1_000, MAX_DELIVERIES),
                        (int)
                                number(
                                        "DELAYMESH_DELIVERY_MAX_INFLIGHT_PER_DESTINATION",
                                        200,
                                        MAX_DELIVERIES));
        TelemetrySettings telemetry =
                new TelemetrySettings(tracesUrl(), samplingRatio(), metricsEnabled());
        String logLevel = source.get("DELAYMESH_LOG_LEVEL");
        if (logLevel != null && !LOG_LEVELS.contains(logLevel)) {
            problems.add("DELAYMESH_LOG_LEVEL must be TRACE, DEBUG, INFO, WARN or ERROR");
        }
        ApiAccess access =
                new ApiAccess(
                        tokens(ServerSettings.API_TOKENS),
                        tokens(ServerSettings.ADMIN_TOKENS),
                        adminOrigins());
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(
                    "The settings are not valid: " + String.join("; ", problems));
        }
        return new ServerSettings(
                httpPort,
                managementPort,
                cluster,
                etcd,
                redis,
                timeWheels,
                delivery,
                telemetry,
                logLevel,
                access);
    }

    private int port(String name, int defaultValue) {
        return (int) number(name, defaultValue, MAX_PORT);
    }

    /** Reads a number between 1 and a maximum. */
    private long number(String name, long defaultValue, long max) {
        String value = source.get(name);
        if (value == null) {
            return defaultValue;
        }
        long number = NUMBER.matcher(value).matches() ? Long.parseLong(value) : 0;
        if (number < 1 || number > max) {
            problems.add(
                    max == Long.MAX_VALUE
                            ? name + " must be a number greater than 0"
                            : name + " must be a number between 1 and " + max);
        }
        return number;
    }

    private String text(String name, String defaultValue, Pattern format, String requirement) {
        String value = source.get(name);
        if (value == null) {
            value = defaultValue;
        }
        if (!format.matcher(value).matches()) {
            problems.add(name + " must be " + requirement);
        }
        return value;
    }

    private ClusterConfig readCluster(int grpcPort) {
        String name =
                text(
                        "DELAYMESH_CLUSTER_NAME",
                        "default",
                        CLUSTER_NAME,
                        "1 to 32 lowercase letters, digits or hyphens");
        String hostName = "";
        if (source.get("DELAYMESH_NODE_ID") == null
                || source.get("DELAYMESH_ADVERTISED_HOST") == null) {
            hostName = hostName();
        }
        String nodeId =
                text(
                        "DELAYMESH_NODE_ID",
                        hostName,
                        NODE_ID,
                        "1 to 128 letters, digits, dots, underscores or hyphens");
        String host = text("DELAYMESH_ADVERTISED_HOST", hostName, HOST, "a host name or address");
        int timeWheels = (int) number("DELAYMESH_TIMEWHEELS_PER_NODE", 4, MAX_TIME_WHEELS);
        return new ClusterConfig(name, nodeId, host, grpcPort, timeWheels);
    }

    /** Returns an empty text if the system has no name, so that the settings are required. */
    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "";
        }
    }

    /** Returns null if a setting is not valid. */
    private EtcdConfig readEtcd() {
        int before = problems.size();
        List<String> endpoints = list("DELAYMESH_ETCD_ENDPOINTS");
        if (!endpoints.stream().allMatch(ServerSettingsReader::isEtcdEndpoint)) {
            problems.add(
                    "DELAYMESH_ETCD_ENDPOINTS must be one or more http://host:port,"
                            + " separated by commas");
        }
        String username = source.get("DELAYMESH_ETCD_USERNAME");
        String password = source.getExactly("DELAYMESH_ETCD_PASSWORD");
        if ((username == null) != (password == null)) {
            problems.add(
                    "DELAYMESH_ETCD_USERNAME and DELAYMESH_ETCD_PASSWORD must be set together");
        }
        return problems.size() == before ? new EtcdConfig(endpoints, username, password) : null;
    }

    /** Reads a list that is required. */
    private List<String> list(String name) {
        List<String> values = optionalList(name);
        if (values.isEmpty()) {
            problems.add(name + " is required");
        }
        return values;
    }

    /** Returns an empty list if it is not set, but keeps empty items. */
    private List<String> optionalList(String name) {
        String value = source.get(name);
        if (value == null) {
            return List.of();
        }
        return Arrays.stream(value.split(",", -1)).map(String::strip).toList();
    }

    private AccessTokens tokens(String name) {
        List<String> tokens = optionalList(name);
        if (!tokens.stream().allMatch(token -> TOKEN.matcher(token).matches())) {
            problems.add(
                    name
                            + " must be tokens of 16 to 256 visible ASCII characters,"
                            + " separated by commas");
        }
        return new AccessTokens(tokens);
    }

    private Set<String> adminOrigins() {
        String name = "DELAYMESH_ADMIN_CORS_ORIGINS";
        Set<String> origins = new HashSet<>();
        for (String text : optionalList(name)) {
            Matcher origin = ORIGIN.matcher(text.toLowerCase(Locale.ROOT));
            if (origin.matches() && isPort(origin.group(3))) {
                origins.add(asSentByBrowsers(origin));
            } else {
                problems.add(
                        name
                                + " must be origins like https://host:port, without a path"
                                + " and without *, separated by commas");
                return Set.of();
            }
        }
        return origins;
    }

    /** Returns true for null, which stands for the default. */
    private static boolean isPort(String text) {
        return text == null || Integer.parseInt(text) >= 1 && Integer.parseInt(text) <= MAX_PORT;
    }

    /** Browsers leave out the default port. */
    private static String asSentByBrowsers(Matcher origin) {
        String scheme = origin.group(1);
        int defaultPort = scheme.equals("http") ? 80 : 443;
        String port = origin.group(3);
        boolean isDefault = port == null || Integer.parseInt(port) == defaultPort;
        return scheme + "://" + origin.group(2) + (isDefault ? "" : ":" + Integer.parseInt(port));
    }

    private static boolean isEtcdEndpoint(String endpoint) {
        try {
            return !new EtcdConfig(List.of(endpoint), null, null).endpoints().isEmpty();
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private Map<String, String> readRedis() {
        String mode = source.get("DELAYMESH_REDIS_MODE");
        if (mode == null) {
            mode = "standalone";
        }
        if (!REDIS_MODES.contains(mode)) {
            problems.add("DELAYMESH_REDIS_MODE must be standalone, sentinel or cluster");
        }
        List<String> nodes = list("DELAYMESH_REDIS_NODES");
        if (!nodes.stream().allMatch(ServerSettingsReader::isRedisNode)) {
            problems.add(
                    "DELAYMESH_REDIS_NODES must be one or more host:port, separated by commas");
        } else if (mode.equals("standalone") && nodes.size() > 1) {
            problems.add(
                    "DELAYMESH_REDIS_NODES must be a single host:port"
                            + " if DELAYMESH_REDIS_MODE is standalone");
        }
        Map<String, String> redis = new HashMap<>();
        redis.put("mode", mode);
        redis.put("nodes", String.join(",", nodes));
        redis.put("status-retention", Long.toString(retention().toMillis()));
        putIfSet(redis, "sentinel-master", source.get("DELAYMESH_REDIS_SENTINEL_MASTER"));
        putIfSet(redis, "username", source.get("DELAYMESH_REDIS_USERNAME"));
        putIfSet(redis, "password", source.getExactly("DELAYMESH_REDIS_PASSWORD"));
        return redis;
    }

    private static void putIfSet(Map<String, String> target, String key, String value) {
        if (value != null) {
            target.put(key, value);
        }
    }

    private static boolean isRedisNode(String node) {
        Matcher matcher = NODE.matcher(node);
        if (!matcher.matches()) {
            return false;
        }
        int port = Integer.parseInt(matcher.group(1));
        return port >= 1 && port <= MAX_PORT;
    }

    /** Returns null if traces are not exported. The path is defined by OpenTelemetry. */
    private String tracesUrl() {
        String name = "OTEL_EXPORTER_OTLP_ENDPOINT";
        String endpoint = source.get(name);
        if (endpoint == null) {
            return null;
        }
        if (!isHttpUrl(endpoint)) {
            problems.add(name + " must be a URL like http://host:port, without a query");
        }
        return endpoint + (endpoint.endsWith("/") ? "v1/traces" : "/v1/traces");
    }

    /** Refuses a user name and a password as well, because they would not be used. */
    private static boolean isHttpUrl(String text) {
        try {
            URI uri = new URI(text);
            return ("http".equalsIgnoreCase(uri.getScheme())
                            || "https".equalsIgnoreCase(uri.getScheme()))
                    && uri.getHost() != null
                    && uri.getPort() <= MAX_PORT
                    && uri.getPort() != 0
                    && uri.getRawUserInfo() == null
                    && uri.getRawQuery() == null
                    && uri.getRawFragment() == null;
        } catch (URISyntaxException e) {
            return false;
        }
    }

    private double samplingRatio() {
        String name = "OTEL_TRACES_SAMPLER_ARG";
        String value = source.get(name);
        if (value == null) {
            return DEFAULT_SAMPLING_RATIO;
        }
        double ratio = RATIO.matcher(value).matches() ? Double.parseDouble(value) : -1;
        if (ratio < 0 || ratio > 1) {
            problems.add(name + " must be a number between 0 and 1");
        }
        return ratio;
    }

    /** The name is the one of Spring Boot, whose other settings for metrics are not supported. */
    private boolean metricsEnabled() {
        String name = "management.metrics.enable.all";
        String value = source.get(name);
        if (value != null && !value.equalsIgnoreCase("true") && !value.equalsIgnoreCase("false")) {
            problems.add(name + " must be true or false");
        }
        return !"false".equalsIgnoreCase(value);
    }

    private Duration retention() {
        String name = "DELAYMESH_STATUS_RETENTION";
        String value = source.get(name);
        Matcher matcher = RETENTION.matcher(value == null ? "7d" : value);
        Duration retention = matcher.matches() ? duration(matcher) : Duration.ZERO;
        if (retention.isZero() || retention.compareTo(MAX_RETENTION) > 0) {
            problems.add(name + " must be a number with the unit s, m, h or d, at most 365 days");
        }
        return retention;
    }

    private static Duration duration(Matcher matcher) {
        long amount = Long.parseLong(matcher.group(1));
        return switch (matcher.group(2)) {
            case "s" -> Duration.ofSeconds(amount);
            case "m" -> Duration.ofMinutes(amount);
            case "h" -> Duration.ofHours(amount);
            default -> Duration.ofDays(amount);
        };
    }
}
