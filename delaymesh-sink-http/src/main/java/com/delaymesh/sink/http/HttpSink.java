// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.sink.http;

import com.delaymesh.spi.DeliveryRequest;
import com.delaymesh.spi.DeliveryResult;
import com.delaymesh.spi.InvalidConfigException;
import com.delaymesh.spi.PluginContext;
import com.delaymesh.spi.Sink;
import com.delaymesh.spi.TargetNotAllowedException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import okhttp3.Call;
import okhttp3.ConnectionPool;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okio.Buffer;
import okio.BufferedSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Sends messages as HTTP requests. A delivery sends at most one request. */
public final class HttpSink implements Sink<HttpSinkConfig> {
    private static final Logger LOG = LoggerFactory.getLogger(HttpSink.class);

    private static final String ALLOWED_HOSTS = "DELAYMESH_SINK_HTTP_ALLOWED_HOSTS";
    private static final String ALLOW_LOOPBACK = "DELAYMESH_SINK_HTTP_ALLOW_LOOPBACK";

    private static final Set<String> METHODS = Set.of("POST", "PUT", "PATCH");
    private static final int DEFAULT_TIMEOUT_MS = 5_000;
    private static final int MIN_TIMEOUT_MS = 100;
    private static final int MAX_TIMEOUT_MS = 30_000;

    private static final String OWN_HEADERS = "x-delaymesh-";
    private static final Set<String> RESERVED_HEADERS =
            Set.of(
                    "host",
                    "content-length",
                    "transfer-encoding",
                    "connection",
                    "traceparent",
                    "tracestate");
    private static final Pattern HEADER_NAME = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+");
    private static final Pattern HEADER_VALUE = Pattern.compile("[\\t\\x20-\\x7e]*");

    private static final int MAX_IDLE_CONNECTIONS = 200;
    private static final long MAX_RESPONSE_BODY = 64 * 1024;

    private final NameResolver.Lookup lookup;
    private Clock clock;
    private TargetPolicy policy;

    /** Null if requests are not signed. */
    private Signature signature;

    // Null until the sink is initialized.
    private NameResolver resolver;
    private OkHttpClient client;

    /** Used by the {@link java.util.ServiceLoader}. */
    public HttpSink() {
        this(InetAddress::getAllByName);
    }

    /** Creates a sink that finds the addresses of names in another way. */
    HttpSink(NameResolver.Lookup lookup) {
        this.lookup = lookup;
    }

    @Override
    public String type() {
        return "http";
    }

    @Override
    public Class<HttpSinkConfig> configType() {
        return HttpSinkConfig.class;
    }

    @Override
    public void init(PluginContext context) {
        Map<String, String> settings = context.config();
        clock = context.clock();
        policy =
                new TargetPolicy(
                        readAllowedHosts(settings.get("allowed-hosts")),
                        readAllowLoopback(settings.get("allow-loopback")));
        String signingKey = settings.get("signing-key");
        signature = signingKey == null ? null : new Signature(signingKey);
        resolver = new NameResolver(lookup, policy);
        client = createClient(resolver);
    }

    private static AllowedHosts readAllowedHosts(String list) {
        if (list == null) {
            LOG.warn(
                    "{} is not set: messages can be sent to all hosts that this node can reach",
                    ALLOWED_HOSTS);
            return null;
        }
        try {
            return new AllowedHosts(list);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(ALLOWED_HOSTS + ": " + e.getMessage(), e);
        }
    }

    private static boolean readAllowLoopback(String value) {
        return switch (value == null ? "false" : value.strip().toLowerCase(Locale.ROOT)) {
            case "true" -> true;
            case "false" -> false;
            default ->
                    throw new IllegalArgumentException(ALLOW_LOOPBACK + " must be true or false");
        };
    }

    /** Creates a client that never sends anything twice, or to a place that was not checked. */
    static OkHttpClient createClient(NameResolver resolver) {
        return new OkHttpClient.Builder()
                .retryOnConnectionFailure(false)
                .followRedirects(false)
                .followSslRedirects(false)
                // With HTTP/2, the status 421 can cause a second request.
                .protocols(List.of(Protocol.HTTP_1_1))
                .addNetworkInterceptor(HttpSink::withoutRetryAfter)
                .dns(resolver)
                // A proxy would look up the name itself.
                .proxy(Proxy.NO_PROXY)
                .socketFactory(new DirectSocketFactory())
                // It would connect to all addresses of a name at once, with an unlimited number of
                // threads. The addresses are tried one after the other instead.
                .fastFallback(false)
                // Only the limit for the whole call counts, which each call sets.
                .connectTimeout(Duration.ZERO)
                .readTimeout(Duration.ZERO)
                .writeTimeout(Duration.ZERO)
                .connectionPool(new ConnectionPool(MAX_IDLE_CONNECTIONS, 5, TimeUnit.MINUTES))
                .build();
    }

    /** After a 503 with {@code Retry-After: 0}, OkHttp would send the request again at once. */
    private static Response withoutRetryAfter(okhttp3.Interceptor.Chain chain) throws IOException {
        return chain.proceed(chain.request()).newBuilder().removeHeader("Retry-After").build();
    }

    @Override
    public void validate(HttpSinkConfig config) throws InvalidConfigException {
        read(config);
    }

    /** Checks everything that needs no network. */
    private HttpTarget read(HttpSinkConfig config) throws InvalidConfigException {
        HttpTarget target = HttpTarget.parse(config.url());
        if (config.method() != null && !METHODS.contains(config.method())) {
            throw new InvalidConfigException("sink_config.method must be POST, PUT or PATCH");
        }
        Integer timeout = config.timeoutMs();
        if (timeout != null && (timeout < MIN_TIMEOUT_MS || timeout > MAX_TIMEOUT_MS)) {
            throw new InvalidConfigException(
                    "sink_config.timeout_ms must be between "
                            + MIN_TIMEOUT_MS
                            + " and "
                            + MAX_TIMEOUT_MS);
        }
        if (config.headers() != null) {
            for (Map.Entry<String, String> header : config.headers().entrySet()) {
                checkHeader(header.getKey(), header.getValue());
            }
        }
        policy.check(target.host());
        return target;
    }

    private static void checkHeader(String name, String value) throws InvalidConfigException {
        if (name == null || !HEADER_NAME.matcher(name).matches()) {
            throw new InvalidConfigException("sink_config.headers has a name that is not valid");
        }
        String lowercase = name.toLowerCase(Locale.ROOT);
        if (RESERVED_HEADERS.contains(lowercase) || lowercase.startsWith(OWN_HEADERS)) {
            throw new InvalidConfigException(
                    "sink_config.headers has a header that only DelayMesh may set");
        }
        if (value == null || !HEADER_VALUE.matcher(value).matches()) {
            throw new InvalidConfigException(
                    "sink_config.headers has a value that is missing, or that contains more than"
                            + " visible ASCII characters, spaces and tabs");
        }
    }

    @Override
    public String destination(HttpSinkConfig config) {
        try {
            return HttpTarget.parse(config.url()).destination();
        } catch (InvalidConfigException e) {
            throw new IllegalArgumentException("the configuration was not validated", e);
        }
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request, HttpSinkConfig config) {
        HttpTarget target;
        try {
            // Again, because the settings may have changed. OkHttp does not call the resolver for
            // an address, so that this is also the only check of it.
            target = read(config);
        } catch (TargetNotAllowedException e) {
            return HttpResults.notAllowed(e);
        } catch (InvalidConfigException e) {
            return HttpResults.invalid(e);
        }
        long timeout =
                TimeUnit.MILLISECONDS.toNanos(
                        config.timeoutMs() == null ? DEFAULT_TIMEOUT_MS : config.timeoutMs());
        Call call = client.newCall(createRequest(target, request, config));
        call.timeout().timeout(timeout, TimeUnit.NANOSECONDS);
        CallProgress progress = new CallProgress();
        call.addEventListener(progress);
        resolver.setDeadline(System.nanoTime() + timeout);
        try (Response response = call.execute()) {
            readBody(call, response);
        } catch (IOException e) {
            if (!progress.hasStatus()) {
                return progress.resultOf(e);
            }
            // The receiver has answered. What follows its status does not matter.
        } catch (RuntimeException e) {
            // OkHttp throws it for some responses that are not HTTP, such as those with a negative
            // length. As it can also be a defect, it is reported, but without its message, which
            // may contain parts of the response.
            LOG.warn("Unexpected exception while sending an HTTP request: {}", typesOf(e));
            // OkHttp only releases the connection by itself after an IOException.
            call.cancel();
        } finally {
            resolver.clearDeadline();
        }
        return progress.hasStatus() ? progress.result() : HttpResults.IO_ERROR;
    }

    /** Returns the types of an exception and its causes, without their messages. */
    private static List<String> typesOf(Throwable failure) {
        List<String> types = new ArrayList<>();
        for (Throwable e = failure; e != null; e = e.getCause()) {
            types.add(e.getClass().getName());
        }
        return types;
    }

    private Request createRequest(
            HttpTarget target, DeliveryRequest request, HttpSinkConfig config) {
        long timestamp = clock.millis();
        Request.Builder builder =
                new Request.Builder()
                        .url(target.url())
                        .method(
                                config.method() == null ? "POST" : config.method(),
                                RequestBody.create(request.payload()))
                        .header("Content-Type", "application/octet-stream");
        if (config.headers() != null) {
            // The names of headers ignore the case, so that this replaces the default above.
            config.headers().keySet().forEach(builder::removeHeader);
            config.headers().forEach(builder::addHeader);
        }
        builder.header("X-DelayMesh-Message-Id", request.messageId())
                .header("X-DelayMesh-Attempt", Integer.toString(request.attempt()))
                .header("X-DelayMesh-Deliver-At", Long.toString(request.deliverAt()))
                .header("X-DelayMesh-Timestamp", Long.toString(timestamp));
        if (request.traceParent() != null) {
            builder.header("traceparent", request.traceParent());
        }
        if (signature != null) {
            builder.header(
                    "X-DelayMesh-Signature",
                    signature.sign(request.messageId(), timestamp, request.payload()));
        }
        return builder.build();
    }

    /**
     * Reads the response to its end, so that the connection can be used again. If it is too long,
     * the connection is closed: OkHttp would go on reading for a while otherwise.
     */
    private static void readBody(Call call, Response response) throws IOException {
        BufferedSource source = response.body().source();
        Buffer discarded = new Buffer();
        long left = MAX_RESPONSE_BODY;
        while (left > 0) {
            long read = source.read(discarded, left);
            if (read == -1) {
                return;
            }
            left -= read;
            discarded.clear();
        }
        if (!source.exhausted()) {
            call.cancel();
        }
    }

    /** Also works if the sink could not be initialized. */
    @Override
    public void close() {
        if (resolver != null) {
            resolver.close();
        }
        if (client != null) {
            client.connectionPool().evictAll();
        }
    }
}
