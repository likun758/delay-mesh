// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.acceptance.console;

import com.microsoft.playwright.Page;
import com.microsoft.playwright.Request;
import com.microsoft.playwright.Route;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Simulated answers of the admin API. A test decides about each of them. */
final class Api {
    static final JsonMapper JSON = JsonMapper.shared();

    /** A request to the API, which has to be answered at some time. */
    record Call(
            Route route,
            String method,
            String path,
            Map<String, String> query,
            String token,
            JsonNode body) {
        void ok(Object content) {
            answer(200, content, Map.of());
        }

        void answer(int status, Object content, Map<String, String> headers) {
            Map<String, String> all = new HashMap<>(headers);
            all.put("Content-Type", "application/json");
            all.put("X-Request-Id", "request-7");
            route.fulfill(
                    new Route.FulfillOptions()
                            .setStatus(status)
                            .setHeaders(all)
                            .setBody(JSON.writeValueAsString(content)));
        }

        void error(int status, String code, String message) {
            answer(
                    status,
                    Map.of("code", code, "message", message, "request_id", "request-7"),
                    Map.of());
        }

        /** What a reverse proxy answers when the node has gone. */
        void badGateway() {
            route.fulfill(
                    new Route.FulfillOptions()
                            .setStatus(502)
                            .setContentType("text/html")
                            .setBody("<html><body><h1>502 Bad Gateway</h1></body></html>"));
        }

        /** Reports success without the promised content. */
        void unreadable() {
            route.fulfill(
                    new Route.FulfillOptions()
                            .setStatus(200)
                            .setContentType("application/json")
                            .setBody("{\"mess"));
        }

        /** Cuts the connection. */
        void lose() {
            route.abort("connectionreset");
        }
    }

    final List<Call> calls = new ArrayList<>();
    private final Map<String, Consumer<Call>> answers = new HashMap<>();

    Api(Page page) {
        page.route(
                url -> URI.create(url.replaceAll("#.*", "")).getPath().contains("/admin/v1/"),
                this::receive);
    }

    private void receive(Route route) {
        Request request = route.request();
        URI uri = URI.create(request.url());
        String path = uri.getRawPath().substring(uri.getRawPath().indexOf("/admin/v1") + 9);
        Map<String, String> query = new LinkedHashMap<>();
        if (uri.getRawQuery() != null) {
            for (String pair : uri.getRawQuery().split("&")) {
                String[] parts = pair.split("=", 2);
                query.put(parts[0], URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
            }
        }
        String authorization = request.headers().get("authorization");
        Call call =
                new Call(
                        route,
                        request.method(),
                        path,
                        query,
                        authorization == null ? null : authorization.replaceFirst("^Bearer ", ""),
                        request.postData() == null ? null : JSON.readTree(request.postData()));
        calls.add(call);
        Consumer<Call> answer = answers.get(call.method + " " + path);
        if (answer == null) {
            call.error(
                    500, "INTERNAL_ERROR", "not expected by the test: " + call.method + " " + path);
        } else {
            answer.accept(call);
        }
    }

    /** Decides how requests like {@code GET /messages} are answered from now on. */
    Api handle(String request, Consumer<Call> answer) {
        answers.put(request, answer);
        return this;
    }

    Api on(String request, Function<Call, Object> content) {
        return handle(request, call -> call.ok(content.apply(call)));
    }

    /** All requests so far, for example those with {@code GET /messages}. */
    List<Call> of(String request) {
        return calls.stream()
                .filter(call -> request.equals(call.method + " " + call.path))
                .toList();
    }

    Call last(String request) {
        return of(request).getLast();
    }

    static Map<String, Object> message(String id, String status) {
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("message_id", id);
        message.put("status", status);
        message.put("sink_type", "http");
        message.put("business_tag", "order");
        message.put("created_at", 1_798_600_000_000L);
        message.put("deliver_at", 1_798_610_400_123L);
        message.put("next_attempt_at", 1_798_610_430_000L);
        message.put("delivered_at", null);
        message.put("retry_count", 0);
        message.put("last_error", status.equals("failed") ? "HTTP 500" : null);
        return message;
    }

    static Map<String, Object> with(Map<String, Object> object, String name, Object value) {
        object.put(name, value);
        return object;
    }

    static Map<String, Object> list(String next, List<?> items) {
        Map<String, Object> list = new HashMap<>();
        list.put("items", items);
        list.put("next_cursor", next);
        list.put("has_more", next != null);
        return list;
    }

    static Map<String, Object> list(Map<?, ?>... items) {
        return list(null, List.of(items));
    }

    static Map<String, Object> attempt(
            int number,
            Long startedAt,
            long finishedAt,
            String result,
            String code,
            String summary) {
        Map<String, Object> attempt = new LinkedHashMap<>();
        attempt.put("attempt", number);
        attempt.put("started_at", startedAt);
        attempt.put("finished_at", finishedAt);
        attempt.put("result", result);
        attempt.put("error_code", code);
        attempt.put("error_summary", summary);
        return attempt;
    }

    /** Results of a redelivery: pairs of a message and its error code, or null. */
    static Map<String, Object> results(String... pairs) {
        List<Map<String, Object>> results = new ArrayList<>();
        for (int i = 0; i < pairs.length; i += 2) {
            Map<String, Object> result = new HashMap<>();
            result.put("message_id", pairs[i]);
            result.put("result", pairs[i + 1] == null ? "redelivered" : "rejected");
            result.put("error_code", pairs[i + 1]);
            results.add(result);
        }
        return Map.of("results", results);
    }

    static Map<String, Object> timeWheels(boolean connected) {
        Map<String, Object> first =
                new HashMap<>(
                        Map.of(
                                "tw_id",
                                "1",
                                "leader",
                                "node-a",
                                "follower",
                                "node-b",
                                "epoch",
                                3,
                                "status",
                                "running",
                                "lifecycle",
                                "active",
                                "pending",
                                12,
                                "inflight",
                                0));
        Map<String, Object> second = new HashMap<>(first);
        second.putAll(Map.of("tw_id", "2", "status", "switching", "lifecycle", "retiring"));
        for (String field : List.of("leader", "follower", "pending", "inflight")) {
            second.put(field, null);
        }
        return Map.of(
                "updated_at",
                1_798_610_400_123L,
                "connected",
                connected,
                "items",
                List.of(first, second));
    }

    static Map<String, Object> cluster(boolean connected, String controller) {
        Map<String, Object> cluster = new HashMap<>();
        cluster.put("updated_at", 1_798_610_400_123L);
        cluster.put("connected", connected);
        cluster.put("controller", controller);
        cluster.put(
                "nodes",
                List.of(
                        node("node-a", "ready"),
                        node("node-b", "ready"),
                        node("node-c", "not_ready")));
        return cluster;
    }

    private static Map<String, Object> node(String id, String status) {
        return Map.of(
                "node_id",
                id,
                "host",
                "10.0.0.1",
                "status",
                status,
                "started_at",
                1_798_600_000_000L,
                "leaders",
                4,
                "followers",
                3);
    }
}
