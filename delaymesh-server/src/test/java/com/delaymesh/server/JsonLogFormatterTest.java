// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.LoggingEvent;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.event.KeyValuePair;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class JsonLogFormatterTest {
    private static final String TRACE_ID = "0af7651916cd43dd8448eb211c80319c";

    private final JsonLogFormatter formatter = new JsonLogFormatter();

    @BeforeEach
    @AfterEach
    void noNode() {
        JsonLogFormatter.setNodeId(null);
    }

    private static LoggingEvent entry(String text, Throwable failure, Object... arguments) {
        LoggingEvent entry =
                new LoggingEvent(
                        "caller",
                        new LoggerContext().getLogger("com.delaymesh.Test"),
                        Level.WARN,
                        text,
                        failure,
                        arguments);
        entry.setInstant(Instant.parse("2026-01-02T03:04:05.006789Z"));
        return entry;
    }

    /** Also checks that there is exactly one line. */
    private JsonNode format(LoggingEvent entry) {
        String line = formatter.format(entry);
        assertEquals(line.length() - 1, line.indexOf('\n'), line);
        return JsonMapper.shared().readTree(line);
    }

    @Test
    void writesTheFixedFields() {
        JsonNode json = format(entry("line 1\nline {} \"é\"", null, 2));

        assertEquals(
                List.of("timestamp", "level", "logger", "message"),
                List.copyOf(json.propertyNames()));
        assertEquals("2026-01-02T03:04:05.006Z", json.get("timestamp").asString());
        assertEquals("WARN", json.get("level").asString());
        assertEquals("com.delaymesh.Test", json.get("logger").asString());
        assertEquals("line 1\nline 2 \"é\"", json.get("message").asString());

        JsonLogFormatter.setNodeId("node-1");
        assertEquals("node-1", format(entry("text", null)).get("node_id").asString());
    }

    @Test
    void writesTheFieldsOfTheEntryAtTheTopLevel() {
        LoggingEvent entry = entry("text", null);
        entry.addKeyValuePair(new KeyValuePair("event", "message.created"));
        entry.addKeyValuePair(new KeyValuePair("epoch", 7L));
        entry.addKeyValuePair(new KeyValuePair("error", new StringBuilder("text")));
        entry.addKeyValuePair(new KeyValuePair("level", "a library must not replace it"));
        JsonNode json = format(entry);

        assertEquals("message.created", json.get("event").asString());
        assertTrue(json.get("epoch").isNumber());
        assertEquals("text", json.get("error").asString());
        assertEquals("WARN", json.get("level").asString());
    }

    @Test
    void writesTheStackTraceInOneField() {
        String trace =
                format(entry("text", new IllegalStateException("a", new RuntimeException("b"))))
                        .get("exception")
                        .asString();

        assertTrue(trace.startsWith("java.lang.IllegalStateException: a\n\tat "), trace);
        assertTrue(trace.contains("Caused by: java.lang.RuntimeException: b"), trace);
    }

    @Test
    void writesTheCurrentTrace() {
        SpanContext trace =
                SpanContext.create(
                        TRACE_ID,
                        "b7ad6b7169203331",
                        TraceFlags.getDefault(),
                        TraceState.getDefault());
        Context.root()
                .with(Span.wrap(trace))
                .wrap(() ->
                        assertEquals(TRACE_ID, format(entry("a", null)).get("trace_id").asString()))
                .run();

        assertFalse(format(entry("a", null)).has("trace_id"));
    }
}
