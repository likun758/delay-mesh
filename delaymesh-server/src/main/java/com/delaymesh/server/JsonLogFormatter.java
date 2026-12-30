// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.event.KeyValuePair;
import org.springframework.boot.json.JsonWriter;
import org.springframework.boot.logging.structured.StructuredLogFormatter;

/**
 * Writes each log entry as a JSON object in a line of its own. The fields that are given with an
 * entry, such as {@code event} and {@code message_id}, are at the top level.
 *
 * <p>Created by Spring Boot, because {@code application.yml} names it.
 */
final class JsonLogFormatter implements StructuredLogFormatter<ILoggingEvent> {

    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    /**
     * Null until a node has read its settings. The log belongs to the process, so this is the node
     * that was started last.
     */
    private static volatile String nodeId;

    private final JsonWriter<Map<String, Object>> json =
            JsonWriter.<Map<String, Object>>of(members -> members.addMapEntries(fields -> fields))
                    .withNewLineAtEnd();

    static void setNodeId(String id) {
        nodeId = id;
    }

    /** Runs in the thread that logs, so the current trace is the one of the entry. */
    @Override
    public String format(ILoggingEvent entry) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("timestamp", TIMESTAMP.format(Instant.ofEpochMilli(entry.getTimeStamp())));
        fields.put("level", entry.getLevel().toString());
        if (nodeId != null) {
            fields.put("node_id", nodeId);
        }
        fields.put("logger", entry.getLoggerName());
        fields.put("message", entry.getFormattedMessage());
        SpanContext trace = Span.current().getSpanContext();
        if (trace.isValid()) {
            fields.put("trace_id", trace.getTraceId());
        }
        if (entry.getThrowableProxy() != null) {
            fields.put("exception", ThrowableProxyUtil.asString(entry.getThrowableProxy()));
        }
        if (entry.getKeyValuePairs() != null) {
            for (KeyValuePair pair : entry.getKeyValuePairs()) {
                // A library must not replace one of the fields above.
                fields.putIfAbsent(pair.key, valueOf(pair.value));
            }
        }
        return json.writeToString(fields);
    }

    private static Object valueOf(Object value) {
        return value instanceof Number || value instanceof Boolean ? value : String.valueOf(value);
    }
}
